import type { KeyQueue } from "./key-queue.ts";
import { invalidKey } from "../errors/task-errors.ts";
import { serializeError } from "../errors/worker-errors.ts";
import * as poolErrors from "../errors/pool-errors.ts";
import { addAbortListener } from "node:events";

import { type JobRequest, type NestedRequest, type NestedReply } from "../runtime/protocol.ts";
import { validateTaskOptions, type TaskOptions, type ScheduleOptions } from "./options.ts";
import { JobQueue, type Job } from "./queue.ts";

import { startThread, type Slot } from "./start-thread.ts";

type SubmitBlocking = (request: Omit<JobRequest, "id">, options?: TaskOptions) => Promise<unknown>;

/** Owns the threads, waiting queue and shutdown state for one kind of work. */
export class WorkerLane {
  constructor(
    readonly size: number,
    readonly maxQueue: number,
    private readonly idleTimeoutMs: number,
    private readonly keys: KeyQueue,
    private readonly submitBlocking: SubmitBlocking,
  ) {}

  private spareCapacity?: Int32Array;

  private readonly idle = new Set<Slot>();
  private idleTimer?: ReturnType<typeof setTimeout>;
  private retiring = 0;
  private live = 0;
  private nextId = 1;
  private running = 0;
  private waitingForKey = 0;
  private readonly queue = new JobQueue();
  private activeBatches = 0;
  private draining?: PromiseWithResolvers<void>;
  private dispatching = false;

  stats() {
    return {
      running: this.running,
      queued: this.queue.size + this.waitingForKey,
      workers: this.live,
    };
  }

  availableWorkers(): number {
    return this.queue.size ? 0 : this.idle.size + this.size - this.live;
  }

  async withBatch<T>(operation: () => Promise<T>): Promise<T> {
    this.activeBatches++;

    try {
      return await operation();
    } finally {
      this.activeBatches--;

      if (this.draining) this.dispatch();
    }
  }

  submit(request: Omit<JobRequest, "id">, options?: ScheduleOptions): Promise<unknown> {
    return new Promise((resolve, reject) => {
      // Read user-provided getters once. A getter may abort the signal or
      // change its own value between validation and admission.
      const priority = options === undefined ? request.priority : options.priority;
      const signal = options?.signal;

      if (options !== undefined) validateTaskOptions({ priority, signal });

      if (signal?.aborted) throw signal.reason;

      const key = options?.key;
      if (key !== undefined && typeof key !== "string") throw invalidKey();

      let blocked = key !== undefined && this.keys.has(key);
      const mustWait = blocked || (this.live >= this.size && !this.idle.size);

      if (
        mustWait &&
        this.queue.size + this.waitingForKey >= this.maxQueue + (blocked ? 0 : this.retiring)
      ) {
        throw poolErrors.queueFull(!!request.blocking, this.maxQueue);
      }

      const job: Job = {
        request: { ...request, id: this.nextId++, priority },
        resolve,
        reject,
      };

      if (signal) {
        // Register before linking the job. If the platform rejects the listener,
        // the promise rejects without consuming queue capacity.
        job.abortListener = addAbortListener(signal, () => {
          if (blocked) {
            this.waitingForKey--;
            job.abortListener?.[Symbol.dispose]();
          } else if (!this.queue.remove(job)) return;

          job.releaseKey?.();

          reject(signal.reason);

          if (this.draining) this.dispatch();
        });

        if (signal.aborted) {
          job.abortListener[Symbol.dispose]();
          throw signal.reason;
        }
      }

      if (key !== undefined) {
        job.releaseKey = this.keys.join(key, () => {
          blocked = false;
          this.waitingForKey--;
          this.queue.push(job);
          queueMicrotask(() => this.dispatch());
        });
      }

      if (blocked) this.waitingForKey++;
      else {
        this.queue.push(job);
        this.dispatch();
      }
    });
  }

  /**
   * Drain this lane, then stop its workers.
   * @returns A promise that resolves once accepted work finishes and the threads close.
   */
  close(): Promise<void> {
    clearTimeout(this.idleTimer);
    this.draining ??= Promise.withResolvers<void>();
    this.dispatch();

    return this.draining.promise;
  }

  private dispatch(): void {
    // A getter on a submitted object can enqueue another job during postMessage.
    if (this.dispatching) return;

    this.dispatching = true;

    try {
      while (this.queue.size && (this.idle.size || this.live < this.size)) {
        const job = this.queue.take();
        let slot: Slot | undefined;

        try {
          slot = this.idle.values().next().value ?? this.spawn();
          this.idle.delete(slot);
          slot.job = job;
          this.running++;
          slot.worker.ref();
          job.request.poolSize = this.size;
          job.request.entryModule = Bun.main;
          slot.worker.postMessage(job.request);
        } catch (error) {
          // A structured-clone failure affects only the submitted arguments.
          job.reject(error);

          if (slot) this.release(slot);
          else job.releaseKey?.();
        }
      }

      if (
        this.draining &&
        !this.activeBatches &&
        !this.waitingForKey &&
        !this.queue.size &&
        this.idle.size === this.live
      ) {
        for (const slot of this.idle) this.stop(slot);

        if (!this.live) this.draining.resolve();
      }
    } finally {
      // Only the coordinator writes this hint, after queued jobs get first pick.
      // A worker that sees capacity still asks us to reserve the actual slot.
      if (this.spareCapacity) {
        const available = Number(!this.queue.size && (this.idle.size > 0 || this.live < this.size));

        if (this.spareCapacity[0] !== available) Atomics.store(this.spareCapacity, 0, available);
      }

      this.dispatching = false;
    }
  }

  private clearJob(slot: Slot): void {
    if (slot.job) {
      slot.job.releaseKey?.();
      delete slot.job;
      this.running--;
    }
  }

  private release(slot: Slot): void {
    this.clearJob(slot);
    this.idle.add(slot);

    if (!this.queue.size && !this.draining) {
      slot.worker.unref();

      if (this.idleTimeoutMs) {
        slot.idleSince = performance.now();
        this.scheduleIdleSweep(this.idleTimeoutMs);
      }
    }
  }

  // One unreferenced timer serves the entire lane. Reused workers leave the idle
  // set during dispatch and get a fresh timestamp when their next job finishes.
  private scheduleIdleSweep(delay: number): void {
    if (this.idleTimer) return;

    this.idleTimer = setTimeout(
      () => {
        this.idleTimer = undefined;
        const now = performance.now();

        for (const slot of this.idle) {
          const remaining = this.idleTimeoutMs - (now - (slot.idleSince ?? now));

          if (remaining > 0) {
            this.scheduleIdleSweep(remaining);
            break;
          }

          slot.retired = true;
          this.retiring++;
          this.stop(slot);
        }
      },
      Math.min(Math.ceil(delay), 2_147_483_647),
    ).unref();
  }

  private stop(slot: Slot): void {
    if (slot.stopping) return;

    slot.stopping = true;
    this.cancelChildren(slot);
    this.idle.delete(slot);
    slot.worker.ref();
    slot.worker.terminate();
  }

  private cancelChildren(slot: Slot): void {
    for (const child of slot.children?.values() ?? []) child.controller.abort();

    slot.children?.clear();
  }

  private async routeNested(slot: Slot, message: NestedRequest): Promise<void> {
    const { request, parentJobId } = message;
    const id = request.id;
    const owner = slot.job;
    let response: NestedReply;
    let controller: AbortController | undefined;
    // Queuing a nested call behind its waiting ancestors can deadlock a full
    // pool. Let the originating thread execute it whenever no lane is free.
    const current = owner?.request.id === parentJobId;
    const saturated = this.queue.size > 0 || (this.live >= this.size && !this.idle.size);

    try {
      if (request.blocking && !current) throw poolErrors.parentFinished();

      if (owner?.request.blocking || (!request.blocking && (!current || saturated))) {
        response = { kind: "nested-result", id, inline: true, args: request.args };

        // Install the hint on the first fallback, so pools serving only top-level
        // jobs never allocate shared memory or send it across a worker boundary.
        if (current && saturated && !owner?.request.blocking && !slot.hasCapacityHint) {
          this.spareCapacity ??= new Int32Array(
            new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT),
          );
          response.spareCapacity = this.spareCapacity;
        }
      } else {
        // Work on a blocking thread stays there. In the other direction,
        // explicit blocking calls must go through the dedicated lane's limits.
        const priority = request.priority ?? owner?.request.priority;
        let pending: Promise<unknown>;

        if (request.blocking) {
          controller = new AbortController();
          slot.children ??= new Map();
          slot.children.set(id, { parentJobId, controller });
          pending = this.submitBlocking(request, { priority, signal: controller.signal });
        } else {
          pending = this.submit(request, { priority });
        }

        const value = await pending;

        response = { kind: "nested-result", reply: { id, ok: true, value } };
      }
    } catch (error) {
      response =
        controller?.signal.aborted && error === controller.signal.reason
          ? { kind: "nested-result", id, cancelled: true }
          : { kind: "nested-result", reply: { id, ok: false, error: serializeError(error) } };
    } finally {
      if (controller) slot.children?.delete(id);
    }

    // Nested IDs are unique for this worker's lifetime. A detached child can
    // still settle its original promise after the worker accepts a new job.
    if (slot.stopping) return;

    try {
      slot.worker.postMessage(response);

      if ("inline" in response && response.spareCapacity) slot.hasCapacityHint = true;
    } catch (error) {
      try {
        slot.worker.postMessage({
          kind: "nested-result",
          reply: { id, ok: false, error: serializeError(error) },
        } satisfies NestedReply);
      } catch (deliveryError) {
        if (slot.job === owner) this.fail(slot, deliveryError);
      }
    }
  }

  private fail(slot: Slot, error: unknown): void {
    slot.job?.reject(error);
    // Release the key on close, after the failed worker has actually stopped.
    this.stop(slot);
  }

  private spawn(): Slot {
    const slot = startThread({
      nested: (slot, message) => this.routeNested(slot, message),
      failed: (slot, error) => this.fail(slot, error),
      finished: (slot) => {
        this.release(slot);
        this.dispatch();
      },
      closed: (slot) => {
        this.clearJob(slot);
        this.cancelChildren(slot);
        this.idle.delete(slot);
        slot.stopping = true;
        if (slot.retired) this.retiring--;
        this.live--;
        this.dispatch();
      },
    });

    this.live++;
    return slot;
  }
}
