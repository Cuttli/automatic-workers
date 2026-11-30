import { addAbortListener } from "node:events";
import { availableParallelism } from "node:os";

import {
  serializeError,
  type JobRequest,
  type JobReply,
  type NestedRequest,
  type NestedReply,
  type NestedCancel,
} from "../runtime/protocol.ts";
import { validateTaskOptions, type TaskOptions } from "./options.ts";
import { JobQueue, type Job } from "./queue.ts";

export type { TaskOptions } from "./options.ts";

interface LaneStats {
  /** Assigned jobs, including jobs whose worker is starting. A map chunk counts as one job. */
  readonly running: number;

  /** Jobs waiting to be assigned to a worker. */
  readonly queued: number;

  /** Live worker threads, including idle threads available for reuse. */
  readonly workers: number;
}

/** Point-in-time counts for the two independently bounded pools. */
export interface WorkerPoolStats {
  /** Counts for async methods and map chunks. */
  readonly regular: LaneStats;

  /** Counts for synchronous methods submitted to the blocking pool. */
  readonly blocking: LaneStats;
}

/** Thread and waiting-job limits for the regular and blocking pools. */
export interface WorkerPoolOptions {
  /** Maximum regular threads. Defaults to the available CPU count minus one, bounded to 1–8. */
  size?: number;

  /** Maximum waiting regular jobs. Defaults to 1024. Set to 0 to reject calls when all threads are busy. */
  maxQueue?: number;

  /** Maximum blocking threads. Defaults to the smaller of 4 and the regular pool size. */
  blockingSize?: number;

  /** Maximum waiting blocking jobs, independent of the regular queue. Defaults to 1024. */
  blockingMaxQueue?: number;
}

type Thread = Worker & Pick<Bun.Worker, "ref" | "unref">;

interface Slot {
  worker: Thread;
  stopping: boolean;
  hasCapacityHint?: boolean;
  children?: Map<number, { parentJobId: number; controller: AbortController }>;
  job?: Job;
}

function poolLimit(name: string, value: number, minimum: number): number {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`Worker pool ${name} must be an integer >= ${minimum}`);
  }

  return value;
}

/** An independent worker pool with its own queues and lifecycle. Use close() to drain it. */
export class WorkerPool {
  /** Configured regular thread limit. Use stats() for the live thread count. */
  readonly size: number;

  /** Configured limit on regular jobs waiting for a thread. */
  readonly maxQueue: number;

  /** Configured blocking thread limit. */
  readonly blockingSize: number;

  /** Configured limit on blocking jobs waiting for a thread. */
  readonly blockingMaxQueue: number;

  private blockingLane?: WorkerPool;
  private spareCapacity?: Int32Array;

  private readonly idle = new Set<Slot>();
  private live = 0;
  private nextId = 1;
  private running = 0;
  private readonly queue = new JobQueue();
  private activeBatches = 0;
  private draining?: PromiseWithResolvers<void>;
  private dispatching = false;

  /**
   * Create a pool. Workers start when the first jobs arrive.
   * @param options - Positive integer thread limits and nonnegative integer queue limits.
   */
  constructor(options: WorkerPoolOptions = {}) {
    const defaultSize = Math.max(1, Math.min(8, availableParallelism() - 1));

    this.size = poolLimit("size", options.size ?? defaultSize, 1);
    this.maxQueue = poolLimit("maxQueue", options.maxQueue ?? 1024, 0);
    this.blockingSize = poolLimit(
      "blockingSize",
      options.blockingSize ?? Math.min(4, this.size),
      1,
    );
    this.blockingMaxQueue = poolLimit("blockingMaxQueue", options.blockingMaxQueue ?? 1024, 0);
  }

  /** Read current running, queued, and live-worker counts for each pool. */
  stats(): WorkerPoolStats {
    return {
      regular: this.laneStats(),
      blocking: this.blockingLane?.laneStats() ?? { running: 0, queued: 0, workers: 0 },
    };
  }

  private laneStats(): LaneStats {
    return { running: this.running, queued: this.queue.size, workers: this.live };
  }

  /**
   * Submit an async method by its module and class name to this pool.
   * @param module - The declaring module's file URL or absolute path.
   * @param className - Name of the registered class in that module.
   * @param method - Name of the decorated static async method.
   * @param args - Positional arguments, or unary inputs when batch is true.
   * @param batch - Run the method once per input on the assigned worker and collect the results.
   * @param options - Priority and signal for this submission.
   * @returns A promise for the method result or the ordered batch results.
   */
  run(
    module: string,
    className: string,
    method: string,
    args: unknown[],
    batch = false,
    options?: TaskOptions,
  ): Promise<unknown> {
    if (this.draining) return Promise.reject(new Error("Worker pool is closed"));

    return this.submit({ module, className, method, args, batch }, options);
  }

  /**
   * Submit a synchronous static method to this pool's blocking threads.
   * @param module - The declaring module's file URL or absolute path.
   * @param className - Name of the class decorated with `@multi_threaded`.
   * @param method - Name of its registered synchronous method.
   * @param args - Positional arguments to clone for the call.
   * @param options - Priority and signal for this submission.
   * @returns A promise for the method's result.
   */
  spawnBlocking(
    module: string,
    className: string,
    method: string,
    args: unknown[],
    options?: TaskOptions,
  ): Promise<unknown> {
    if (this.draining) return Promise.reject(new Error("Worker pool is closed"));

    return this.submitBlocking({ module, className, method, args }, options);
  }

  private submitBlocking(request: Omit<JobRequest, "id">, options?: TaskOptions): Promise<unknown> {
    this.blockingLane ??= new WorkerPool({
      size: this.blockingSize,
      maxQueue: this.blockingMaxQueue,
    });

    return this.blockingLane.submit({ ...request, blocking: true }, options);
  }

  /**
   * Group submissions so a concurrent close waits for the operation to finish.
   * @param operation - Receives a scoped submitter and a function reporting how many regular jobs can start immediately.
   * @returns A promise for the callback's result.
   */
  async withBatch<T>(
    operation: (run: WorkerPool["run"], availableWorkers: () => number) => Promise<T>,
  ): Promise<T> {
    if (this.draining) throw new Error("Worker pool is closed");

    this.activeBatches++;

    let active = true;

    try {
      return await operation(
        (module, className, method, args, batch, options) => {
          if (!active) return Promise.reject(new Error("Worker batch has finished"));

          return this.submit({ module, className, method, args, batch }, options);
        },
        () => (this.queue.size ? 0 : this.idle.size + this.size - this.live),
      );
    } finally {
      // The callback may retain its submitter. Its permission expires when the
      // operation settles, including when it throws before submitting any jobs.
      active = false;
      this.activeBatches--;

      if (this.draining) this.dispatch();
    }
  }

  private submit(request: Omit<JobRequest, "id">, options?: TaskOptions): Promise<unknown> {
    return new Promise((resolve, reject) => {
      // Read user-provided getters once. A getter may abort the signal or
      // change its own value between validation and admission.
      const priority = options === undefined ? request.priority : options.priority;
      const signal = options?.signal;

      if (options !== undefined) validateTaskOptions({ priority, signal });

      if (signal?.aborted) throw signal.reason;

      if (this.live >= this.size && !this.idle.size && this.queue.size >= this.maxQueue) {
        throw new Error("Worker pool queue is full");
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
          if (!this.queue.remove(job)) return;

          reject(signal.reason);

          if (this.draining) this.dispatch();
        });

        if (signal.aborted) {
          job.abortListener[Symbol.dispose]();
          throw signal.reason;
        }
      }

      this.queue.push(job);
      this.dispatch();
    });
  }

  /**
   * Stop accepting new submissions and drain both pools.
   * @returns A promise that resolves once accepted work finishes and the threads close.
   */
  close(): Promise<void> {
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
        }
      }

      if (
        this.draining &&
        !this.activeBatches &&
        !this.queue.size &&
        this.idle.size === this.live
      ) {
        for (const slot of this.idle) this.stop(slot);

        // Regular jobs can still submit blocking descendants while draining.
        // Once all regular threads close, join every accepted blocking job.
        if (!this.live) this.draining.resolve(this.blockingLane?.close());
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
      delete slot.job;
      this.running--;
    }
  }

  private release(slot: Slot): void {
    this.clearJob(slot);
    this.idle.add(slot);

    if (!this.queue.size && !this.draining) slot.worker.unref();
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
      if (request.blocking && !current) throw new Error("The originating worker job has finished");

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
    this.clearJob(slot);
    this.stop(slot);
  }

  private spawn(): Slot {
    const worker = new Worker(new URL("../runtime/worker.ts", import.meta.url)) as Thread;
    const slot: Slot = { worker, stopping: false };

    this.live++;
    worker.addEventListener(
      "message",
      ({ data }: MessageEvent<JobReply | NestedRequest | NestedCancel>) => {
        if (slot.stopping || !data || typeof data !== "object") return;

        if ("kind" in data) {
          if (
            data.kind === "nested" &&
            Number.isSafeInteger(data.parentJobId) &&
            Number.isSafeInteger(data.request?.id) &&
            Array.isArray(data.request.args)
          ) {
            void this.routeNested(slot, data);
          } else if (data.kind === "nested-cancel") {
            const child = slot.children?.get(data.id);

            if (child && child.parentJobId === data.parentJobId) child.controller.abort();
          }

          return;
        }

        if (!slot.job || data.id !== slot.job.request.id) return;

        if (data.ok === true) {
          slot.job.resolve(data.value);
        } else if (data.ok === false && typeof data.error?.message === "string") {
          const error = new Error(data.error.message);

          error.name = data.error.name;

          if (data.error.stack) error.stack = data.error.stack;

          slot.job.reject(error);
        } else {
          return;
        }

        this.release(slot);
        this.dispatch();
      },
    );

    worker.addEventListener("error", (event) =>
      this.fail(slot, new Error(event.message || "Worker failed")),
    );
    worker.addEventListener("messageerror", () =>
      this.fail(slot, new Error("Could not deserialize worker message")),
    );
    worker.addEventListener(
      "close",
      (event) => {
        // The job may have produced side effects before crashing. Only queued jobs
        // may be reassigned to a replacement worker.
        slot.job?.reject(new Error(`Worker exited with code ${(event as CloseEvent).code}`));
        this.clearJob(slot);
        this.cancelChildren(slot);
        this.idle.delete(slot);
        slot.stopping = true;
        this.live--;
        this.dispatch();
      },
      { once: true },
    );

    return slot;
  }
}
