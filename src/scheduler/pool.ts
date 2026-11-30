import * as poolErrors from "../errors/pool-errors.ts";
import { availableParallelism } from "node:os";
import type { JobRequest } from "../runtime/protocol.ts";
import type { ScheduleOptions } from "./options.ts";
import { KeyQueue } from "./key-queue.ts";
import { WorkerLane } from "./worker-lane.ts";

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

  /** Retire unused workers after this many milliseconds. Defaults to 30 seconds. Set to 0 to keep workers warm. */
  idleTimeoutMs?: number;
}

function poolLimit(name: string, value: number, minimum: number): number {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw poolErrors.invalidPoolLimit(name, minimum);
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

  readonly idleTimeoutMs: number;

  private readonly keys = new KeyQueue();
  private readonly regular: WorkerLane;
  private blocking?: WorkerLane;
  private draining?: Promise<void>;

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

    this.idleTimeoutMs = poolLimit("idleTimeoutMs", options.idleTimeoutMs ?? 30_000, 0);

    this.regular = new WorkerLane(
      this.size,
      this.maxQueue,
      this.idleTimeoutMs,
      this.keys,
      (request, options) => this.submitBlocking(request, options),
    );
  }

  /** Read current running, queued, and live-worker counts for each pool. */
  stats(): WorkerPoolStats {
    return {
      regular: this.regular.stats(),
      blocking: this.blocking?.stats() ?? { running: 0, queued: 0, workers: 0 },
    };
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
    options?: ScheduleOptions,
  ): Promise<unknown> {
    if (this.draining) return Promise.reject(poolErrors.poolClosed());

    return this.regular.submit({ module, className, method, args, batch }, options);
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
    options?: ScheduleOptions,
  ): Promise<unknown> {
    if (this.draining) return Promise.reject(poolErrors.poolClosed());

    return this.submitBlocking({ module, className, method, args }, options);
  }

  private submitBlocking(
    request: Omit<JobRequest, "id">,
    options?: ScheduleOptions,
  ): Promise<unknown> {
    this.blocking ??= new WorkerLane(
      this.blockingSize,
      this.blockingMaxQueue,
      this.idleTimeoutMs,
      this.keys,
      (child, options) => this.submitBlocking(child, options),
    );

    return this.blocking.submit({ ...request, blocking: true }, options);
  }

  /**
   * Group submissions so a concurrent close waits for the operation to finish.
   * @param operation - Receives a scoped submitter and a function reporting how many regular jobs can start immediately.
   * @returns A promise for the callback's result.
   */
  async withBatch<T>(
    operation: (run: WorkerPool["run"], availableWorkers: () => number) => Promise<T>,
  ): Promise<T> {
    if (this.draining) throw poolErrors.poolClosed();

    return this.regular.withBatch(async () => {
      let active = true;

      try {
        return await operation(
          (module, className, method, args, batch, options) => {
            if (!active) return Promise.reject(poolErrors.batchFinished());

            return this.regular.submit({ module, className, method, args, batch }, options);
          },
          () => this.regular.availableWorkers(),
        );
      } finally {
        active = false;
      }
    });
  }

  /**
   * Stop accepting new submissions and drain both pools.
   * @returns A promise that resolves once accepted work finishes and the threads close.
   */
  close(): Promise<void> {
    // Regular jobs can submit blocking descendants until their lane has drained.
    return (this.draining ??= this.regular.close().then(() => this.blocking?.close()));
  }
}
