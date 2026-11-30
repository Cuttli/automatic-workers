import { workerRuntime } from "../runtime/registry.ts";
import { WorkerPool, type WorkerPoolOptions, type WorkerPoolStats } from "./pool.ts";

let pool: WorkerPool | undefined;

export function taskRunner() {
  return workerRuntime ?? (pool ??= new WorkerPool());
}

/**
 * Set thread and queue limits for the shared regular and blocking pools.
 * Call once before submitting work, or after awaiting {@link closeWorkers}.
 *
 * @param options - Limits for each pool. Worker threads start on demand.
 * @throws If the shared pool already exists or a limit is invalid.
 * @example
 * ```ts
 * configureWorkers({ size: 4, blockingSize: 2 });
 * ```
 */
export function configureWorkers(options: WorkerPoolOptions): void {
  if (pool) throw new Error("Call closeWorkers() before reconfiguring the pool");

  pool = new WorkerPool(options);
}

/**
 * Drain the shared pools and stop their threads. New submissions reject during
 * shutdown. After shutdown, another submission can start a fresh pool.
 *
 * @returns A promise that resolves when both pools have closed.
 */
export async function closeWorkers(): Promise<void> {
  const closing = pool;

  if (!closing) return;

  await closing.close();

  if (pool === closing) pool = undefined;
}

/**
 * Read current worker, running-job, and queue counts from the coordinator.
 * Reading a snapshot before the first submission returns zero counts.
 *
 * @returns Separate snapshots for the regular and blocking pools.
 * @throws If called from a pool worker.
 */
export function getWorkerStats(): WorkerPoolStats {
  if (workerRuntime) throw new Error("Read shared worker stats from the coordinator");

  return (
    pool?.stats() ?? {
      regular: { workers: 0, running: 0, queued: 0 },
      blocking: { workers: 0, running: 0, queued: 0 },
    }
  );
}
