import { validateTaskOptions, type TaskOptions } from "./options.ts";
import type { WorkerPool } from "./pool.ts";

export async function scheduleMap(
  pool: Pick<WorkerPool, "size" | "run"> & Partial<Pick<WorkerPool, "withBatch">>,
  module: string,
  className: string,
  method: string,
  inputs: readonly unknown[],
  options: TaskOptions = {},
): Promise<unknown[]> {
  validateTaskOptions(options);

  const { priority, signal } = options;

  signal?.throwIfAborted();

  const taskOptions = { priority, signal };

  if (inputs.length === 0) return [];

  const items = inputs.slice();
  // Reserve one slot per input because chunks can finish out of order.
  // oxlint-disable-next-line unicorn/no-new-array
  const results = new Array<unknown>(items.length);
  const width = Math.min(pool.size, items.length);
  // Aim for short batches so the pool regularly gets a chance to assign other jobs.
  // Elapsed time includes cloning and queueing, both of which affect responsiveness.
  const targetMs = 8;

  function distribute(run: WorkerPool["run"], availableWorkers?: () => number) {
    const done = Promise.withResolvers<unknown[]>();
    let next = 0;
    let active = 0;
    let inFlightItems = 0;
    let failed = false;

    function dispatch(chunkSize: number): void {
      // Keep one submission in the scheduler queue when all workers are
      // busy. Additional chunks must have somewhere to run immediately.
      while (!failed && next < items.length && active < width) {
        if (active > 0 && availableWorkers?.() === 0) break;

        const start = next;
        const remaining = items.length - start;
        const fairShare = Math.ceil((remaining + inFlightItems) / width);
        next += Math.min(chunkSize, fairShare, remaining);

        const chunk = items.slice(start, next);
        active++;
        inFlightItems += chunk.length;
        void runChunk(start, chunk);

        // An additional worker samples one item before growing its batches.
        chunkSize = 1;
      }
    }

    async function runChunk(start: number, chunk: unknown[]): Promise<void> {
      try {
        signal?.throwIfAborted();

        const started = performance.now();
        const values = (await run(
          module,
          className,
          method,
          chunk,
          true,
          taskOptions,
        )) as unknown[];
        const elapsed = Math.max(0.01, performance.now() - started);

        active--;
        inFlightItems -= chunk.length;

        if (failed) return;

        for (let i = 0; i < values.length; i++) results[start + i] = values[i];

        if (next === items.length) {
          if (active === 0) done.resolve(results);

          return;
        }

        const nextSize = Math.max(
          1,
          Math.min(chunk.length * 2, Math.round((chunk.length * targetMs) / elapsed)),
        );

        dispatch(nextSize);
      } catch (error) {
        failed = true;
        done.reject(error);
      }
    }

    dispatch(1);

    return done.promise;
  }

  // An accepted top-level map can keep submitting chunks while its pool drains.
  // Nested maps already belong to an active parent job in the worker runtime.
  return pool.withBatch ? pool.withBatch(distribute) : distribute(pool.run.bind(pool));
}
