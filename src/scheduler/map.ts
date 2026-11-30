import { validateTaskOptions, type TaskOptions } from "./options.ts";
import type { WorkerPool } from "./pool.ts";

type Mapper = (inputs: readonly unknown[], options?: TaskOptions) => Promise<unknown[]>;

const mappers = new WeakMap<Function, Mapper>();

export function registerMapper(method: Function, mapper: Mapper): void {
  mappers.set(method, mapper);
}

/**
 * Apply a decorated async method to each input. Free workers claim more chunks
 * as they finish, and the returned values follow the original input order.
 * A top-level map uses one queue slot when it must wait for its first worker.
 *
 * @param method - A static async method taking one input per call.
 * @param inputs - The items to process. Keep input objects stable until the map settles.
 * @param options - Priority and cancellation signal shared by the chunks.
 * Aborting prevents queued and future chunks from starting. Running chunks finish.
 * @returns A promise for the ordered results, or an empty array for empty input.
 * @example
 * ```ts
 * const hashes = await mapWorkers(App.hashFile, ["README.md", "package.json"]);
 * ```
 */
export async function mapWorkers<Input, Output>(
  method: (input: Input) => Promise<Output>,
  inputs: readonly Input[],
  options?: TaskOptions,
): Promise<Output[]> {
  const mapper = mappers.get(method);

  if (!mapper) throw new TypeError("mapWorkers expects a @multi_threaded method");

  return (await mapper(inputs, options)) as Output[];
}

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
