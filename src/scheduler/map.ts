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

  async function distribute(run: WorkerPool["run"]) {
    let next = 0;
    let inFlightItems = 0;
    let failed = false;

    async function consume(): Promise<void> {
      // Start with a single sample per lane. An unexpectedly expensive first item
      // cannot strand its neighbors on the same worker before we know their cost.
      let chunkSize = 1;

      try {
        while (!failed && next < items.length) {
          signal?.throwIfAborted();

          const start = next;
          const remaining = items.length - start;
          // Other lanes already have work. Count those items when dividing the
          // tail, or successive claims keep splitting the same tail into tiny messages.
          const fairShare = Math.ceil((remaining + inFlightItems) / width);

          next += Math.min(chunkSize, fairShare, remaining);

          const chunk = items.slice(start, next);

          inFlightItems += chunk.length;

          const started = performance.now();
          const values = (await run(
            module,
            className,
            method,
            chunk,
            true,
            taskOptions,
          )) as unknown[];

          inFlightItems -= chunk.length;

          const elapsed = Math.max(0.01, performance.now() - started);

          // Cheap items amortize IPC in growing batches. A slow batch immediately
          // trims the next claim. Limit growth when consecutive inputs differ.
          chunkSize = Math.max(
            1,
            Math.min(chunk.length * 2, Math.round((chunk.length * targetMs) / elapsed)),
          );

          for (let i = 0; i < values.length; i++) results[start + i] = values[i];
        }
      } catch (error) {
        failed = true;
        throw error;
      }
    }

    // Only width chunks may be outstanding. Completions pull more work without
    // enqueuing the whole collection or allowing a slow chunk to stall the rest.
    await Promise.all(Array.from({ length: width }, consume));

    return results;
  }

  // An accepted top-level map can keep submitting chunks while its pool drains.
  // Nested maps already belong to an active parent job in the worker runtime.
  return pool.withBatch ? pool.withBatch(distribute) : distribute(pool.run.bind(pool));
}
