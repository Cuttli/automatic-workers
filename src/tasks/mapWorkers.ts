import * as taskErrors from "../errors/task-errors.ts";
import type { TaskOptions } from "../scheduler/options.ts";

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

  if (!mapper) throw taskErrors.invalidMapMethod();

  return (await mapper(inputs, options)) as Output[];
}
