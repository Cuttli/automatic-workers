import { methodTarget } from "../runtime/registry.ts";
import { taskRunner } from "../scheduler/shared-pool.ts";

/**
 * Run a synchronous static method on the blocking pool. A direct call to the same
 * method still runs synchronously on the caller. Also exported as `spawn_blocking`.
 *
 * @param method - A synchronous static method on a `@multi_threaded` class.
 * @param args - Arguments to pass to the method. They must support structured cloning.
 * @returns A promise for the method's result. Worker and cloning errors reject it.
 * @example
 * ```ts
 * const compressed = await spawnBlocking(App.compress, bytes);
 * ```
 */
export async function spawnBlocking<Args extends unknown[], Result>(
  method: (...args: Args) => Result,
  ...args: Args
): Promise<Awaited<Result>> {
  const target = methodTarget(method);

  if (!target?.blocking) {
    throw new TypeError(
      "spawnBlocking requires a synchronous static method on a @multi_threaded class",
    );
  }

  const { module, className, method: name } = target;

  return (await taskRunner().spawnBlocking(module, className, name, args)) as Awaited<Result>;
}
