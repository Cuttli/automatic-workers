import { methodTarget } from "../runtime/registry.ts";
import { validateTaskOptions, type TaskOptions } from "../scheduler/options.ts";
import { taskRunner } from "../scheduler/shared-pool.ts";

/**
 * Schedule a registered method with a priority or cancellation signal. Async
 * methods use the regular pool. Synchronous methods use the blocking pool.
 *
 * @param method - The static method reference from the decorated class.
 * @param args - Its arguments in call order. Use an empty array for a method with no arguments.
 * @param options - Queue priority and an optional signal for cancelling work before dispatch.
 * @returns A promise for the method's result. A full queue rejects the submission.
 * @example
 * ```ts
 * const hash = await schedule(App.hashFile, ["README.md"], { priority: "high" });
 * ```
 */
export async function schedule<Args extends unknown[], Result>(
  method: (...args: Args) => Result,
  args: Readonly<NoInfer<Args>>,
  options: TaskOptions = {},
): Promise<Awaited<Result>> {
  validateTaskOptions(options);

  if (!Array.isArray(args)) throw new TypeError("schedule requires an array of method arguments");

  const target = methodTarget(method);

  if (!target) throw new TypeError("schedule requires a registered @multi_threaded method");

  const runner = taskRunner();

  // Pool submission and structured cloning both treat the argument tuple as read-only.
  const result = target.blocking
    ? runner.spawnBlocking(target.module, target.className, target.method, args as Args, options)
    : runner.run(target.module, target.className, target.method, args as Args, false, options);

  return (await result) as Awaited<Result>;
}
