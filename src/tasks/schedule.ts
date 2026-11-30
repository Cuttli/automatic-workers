import * as taskErrors from "../errors/task-errors.ts";
import { methodTarget } from "../runtime/registry.ts";
import { validateTaskOptions, type ScheduleOptions } from "../scheduler/options.ts";
import { taskRunner } from "../scheduler/shared-pool.ts";

/**
 * Schedule a registered method with a priority or cancellation signal. Async
 * methods use the regular pool. Synchronous methods use the blocking pool.
 *
 * @param method - The static method reference from the decorated class.
 * @param args - Its arguments in call order. Use an empty array for a method with no arguments.
 * @param options - Optional FIFO key, queue priority, and signal for cancelling work before dispatch.
 * @returns A promise for the method's result. A full queue rejects the submission.
 * @example
 * ```ts
 * const hash = await schedule(App.hashFile, ["README.md"], { priority: "high" });
 * ```
 */
export async function schedule<Args extends unknown[], Result>(
  method: (...args: Args) => Result,
  args: Readonly<NoInfer<Args>>,
  options: ScheduleOptions = {},
): Promise<Awaited<Result>> {
  validateTaskOptions(options);

  if (!Array.isArray(args)) throw taskErrors.invalidScheduleArguments();

  const target = methodTarget(method);

  if (!target) throw taskErrors.unregisteredScheduleMethod();

  const runner = taskRunner();

  // Pool submission and structured cloning both treat the argument tuple as read-only.
  const result = target.blocking
    ? runner.spawnBlocking(target.module, target.className, target.method, args as Args, options)
    : runner.run(target.module, target.className, target.method, args as Args, false, options);

  return (await result) as Awaited<Result>;
}
