import { methodTarget, workerRuntime } from "./runtime/registry.ts";
import { validateTaskOptions, type TaskOptions } from "./scheduler/options.ts";
import { WorkerPool, type WorkerPoolOptions, type WorkerPoolStats } from "./scheduler/pool.ts";

let pool: WorkerPool | undefined;

export function taskRunner() {
  return workerRuntime ?? (pool ??= new WorkerPool());
}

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
