import type { JobRequest } from "./protocol.ts";
import { methodTarget, moduleKey, originalWorkerMethod, workerClass } from "./registry.ts";

async function loadClass(module: string, className: string): Promise<Function> {
  const exports = await import(module);
  const registered = workerClass(module, className);

  if (registered) return registered;

  // A low-level pool call can also name a class exposed by a re-export.
  const named = exports[className];

  if (typeof named === "function") return named;

  const candidates = new Set(
    Object.values(exports).filter(
      (value): value is Function =>
        typeof value === "function" &&
        Object.getOwnPropertyDescriptor(value, "name")?.value === className,
    ),
  );

  if (candidates.size > 1)
    throw new TypeError(`Ambiguous exported class ${className} in ${module}`);

  const owner = candidates.values().next().value;

  if (!owner) throw new TypeError(`Could not find @multi_threaded class ${className} in ${module}`);

  return owner;
}

export async function execute(request: JobRequest): Promise<unknown> {
  const { className, method, args } = request;
  const module = moduleKey(request.module);
  const owner = workerClass(module, className) ?? (await loadClass(module, className));
  const member = Object.getOwnPropertyDescriptor(owner, method)?.value;

  if (request.blocking) {
    const target = methodTarget(member);

    if (!target?.blocking || target.owner !== owner || target.method !== method) {
      throw new TypeError(
        `${className}.${method} must be a synchronous static method on a @multi_threaded class`,
      );
    }

    return member.apply(owner, args);
  }

  const original = originalWorkerMethod(member);

  if (!original)
    throw new TypeError(`${className}.${method} must be decorated with @multi_threaded`);

  if (!request.batch) return original.apply(owner, args);

  const results: unknown[] = [];

  for (const input of args) results.push(await original.call(owner, input));

  return results;
}
