import * as taskErrors from "../errors/task-errors.ts";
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

  if (candidates.size > 1) throw taskErrors.ambiguousExport(className, module);

  const owner = candidates.values().next().value;

  if (!owner) throw taskErrors.missingClass(className, module);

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
      throw taskErrors.missingBlockingMethod(className, method);
    }

    return member.apply(owner, args);
  }

  const original = originalWorkerMethod(member);

  if (!original) throw taskErrors.missingRegularMethod(className, method);

  if (!request.batch) return original.apply(owner, args);

  const results: unknown[] = [];

  for (const input of args) results.push(await original.call(owner, input));

  return results;
}
