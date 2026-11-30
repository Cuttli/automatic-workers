import * as taskErrors from "../errors/task-errors.ts";
import { isAbsolute } from "node:path";
import type { WorkerPool } from "../scheduler/pool.ts";

interface WorkerRuntime extends Pick<WorkerPool, "size" | "run" | "spawnBlocking"> {
  readonly entryModule: string | undefined;
}

// These bindings are private to a Bun worker's module graph. The host unwraps
// an assigned job once. Calls made by the job itself still reach the scheduler.
export let workerRuntime: WorkerRuntime | undefined;
const originals = new WeakMap<Function, Function>();

export function startWorkerRegistry(runtime: WorkerRuntime): void {
  workerRuntime = runtime;
}

export function registerWorkerMethod(wrapped: Function, original: Function): void {
  originals.set(wrapped, original);
}

export function originalWorkerMethod(value: unknown): Function | undefined {
  return typeof value === "function" ? originals.get(value) : undefined;
}

// Constructors never cross a thread boundary. Each worker discovers them while
// evaluating the job module, including classes private to that module.
const classes = new Map<string, Map<string, Function | null>>();

export function moduleKey(module: string): string {
  return isAbsolute(module) ? Bun.pathToFileURL(module).href : module;
}

export function registerWorkerClass(module: string, name: string, type: Function): void {
  if (!workerRuntime) return;

  let owners = classes.get(module);

  if (!owners) {
    owners = new Map();
    classes.set(module, owners);
  }

  const existing = owners.get(name);

  owners.set(name, existing === undefined || existing === type ? type : null);
}

export function workerClass(module: string, name: string): Function | undefined {
  const owner = classes.get(module)?.get(name);

  if (owner === null) throw taskErrors.ambiguousRegisteredClass(name, module);

  return owner;
}

interface MethodTarget {
  blocking: boolean;
  module: string;
  className: string;
  owner: Function;
  method: string;
}

// Method identity supplies its module address without serializing application code.
const targets = new WeakMap<Function, MethodTarget>();

export function registerMethodTarget(fn: Function, target: MethodTarget): void {
  targets.set(fn, target);
}

export function methodTarget(value: unknown): MethodTarget | undefined {
  return typeof value === "function" ? targets.get(value) : undefined;
}
