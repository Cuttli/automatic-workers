import { AsyncLocalStorage } from "node:async_hooks";
import { addAbortListener } from "node:events";
import type { TaskOptions, TaskPriority } from "../scheduler/options.ts";
import {
  serializeError,
  type NestedCancel,
  type JobRequest,
  type JobReply,
  type NestedRequest,
  type NestedReply,
} from "./protocol.ts";
import {
  methodTarget,
  moduleKey,
  originalWorkerMethod,
  startWorkerRegistry,
  workerClass,
} from "./registry.ts";

declare const self: Worker;

interface JobScope {
  request: JobRequest;
  children: Set<Promise<unknown>>;
  active: boolean;
}

// Async callbacks may outlive a job. Keep their originating ID even after Bun
// assigns this worker another job, so an old callback cannot borrow its slot.
interface JobContext {
  scope: JobScope;
  priority?: TaskPriority;
}

const contexts = new AsyncLocalStorage<JobContext>();
const pending = new Map<number, (reply: NestedReply) => void>();
let nextNestedId = 1;
let entryModule: string | undefined;
let spareCapacity: Int32Array | undefined;

startWorkerRegistry({
  get entryModule() {
    return entryModule;
  },
  get size() {
    return contexts.getStore()?.scope.request.poolSize ?? 1;
  },
  run(module, className, method, args, batch, options) {
    return submitNested({ module, className, method, args, batch }, options);
  },
  spawnBlocking(module, className, method, args, options) {
    return submitNested({ module, className, method, args, blocking: true }, options);
  },
});

function submitNested(request: Omit<JobRequest, "id">, options?: TaskOptions): Promise<unknown> {
  const context = contexts.getStore();
  const scope = context?.scope;
  const priority = options?.priority ?? context?.priority;
  const task = runNested({ ...request, priority, id: nextNestedId++ }, scope, options?.signal);

  if (scope?.active) {
    scope.children.add(task);

    const finished = () => scope.children.delete(task);

    void task.then(finished, finished);
  }

  return task;
}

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

async function execute(request: JobRequest): Promise<unknown> {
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

async function runInline(
  request: JobRequest,
  scope: JobScope | undefined,
  signal?: AbortSignal,
): Promise<unknown> {
  signal?.throwIfAborted();

  // An explicit priority on an inline job also applies to its descendants.
  const result = scope
    ? await contexts.run({ scope, priority: request.priority }, () => execute(request))
    : await execute(request);

  return structuredClone(result);
}

async function runNested(
  request: JobRequest,
  scope: JobScope | undefined,
  signal?: AbortSignal,
): Promise<unknown> {
  signal?.throwIfAborted();

  if (request.blocking && !scope?.active && !scope?.request.blocking) {
    throw new Error("Cannot submit blocking work after its parent worker job has finished");
  }

  // Under saturation the coordinator would send this call straight back.
  // Run it here with the usual argument and result isolation, avoiding both messages.
  const regularPoolFull =
    !request.blocking &&
    (scope?.request.poolSize === 1 ||
      (spareCapacity !== undefined && Atomics.load(spareCapacity, 0) === 0));

  if (!scope?.active || scope.request.blocking || regularPoolFull) {
    // A blocking worker keeps all descendants on its own thread. Routing back
    // into a regular pool whose workers await blocking jobs could deadlock.
    return runInline({ ...request, args: structuredClone(request.args) }, scope, signal);
  }

  const { promise, resolve } = Promise.withResolvers<NestedReply>();

  pending.set(request.id, resolve);

  const parentJobId = scope.request.id;
  let response: NestedReply;
  let subscription: Disposable | undefined;

  try {
    self.postMessage({ kind: "nested", parentJobId, request } satisfies NestedRequest);

    if (signal) {
      const cancel = () =>
        self.postMessage({
          kind: "nested-cancel",
          parentJobId,
          id: request.id,
        } satisfies NestedCancel);

      // A getter can abort during structured cloning. Sending the request first
      // ensures the parent always sees cancellation after admission.
      if (signal.aborted) cancel();
      else subscription = addAbortListener(signal, cancel);
    }

    response = await promise;
  } finally {
    subscription?.[Symbol.dispose]();
    pending.delete(request.id);
  }

  if ("cancelled" in response) {
    // Reasons may be uncloneable. The parent confirms cancellation and the
    // originating isolate still owns the exact reason supplied by its caller.
    if (signal?.aborted) throw signal.reason;

    throw new DOMException("Task was aborted", "AbortError");
  }

  if ("inline" in response) {
    if (response.spareCapacity) spareCapacity = response.spareCapacity;

    if (request.blocking) throw new Error("Blocking work requires a dedicated blocking worker");

    // The parent returned its clone of the submitted args. Execute the original
    // once here without issuing another request to the saturated pool.
    return runInline({ ...request, args: response.args }, scope, signal);
  }

  const { reply } = response;

  if (reply.ok) return reply.value;

  const error = new Error(reply.error.message);

  error.name = reply.error.name;

  if (reply.error.stack) error.stack = reply.error.stack;

  throw error;
}

async function runAssigned(request: JobRequest): Promise<void> {
  // Bun evaluates dynamically imported modules outside the caller's async scope.
  // Bind their decorators to the application's entry path before import starts.
  entryModule = request.entryModule ?? request.module;

  const scope: JobScope = { request, children: new Set(), active: true };

  await contexts.run({ scope, priority: request.priority }, async () => {
    let reply: JobReply;

    try {
      reply = { id: request.id, ok: true, value: await execute(request) };
    } catch (error) {
      reply = { id: request.id, ok: false, error: serializeError(error) };
    }

    // A job may fire a child without awaiting it. Finish submitted children
    // before returning the lane so their replies always reach a live request.
    while (scope.children.size) await Promise.allSettled(scope.children);

    scope.active = false;

    try {
      self.postMessage(reply);
    } catch (error) {
      self.postMessage({
        id: request.id,
        ok: false,
        error: serializeError(error),
      } satisfies JobReply);
    }
  });
}

self.onmessage = ({ data }: MessageEvent<JobRequest | NestedReply>) => {
  if ("kind" in data) {
    const id = "reply" in data ? data.reply.id : data.id;

    pending.get(id)?.(data);

    return;
  }

  void runAssigned(data);
};
