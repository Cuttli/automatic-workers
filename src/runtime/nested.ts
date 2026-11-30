import { abortedTask, deserializeError } from "../errors/worker-errors.ts";
import * as poolErrors from "../errors/pool-errors.ts";
import { addAbortListener } from "node:events";
import { nestedKey } from "../errors/task-errors.ts";
import type { ScheduleOptions } from "../scheduler/options.ts";
import type { JobRequest, NestedRequest, NestedCancel, NestedReply } from "./protocol.ts";
import { contexts, type JobScope } from "./job-context.ts";
import { execute } from "./execute.ts";

declare const self: Worker;

const pending = new Map<number, (reply: NestedReply) => void>();
let nextNestedId = 1;
let spareCapacity: Int32Array | undefined;

export function receiveNestedReply(reply: NestedReply): void {
  const id = "reply" in reply ? reply.reply.id : reply.id;
  pending.get(id)?.(reply);
}

export function submitNested(
  request: Omit<JobRequest, "id">,
  options?: ScheduleOptions,
): Promise<unknown> {
  if (options?.key !== undefined) return Promise.reject(nestedKey());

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
    throw poolErrors.parentFinished();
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

    throw abortedTask();
  }

  if ("inline" in response) {
    if (response.spareCapacity) spareCapacity = response.spareCapacity;

    if (request.blocking) throw poolErrors.blockingWorkerRequired();

    // The parent returned its clone of the submitted args. Execute the original
    // once here without issuing another request to the saturated pool.
    return runInline({ ...request, args: response.args }, scope, signal);
  }

  const { reply } = response;

  if (reply.ok) return reply.value;

  throw deserializeError(reply.error);
}
