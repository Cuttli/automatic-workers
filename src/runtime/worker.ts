import { serializeError } from "../errors/worker-errors.ts";
import { type JobRequest, type JobReply, type NestedReply } from "./protocol.ts";
import { startWorkerRegistry } from "./registry.ts";
import { contexts, type JobScope } from "./job-context.ts";
import { execute } from "./execute.ts";
import { submitNested, receiveNestedReply } from "./nested.ts";

declare const self: Worker;
let entryModule: string | undefined;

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
    receiveNestedReply(data);

    return;
  }

  void runAssigned(data);
};
