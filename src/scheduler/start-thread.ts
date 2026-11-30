import {
  deserializeError,
  workerFailed,
  workerExited,
  unreadableWorkerMessage,
} from "../errors/worker-errors.ts";
import type { JobReply, NestedRequest, NestedCancel } from "../runtime/protocol.ts";
import type { Job } from "./queue.ts";

type Thread = Worker & Pick<Bun.Worker, "ref" | "unref">;

export interface Slot {
  worker: Thread;
  stopping: boolean;
  idleSince?: number;
  retired?: boolean;
  hasCapacityHint?: boolean;
  children?: Map<number, { parentJobId: number; controller: AbortController }>;
  job?: Job;
}

interface ThreadEvents {
  nested(slot: Slot, request: NestedRequest): Promise<void>;
  finished(slot: Slot): void;
  failed(slot: Slot, error: unknown): void;
  closed(slot: Slot): void;
}

/** Start one Bun worker and connect its messages to the lane that owns it. */
export function startThread(events: ThreadEvents): Slot {
  const worker = new Worker(new URL("../runtime/worker.ts", import.meta.url)) as Thread;
  const slot: Slot = { worker, stopping: false };

  worker.addEventListener(
    "message",
    ({ data }: MessageEvent<JobReply | NestedRequest | NestedCancel>) => {
      if (slot.stopping || !data || typeof data !== "object") return;

      if ("kind" in data) {
        if (
          data.kind === "nested" &&
          Number.isSafeInteger(data.parentJobId) &&
          Number.isSafeInteger(data.request?.id) &&
          Array.isArray(data.request.args)
        ) {
          void events.nested(slot, data);
        } else if (data.kind === "nested-cancel") {
          const child = slot.children?.get(data.id);

          if (child && child.parentJobId === data.parentJobId) child.controller.abort();
        }

        return;
      }

      if (!slot.job || data.id !== slot.job.request.id) return;

      if (data.ok === true) {
        slot.job.resolve(data.value);
      } else if (data.ok === false && typeof data.error?.message === "string") {
        slot.job.reject(deserializeError(data.error));
      } else {
        return;
      }

      events.finished(slot);
    },
  );

  worker.addEventListener("error", (event) => events.failed(slot, workerFailed(event.message)));
  worker.addEventListener("messageerror", () => events.failed(slot, unreadableWorkerMessage()));
  worker.addEventListener(
    "close",
    (event) => {
      // The job may have produced side effects before crashing. Only queued jobs
      // may be reassigned to a replacement worker.
      slot.job?.reject(workerExited((event as CloseEvent).code));
      events.closed(slot);
    },
    { once: true },
  );

  return slot;
}
