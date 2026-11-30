import type { WorkerErrorData } from "../errors/worker-errors.ts";
import type { TaskPriority } from "../scheduler/options.ts";

export interface JobRequest {
  id: number;
  module: string;
  className: string;
  method: string;
  args: unknown[];
  priority?: TaskPriority;
  batch?: boolean;
  blocking?: boolean;
  poolSize?: number;
  entryModule?: string;
}

export type JobReply =
  { id: number; ok: true; value: unknown } | { id: number; ok: false; error: WorkerErrorData };

export interface NestedRequest {
  kind: "nested";
  parentJobId: number;
  request: JobRequest;
}

export interface NestedCancel {
  kind: "nested-cancel";
  parentJobId: number;
  id: number;
}

export type NestedReply =
  | { kind: "nested-result"; id: number; cancelled: true }
  | { kind: "nested-result"; id: number; inline: true; args: unknown[]; spareCapacity?: Int32Array }
  | { kind: "nested-result"; reply: JobReply };
