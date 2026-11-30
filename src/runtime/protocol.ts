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
  | { id: number; ok: true; value: unknown }
  | { id: number; ok: false; error: { name: string; message: string; stack?: string } };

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

export function serializeError(thrown: unknown): { name: string; message: string; stack?: string } {
  try {
    if (thrown instanceof Error) {
      return {
        name: String(thrown.name),
        message: String(thrown.message),
        stack: typeof thrown.stack === "string" ? thrown.stack : undefined,
      };
    }

    return { name: "Error", message: String(thrown) };
  } catch {
    // Even a thrown proxy or a throwing toString must settle the parent promise.
    return { name: "Error", message: "Worker threw a value that could not be serialized" };
  }
}
