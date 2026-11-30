import * as taskErrors from "../errors/task-errors.ts";
/** Queue preference for a waiting job. Jobs of equal priority are dispatched in arrival order. */
export type TaskPriority = "high" | "normal" | "low";

/** Per-submission options for schedule and mapWorkers. */
export interface TaskOptions {
  /** Queue preference. Defaults to normal for top-level calls. Nested calls inherit their parent’s priority. */
  priority?: TaskPriority;

  /** Abort to remove queued work. Once a call has been dispatched it runs to completion. */
  signal?: AbortSignal;
}

/** Options for a single scheduled call. */
export interface ScheduleOptions extends TaskOptions {
  /** Serialize coordinator submissions sharing this string within the same pool. */
  key?: string;
}

export function validateTaskOptions(options: TaskOptions): void {
  const { priority, signal } = options;

  if (
    priority !== undefined &&
    priority !== "high" &&
    priority !== "normal" &&
    priority !== "low"
  ) {
    throw taskErrors.invalidPriority();
  }

  if (signal !== undefined && !(signal instanceof AbortSignal)) {
    throw taskErrors.invalidSignal();
  }
}
