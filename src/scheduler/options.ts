/** Queue preference for a waiting job. Jobs of equal priority are dispatched in arrival order. */
export type TaskPriority = "high" | "normal" | "low";

/** Per-submission options for schedule and mapWorkers. */
export interface TaskOptions {
  /** Queue preference. Defaults to normal for top-level calls. Nested calls inherit their parent’s priority. */
  priority?: TaskPriority;

  /** Abort to remove queued work. Once a call has been dispatched it runs to completion. */
  signal?: AbortSignal;
}

export function validateTaskOptions(options: TaskOptions): void {
  const { priority, signal } = options;

  if (
    priority !== undefined &&
    priority !== "high" &&
    priority !== "normal" &&
    priority !== "low"
  ) {
    throw new TypeError("Task priority must be high, normal, or low");
  }

  if (signal !== undefined && !(signal instanceof AbortSignal)) {
    throw new TypeError("Task signal must be an AbortSignal");
  }
}
