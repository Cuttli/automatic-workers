/** Cloneable error fields sent in worker replies. */
export interface WorkerErrorData {
  name: string;
  message: string;
  stack?: string;
}

export function workerFailed(message: string): Error {
  return new Error(message || "The worker failed before returning a result.");
}

export function abortedTask(): DOMException {
  return new DOMException("Task was aborted before dispatch.", "AbortError");
}

/** Rebuild a rejected job's error on the thread that submitted it. */
export function deserializeError(data: WorkerErrorData): Error {
  const error = new Error(data.message);

  error.name = data.name;
  if (data.stack) error.stack = data.stack;

  return error;
}

export function serializeError(thrown: unknown): WorkerErrorData {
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

export function unreadableWorkerMessage() {
  return new Error("The coordinator could not deserialize a message from the worker.");
}

export function workerExited(code: number) {
  return new Error(`Worker exited with code ${code} before returning the active job result.`);
}
