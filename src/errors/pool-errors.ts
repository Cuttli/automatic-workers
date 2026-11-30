export function poolAlreadyConfigured() {
  return new Error("Await closeWorkers() before reconfiguring the shared worker pool.");
}

export function statsInsideWorker() {
  return new Error("Call getWorkerStats() on the coordinator thread to read shared pool counts.");
}

export function invalidPoolLimit(name: string, minimum: number) {
  return new RangeError(
    `Worker pool option ${name} must be a safe integer greater than or equal to ${minimum}.`,
  );
}

export function poolClosed() {
  return new Error("Worker pool is closed to new submissions.");
}

export function batchFinished() {
  return new Error("Cannot submit another chunk after its worker batch has finished.");
}

export function queueFull(blocking: boolean, limit: number) {
  return new Error(
    `The ${blocking ? "blocking" : "regular"} worker queue is full (waiting job limit ${limit}).`,
  );
}

export function parentFinished() {
  return new Error("Cannot submit blocking work after the parent worker job has finished.");
}

export function blockingWorkerRequired() {
  return new Error("Cannot execute a blocking task inline on a regular worker.");
}
