export function invalidHandle() {
  return new TypeError("Pass the handle returned by mutex.handle to Mutex.from().");
}

export function invalidCapacity() {
  return new RangeError(
    "Mutex capacityBytes must be a positive integer no greater than 2147483647.",
  );
}

export function valueTooLarge(bytes: number, capacity: number) {
  return new RangeError(
    `Mutex value needs ${bytes} bytes. Create the mutex with capacityBytes of at least ${bytes} (current capacity: ${capacity}).`,
  );
}

export function invalidTimeout() {
  return new RangeError("Mutex timeoutMs must be a finite nonnegative number.");
}

export function lockTimedOut() {
  return new Error(
    "Timed out waiting for the mutex. Its owner may still be running or may have exited.",
  );
}

export function ownerRequired() {
  return new Error("Call release() on the owning mutex inside its active WithLock callback.");
}

export function asyncCallback() {
  return new TypeError(
    "WithLock requires a synchronous callback. Await other work outside the lock.",
  );
}
