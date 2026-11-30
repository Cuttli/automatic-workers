// A call can finish only after a second worker reaches the same shared counter.
export function meetOtherWorker(shared: SharedArrayBuffer): void {
  const arrivals = new Int32Array(shared);

  if (Atomics.add(arrivals, 0, 1) === 0) {
    if (Atomics.wait(arrivals, 0, 1, 1500) === "timed-out") {
      throw new Error("Second worker never reached the barrier");
    }
  } else {
    Atomics.notify(arrivals, 0);
  }
}
