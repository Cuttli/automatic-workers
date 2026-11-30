import { threadId } from "node:worker_threads";
import { multi_threaded, schedule } from "automatic-workers";

function waitForRelease(gate: Int32Array) {
  Atomics.store(gate, 0, 1);
  Atomics.notify(gate, 0);

  if (Atomics.wait(gate, 1, 0, 1500) === "timed-out") throw new Error("Gate was never released");

  return "completed";
}

@multi_threaded(import.meta.url)
export class SchedulingJobs {
  static async hold(gate: Int32Array) {
    return waitForRelease(gate);
  }

  static async currentThread() {
    return threadId;
  }

  static async observeCapacity(gate: Int32Array) {
    const busy = await this.currentThread();

    waitForRelease(gate);

    const spare = await this.currentThread();

    return { parent: threadId, busy, spare };
  }

  static async record(counter: Int32Array) {
    return Atomics.add(counter, 0, 1);
  }

  static recordSync(counter: Int32Array) {
    return Atomics.add(counter, 0, 1);
  }

  static async mapItem(input: { index: number; gate: Int32Array; visits: Int32Array }) {
    Atomics.add(input.visits, input.index, 1);

    if (input.index < 2) waitForRelease(input.gate);

    return input.index * 3;
  }

  static async cancelBlocking(counter: Int32Array) {
    const controller = new AbortController();
    const pending = schedule(this.recordSync, [counter], { signal: controller.signal });

    controller.abort();

    try {
      await pending;

      return "completed";
    } catch (error) {
      return (error as Error).name;
    }
  }
}
