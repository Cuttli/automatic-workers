import { basename } from "node:path";
import { isMainThread, threadId } from "node:worker_threads";
import { multi_threaded, spawnBlocking } from "automatic-workers";

@multi_threaded(import.meta.url)
export class BlockingJobs {
  static prefix = "job";

  static inspect(path: string) {
    return { label: this.prefix + "/" + basename(path), isMainThread, threadId };
  }

  static hold(gate: Int32Array) {
    // Wake the caller after entering blocking code. Only the caller can release us.
    Atomics.store(gate, 0, 1);
    Atomics.notify(gate, 0);

    if (Atomics.wait(gate, 1, 0, 1500) === "timed-out") {
      throw new Error("The blocked worker never received the caller's release");
    }

    return threadId;
  }

  static async regularThread() {
    return threadId;
  }

  static async fromRegular() {
    const child = await spawnBlocking(this.inspect, "/nested");

    return { parent: threadId, child: child.threadId };
  }

  static fromBlocking() {
    return spawnBlocking(this.inspect, "/nested").then((child) => ({
      parent: threadId,
      child: child.threadId,
    }));
  }

  static fail() {
    throw new RangeError("blocking job failed");
  }

  static echo(value: unknown) {
    return value;
  }

  static badResult() {
    return () => 1;
  }
}
