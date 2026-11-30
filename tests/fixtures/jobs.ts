import { isMainThread, threadId } from "node:worker_threads";
import { multi_threaded } from "automatic-workers";
import { meetOtherWorker } from "./barrier.ts";

export class Jobs {
  static prefix = "worker";

  @multi_threaded(import.meta.url)
  static async meet(label: number, shared: SharedArrayBuffer) {
    meetOtherWorker(shared);

    return { label, threadId, isMainThread };
  }

  @multi_threaded(import.meta.url)
  static async identify(label: number) {
    return { label, threadId, prefix: this.prefix };
  }

  @multi_threaded(import.meta.url)
  static async nested(start?: SharedArrayBuffer, finish?: SharedArrayBuffer) {
    if (start) meetOtherWorker(start);

    const inner = await this.identify(1);

    if (finish) meetOtherWorker(finish);

    return { inner: inner.threadId, outer: threadId };
  }

  @multi_threaded(import.meta.url)
  static async reverseDelay(input: { index: number; delay: number }) {
    await Bun.sleep(input.delay);

    return input.index * 2;
  }

  @multi_threaded(import.meta.url)
  static async unblockMapItem({
    index,
    gate,
    releaseAt = 5,
  }: {
    index: number;
    gate: Int32Array;
    releaseAt?: number;
  }) {
    if (index === 0 && Atomics.wait(gate, 0, 0, 1500) === "timed-out") {
      throw new Error("A busy worker kept the entire first half of the map");
    }

    if (index === releaseAt) {
      Atomics.store(gate, 0, 1);
      Atomics.notify(gate, 0);
    }

    return { index, threadId };
  }

  @multi_threaded(import.meta.url)
  static async failFirstMapItem({ index, gate }: { index: number; gate: Int32Array }) {
    if (index === 0) throw new Error("first item failed");

    // Hold the other lane to expose resubmission after the first lane fails.
    if (Atomics.wait(gate, 0, 0, 400) === "timed-out") Atomics.store(gate, 0, 1);

    return index;
  }

  @multi_threaded(import.meta.url)
  static async fail() {
    throw new RangeError("out of bounds");
  }

  @multi_threaded(import.meta.url)
  static async nestedFailure() {
    return await this.fail();
  }

  @multi_threaded(import.meta.url)
  static async echo(value: unknown) {
    return value;
  }

  @multi_threaded(import.meta.url)
  static async badResult() {
    return () => 1;
  }

  @multi_threaded(import.meta.url)
  static async exit() {
    process.exit(7);
  }
}

@multi_threaded(import.meta.url)
export class ModuleJobs {
  static async identify() {
    return { threadId, isMainThread };
  }
}
