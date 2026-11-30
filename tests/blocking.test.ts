import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { closeWorkers, configureWorkers, spawn_blocking, spawnBlocking } from "automatic-workers";
import { BlockingJobs } from "./fixtures/blocking-jobs.ts";

describe("blocking workers", () => {
  beforeEach(() => configureWorkers({ size: 1, blockingSize: 1, blockingMaxQueue: 1 }));
  afterEach(() => closeWorkers());

  test("a synchronous static method stays local until explicitly spawned", async () => {
    const local = BlockingJobs.inspect("/path/a");

    expect(local).toEqual({ label: "job/a", isMainThread: true, threadId: 0 });

    const first = await spawnBlocking(BlockingJobs.inspect, "/path/b");
    const next = await spawn_blocking(BlockingJobs.inspect, "/path/c");

    expect(first).toEqual({ label: "job/b", isMainThread: false, threadId: expect.any(Number) });
    expect(first.threadId).toBeGreaterThan(0);
    expect(next).toEqual({ label: "job/c", isMainThread: false, threadId: first.threadId });
  });

  test("a saturated blocking lane leaves the main thread and ordinary worker responsive", async () => {
    const gate = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
    const held = spawnBlocking(BlockingJobs.hold, gate);
    const queued = spawnBlocking(BlockingJobs.inspect, "queued");

    try {
      await expect(spawnBlocking(BlockingJobs.inspect, "overflow")).rejects.toThrow(
        "The blocking worker queue is full (waiting job limit 1).",
      );

      const arrived = await Atomics.waitAsync(gate, 0, 0, 1500).value;

      expect(arrived).not.toBe("timed-out");
      // Running this timer and the regular job before release proves both lanes make progress.
      await Bun.sleep(1);

      const worker = await BlockingJobs.regularThread();

      expect(worker).toBeGreaterThan(0);
      Atomics.store(gate, 1, 1);
      Atomics.notify(gate, 1);

      const blockingWorker = await held;

      expect(worker).not.toBe(blockingWorker);
      expect((await queued).threadId).toBe(blockingWorker);
    } finally {
      Atomics.store(gate, 1, 1);
      Atomics.notify(gate, 1);
      await Promise.allSettled([held, queued]);
    }
  });

  test("a regular worker uses the blocking lane even when its own lane is full", async () => {
    const { parent, child } = await BlockingJobs.fromRegular();

    expect(parent).toBeGreaterThan(0);
    expect(child).toBeGreaterThan(0);
    expect(parent).not.toBe(child);
  });

  test("a blocking job can spawn another blocking call on its own thread", async () => {
    const { parent, child } = await spawnBlocking(BlockingJobs.fromBlocking);

    expect(parent).toBeGreaterThan(0);
    expect(child).toBe(parent);
  });

  test("blocking errors and clone failures reject the caller and the lane recovers", async () => {
    await expect(spawnBlocking(BlockingJobs.fail)).rejects.toMatchObject({
      name: "RangeError",
      message: "blocking job failed",
    });
    await expect(spawnBlocking(BlockingJobs.echo, () => 1)).rejects.toThrow();
    await expect(spawnBlocking(BlockingJobs.badResult)).rejects.toThrow();
    expect(await spawnBlocking(BlockingJobs.echo, 42)).toBe(42);
  });

  test("shutdown lets an accepted regular job finish a blocking descendant", async () => {
    const pending = BlockingJobs.fromRegular();
    const closing = closeWorkers();

    try {
      const { parent, child } = await pending;

      expect(child).toBeGreaterThan(0);
      expect(parent).not.toBe(child);
    } finally {
      await closing;
    }
  });

  test("shutdown drains running and queued blocking jobs and rejects late submissions", async () => {
    const gate = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
    const first = spawnBlocking(BlockingJobs.hold, gate);
    const second = spawnBlocking(BlockingJobs.inspect, "queued");
    const closing = closeWorkers();

    try {
      await expect(spawnBlocking(BlockingJobs.inspect, "late")).rejects.toThrow();
    } finally {
      Atomics.store(gate, 1, 1);
      Atomics.notify(gate, 1);
      await closing;
    }

    expect((await second).threadId).toBe(await first);
  });
});
