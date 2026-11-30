import { expect, test } from "bun:test";
import { closeWorkers, configureWorkers, getWorkerStats, schedule } from "automatic-workers";
import { SchedulingJobs } from "./fixtures/scheduling-jobs.ts";
import { BlockingJobs } from "./fixtures/blocking-jobs.ts";

test("stats observe queue removal and drain without starting idle lanes", async () => {
  const empty = { workers: 0, running: 0, queued: 0 };

  expect(getWorkerStats()).toEqual({ regular: empty, blocking: empty });
  configureWorkers({ size: 1, blockingSize: 1 });

  const gate = new Int32Array(new SharedArrayBuffer(8));
  const active = schedule(BlockingJobs.hold, [gate]);
  const controller = new AbortController();
  const pending = schedule(BlockingJobs.inspect, ["waiting"], { signal: controller.signal });

  try {
    expect(getWorkerStats()).toEqual({
      regular: empty,
      blocking: { workers: 1, running: 1, queued: 1 },
    });
    controller.abort();
    await expect(pending).rejects.toHaveProperty("name", "AbortError");
    expect(getWorkerStats().blocking.queued).toBe(0);
  } finally {
    Atomics.store(gate, 1, 1);
    Atomics.notify(gate, 1);
    await Promise.allSettled([active, pending]);
    await closeWorkers();
  }

  expect(getWorkerStats()).toEqual({ regular: empty, blocking: empty });
});

test("idle threads retire independently and both lanes restart after a burst", async () => {
  configureWorkers({ size: 2, blockingSize: 1, idleTimeoutMs: 20 });
  const gate = new Int32Array(new SharedArrayBuffer(8));
  const held = SchedulingJobs.hold(gate);

  try {
    const [regular, blocking] = await Promise.all([
      SchedulingJobs.currentThread(),
      schedule(BlockingJobs.inspect, ["first"]),
    ]);

    const deadline = performance.now() + 1000;
    while (performance.now() < deadline) {
      const { regular, blocking } = getWorkerStats();
      if (regular.workers === 1 && blocking.workers === 0) break;
      await Bun.sleep(5);
    }

    expect(getWorkerStats()).toEqual({
      regular: { workers: 1, running: 1, queued: 0 },
      blocking: { workers: 0, running: 0, queued: 0 },
    });

    expect(await SchedulingJobs.currentThread()).not.toBe(regular);
    expect((await schedule(BlockingJobs.inspect, ["next"])).threadId).not.toBe(blocking.threadId);
  } finally {
    Atomics.store(gate, 1, 1);
    Atomics.notify(gate, 1);
    await held;
    await closeWorkers();
  }
});
