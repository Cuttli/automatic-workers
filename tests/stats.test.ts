import { expect, test } from "bun:test";
import { closeWorkers, configureWorkers, getWorkerStats, schedule } from "automatic-workers";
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
