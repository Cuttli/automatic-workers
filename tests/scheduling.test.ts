import { afterEach, describe, expect, test } from "bun:test";
import {
  closeWorkers,
  configureWorkers,
  getWorkerStats,
  mapWorkers,
  schedule,
} from "automatic-workers";
import { BlockingJobs } from "./fixtures/blocking-jobs.ts";
import { SchedulingJobs } from "./fixtures/scheduling-jobs.ts";

function shared(length = 1) {
  return new Int32Array(new SharedArrayBuffer(length * Int32Array.BYTES_PER_ELEMENT));
}

async function entered(gate: Int32Array) {
  expect(await Atomics.waitAsync(gate, 0, 0, 1500).value).not.toBe("timed-out");
}

function release(gate: Int32Array) {
  Atomics.store(gate, 1, 1);
  Atomics.notify(gate, 1);
}

describe("job scheduling", () => {
  afterEach(() => closeWorkers());

  test("same-key jobs keep FIFO across lanes and priorities while other keys can run", async () => {
    configureWorkers({ size: 2, blockingSize: 1 });
    const gate = shared(2);
    const counter = shared();
    const held = schedule(SchedulingJobs.hold, [gate], { key: "a" });

    try {
      await entered(gate);

      const first = schedule(SchedulingJobs.recordSync, [counter], { key: "a", priority: "low" });
      const second = schedule(SchedulingJobs.record, [counter], { key: "a", priority: "high" });

      expect(await schedule(SchedulingJobs.record, [counter], { key: "b" })).toBe(0);
      expect(getWorkerStats().blocking.queued).toBe(1);

      const closing = closeWorkers();
      release(gate);
      expect(await Promise.all([first, second])).toEqual([1, 2]);
      await closing;
    } finally {
      release(gate);
      await held;
    }
  });

  test("cancelling a same-key waiter frees queue capacity and a failed job releases its key", async () => {
    configureWorkers({ size: 2, maxQueue: 1 });
    const gate = shared(2);
    const counter = shared();
    const held = schedule(SchedulingJobs.hold, [gate], { key: "a" });

    try {
      await entered(gate);
      const controller = new AbortController();
      const waiting = schedule(SchedulingJobs.record, [counter], {
        key: "a",
        signal: controller.signal,
      });

      await expect(schedule(SchedulingJobs.record, [counter], { key: "a" })).rejects.toThrow(
        "queue is full",
      );
      controller.abort();
      await expect(waiting).rejects.toMatchObject({ name: "AbortError" });

      const failed = schedule(SchedulingJobs.record, [null as unknown as Int32Array], { key: "a" });
      release(gate);
      await expect(failed).rejects.toThrow();
      expect(await schedule(SchedulingJobs.record, [counter], { key: "a" })).toBe(0);
    } finally {
      release(gate);
      await held;
    }
  });

  test("a busy parent can use a newly freed worker on its next nested call", async () => {
    configureWorkers({ size: 2 });

    const siblingGate = shared(2);
    const parentGate = shared(2);
    const sibling = SchedulingJobs.hold(siblingGate);
    const parent = SchedulingJobs.observeCapacity(parentGate);

    try {
      await entered(parentGate);
      release(siblingGate);
      await sibling;
      release(parentGate);

      const { busy, spare, parent: owner } = await parent;

      expect(busy).toBe(owner);
      expect(spare).not.toBe(owner);
    } finally {
      release(siblingGate);
      release(parentGate);
      await Promise.allSettled([parent, sibling]);
    }
  });

  test("the next free thread prefers high, then normal, then low priority", async () => {
    configureWorkers({ size: 1 });

    const gate = shared(2);
    const held = SchedulingJobs.hold(gate);
    const counter = shared();

    try {
      await entered(gate);

      const low = schedule(SchedulingJobs.record, [counter], { priority: "low" });
      const normal = schedule(SchedulingJobs.record, [counter], {});
      const high = schedule(SchedulingJobs.record, [counter], { priority: "high" });

      release(gate);
      expect(await Promise.all([low, normal, high])).toEqual([2, 1, 0]);
    } finally {
      release(gate);
      await held;
    }
  });

  test("competing priorities preserve FIFO and admit the oldest low job within eight dispatches", async () => {
    configureWorkers({ size: 1, maxQueue: 40 });

    const gate = shared(2);
    const held = SchedulingJobs.hold(gate);
    const counter = shared();
    const priorities = ["low", "normal", "high"] as const;
    const jobs: { priority: (typeof priorities)[number]; started: Promise<number> }[] = [];

    try {
      await entered(gate);

      for (let i = 0; i < 10; i++) {
        for (const priority of priorities) {
          jobs.push({
            priority,
            started: schedule(SchedulingJobs.record, [counter], { priority }),
          });
        }
      }
    } finally {
      release(gate);
      await held;
    }

    const starts = await Promise.all(jobs.map((job) => job.started));

    expect(starts[jobs.findIndex((job) => job.priority === "high")]).toBe(0);
    expect(starts[0]!).toBeLessThan(8);

    for (const priority of priorities) {
      const positions = starts.filter((_, index) => jobs[index]!.priority === priority);

      expect(positions).toEqual(positions.toSorted((a, b) => a - b));
    }
  });

  test.each(["regular", "blocking"] as const)(
    "%s cancellation frees the queued slot immediately",
    async (lane) => {
      configureWorkers({ size: 1, maxQueue: 1, blockingSize: 1, blockingMaxQueue: 1 });

      const gate = shared(2);
      const held =
        lane === "regular" ? SchedulingJobs.hold(gate) : schedule(BlockingJobs.hold, [gate], {});
      const method: (counter: Int32Array) => number | Promise<number> =
        lane === "regular" ? SchedulingJobs.record : SchedulingJobs.recordSync;
      const counter = shared();

      try {
        await entered(gate);

        const controller = new AbortController();
        const cancelled = schedule(method, [counter], { signal: controller.signal });
        const rejected = expect(cancelled).rejects.toMatchObject({ name: "AbortError" });

        controller.abort();

        // Enqueue before yielding. The cancelled call should already have released capacity.
        const replacement = schedule(method, [counter], {});

        release(gate);
        await rejected;
        expect(await replacement).toBe(0);
        expect(Atomics.load(counter, 0)).toBe(1);
      } finally {
        release(gate);
        await held;
      }
    },
  );

  test("an already-aborted signal prevents dispatch and aborting after start preserves the result", async () => {
    configureWorkers({ size: 1 });

    const counter = shared();

    await expect(
      schedule(SchedulingJobs.record, [counter], { signal: AbortSignal.abort() }),
    ).rejects.toMatchObject({ name: "AbortError" });
    expect(Atomics.load(counter, 0)).toBe(0);

    const gate = shared(2);
    const controller = new AbortController();
    const started = schedule(SchedulingJobs.hold, [gate], { signal: controller.signal });

    try {
      await entered(gate);
      controller.abort();
    } finally {
      release(gate);
    }

    expect(await started).toBe("completed");
  });

  test("a map can finish on one free worker with no waiting capacity", async () => {
    configureWorkers({ size: 2, maxQueue: 0 });

    const gate = shared(2);
    const held = SchedulingJobs.hold(gate);
    const counter = shared();

    try {
      await entered(gate);

      const inputs = Array.from({ length: 8 }, () => counter);
      expect(await mapWorkers(SchedulingJobs.record, inputs)).toEqual([0, 1, 2, 3, 4, 5, 6, 7]);
      expect(getWorkerStats().regular.queued).toBe(0);
    } finally {
      release(gate);
      await held;
    }
  });

  test("a map waiting behind busy workers uses one queue slot and expands after they finish", async () => {
    configureWorkers({ size: 2, maxQueue: 1 });

    const heldGate = shared(2);
    const firstGate = shared(2);
    const restGate = shared(2);
    const held = [SchedulingJobs.hold(heldGate), SchedulingJobs.hold(heldGate)];
    const gates = [firstGate, restGate, restGate, restGate];
    const mapped = mapWorkers(SchedulingJobs.hold, gates);

    // Observe rejection immediately while the gates are closed.
    const settled = Promise.allSettled([mapped]);

    try {
      expect(getWorkerStats().regular.queued).toBe(1);
      release(heldGate);
      await Promise.all(held);
      await entered(firstGate);

      release(firstGate);
      await entered(restGate);
      expect(getWorkerStats().regular.running).toBe(2);
      release(restGate);
      expect(await mapped).toEqual(gates.map(() => "completed"));
    } finally {
      for (const gate of [heldGate, firstGate, restGate]) release(gate);

      await Promise.allSettled(held);
      await settled;
    }
  });

  test("ordered maps accept scheduling options and aborting a queued map prevents its work", async () => {
    configureWorkers({ size: 2, maxQueue: 4 });

    const gate = shared(2);
    const visits = shared(64);
    const inputs = Array.from({ length: visits.length }, (_, index) => ({ index, gate, visits }));
    const occupied = [SchedulingJobs.hold(gate), SchedulingJobs.hold(gate)];

    try {
      const controller = new AbortController();
      const pending = mapWorkers(SchedulingJobs.mapItem, inputs, {
        priority: "low",
        signal: controller.signal,
      });
      const rejected = expect(pending).rejects.toMatchObject({ name: "AbortError" });

      controller.abort();
      await rejected;
      expect(visits.some((count) => count > 0)).toBe(false);
    } finally {
      release(gate);
      await Promise.all(occupied);
    }

    expect(await mapWorkers(SchedulingJobs.mapItem, inputs, { priority: "high" })).toEqual(
      inputs.map((input) => input.index * 3),
    );
    expect(visits.every((count) => count === 1)).toBe(true);
  });

  test("aborting an active map stops it from claiming more chunks", async () => {
    configureWorkers({ size: 2 });

    const gate = shared(2);
    const visits = shared(64);
    const inputs = Array.from({ length: visits.length }, (_, index) => ({ index, gate, visits }));
    const controller = new AbortController();
    const pending = mapWorkers(SchedulingJobs.mapItem, inputs, { signal: controller.signal });

    try {
      await entered(gate);
      controller.abort();
    } finally {
      release(gate);
    }

    await expect(pending).rejects.toMatchObject({ name: "AbortError" });
    await closeWorkers();
    expect(visits[0]! + visits[1]!).toBeGreaterThan(0);
    expect(visits.slice(2).some((count) => count > 0)).toBe(false);
  });

  test("a regular worker can cancel a queued job on a busy blocking lane", async () => {
    configureWorkers({ size: 1, blockingSize: 1, blockingMaxQueue: 1 });

    const gate = shared(2);
    const counter = shared();
    const held = schedule(BlockingJobs.hold, [gate], {});

    try {
      await entered(gate);
      expect(await SchedulingJobs.cancelBlocking(counter)).toBe("AbortError");
    } finally {
      release(gate);
      await held;
    }

    expect(await schedule(SchedulingJobs.recordSync, [counter], {})).toBe(0);
  });
});
