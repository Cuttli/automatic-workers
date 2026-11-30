import { fileURLToPath } from "node:url";
import { expect, test } from "bun:test";
import { closeWorkers, configureWorkers, mapWorkers, WorkerPool } from "automatic-workers";
import { Jobs, ModuleJobs } from "./fixtures/jobs.ts";

const moduleUrl = new URL("./fixtures/jobs.ts", import.meta.url).href;

async function runFixture(filename: string, ...args: string[]): Promise<string> {
  const path = fileURLToPath(new URL(`./fixtures/${filename}`, import.meta.url));
  const child = Bun.spawn([process.execPath, path, ...args], { stdout: "pipe", stderr: "pipe" });
  // A leaked worker reference would otherwise leave a child behind after the test times out.
  const watchdog = setTimeout(() => child.kill(), 3500);

  try {
    const [status, output, errors] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);

    expect(errors).toBe("");
    expect(status).toBe(0);

    return output;
  } finally {
    clearTimeout(watchdog);
    child.kill();
  }
}

test.each(["--close", "--idle-exit"])(
  "bare decorator in a Bun entrypoint exits cleanly (%s)",
  async (flag) => {
    const reply = JSON.parse(await runFixture("main.ts", flag));

    expect(reply.value).toBe(12);
    expect(reply.threadId).toBeGreaterThan(0);
  },
);

test("a module-local entry class can dispatch nested jobs", async () => {
  expect((await runFixture("local-class.ts")).trim()).toBe("ok");
});

test("one class decorator keeps main on its caller and dispatches async helpers across workers", async () => {
  const reply = JSON.parse(await runFixture("class-main.ts"));

  expect(reply.isMainThread).toBe(true);
  expect(reply.threadId).toBe(0);

  const [add, double] = reply.concurrent;

  expect(add).toMatchObject({ value: 10, isMainThread: false });
  expect(double).toMatchObject({ value: 13, isMainThread: false });
  expect(reply.parent).toBeGreaterThan(0);
  expect(new Set([reply.parent, add.threadId, double.threadId]).size).toBe(3);
  expect(reply.mapped).toEqual([
    { value: 12, isMainThread: false, threadId: expect.any(Number) },
    { value: 8, isMainThread: false, threadId: expect.any(Number) },
  ]);
});

test("an imported class can supply its own module URL once", async () => {
  configureWorkers({ size: 1 });

  try {
    const reply = await ModuleJobs.identify();

    expect(reply.isMainThread).toBe(false);
    expect(reply.threadId).toBeGreaterThan(0);
  } finally {
    await closeWorkers();
  }
});

test("decorated calls reach two real threads concurrently and keep their own replies", async () => {
  configureWorkers({ size: 2 });

  try {
    const shared = new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT);
    const results = await Promise.all([Jobs.meet(5, shared), Jobs.meet(9, shared)]);

    expect(results.map((result) => result.label)).toEqual([5, 9]);
    expect(results.every((result) => !result.isMainThread)).toBe(true);
    expect(new Set(results.map((result) => result.threadId)).size).toBe(2);
  } finally {
    await closeWorkers();
  }
});

test("nested work stays local in a one-worker pool", async () => {
  configureWorkers({ size: 1, maxQueue: 0 });

  try {
    const { inner, outer } = await Jobs.nested();

    expect(outer).toBeGreaterThan(0);
    expect(inner).toBe(outer);
  } finally {
    await closeWorkers();
  }
});

test("two occupied workers execute nested calls locally without waiting for each other", async () => {
  configureWorkers({ size: 2, maxQueue: 0 });

  try {
    const start = new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT);
    const finish = new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT);
    const replies = await Promise.all([Jobs.nested(start, finish), Jobs.nested(start, finish)]);

    expect(replies[0]!.outer).not.toBe(replies[1]!.outer);

    for (const reply of replies) expect(reply.inner).toBe(reply.outer);
  } finally {
    await closeWorkers();
  }
});

test("nested failures propagate to the root caller and leave the pool usable", async () => {
  configureWorkers({ size: 2 });

  try {
    await expect(Jobs.nestedFailure()).rejects.toMatchObject({
      name: "RangeError",
      message: "out of bounds",
    });
    expect(await Jobs.echo("recovered")).toBe("recovered");
  } finally {
    await closeWorkers();
  }
});

test("closing the pool drains a parent that still needs to submit nested work", async () => {
  const pool = new WorkerPool({ size: 2 });
  const parent = pool.run(moduleUrl, "Jobs", "nested", []);
  const closing = pool.close();

  try {
    await expect(pool.run(moduleUrl, "Jobs", "echo", [1])).rejects.toThrow();
    await expect(parent).resolves.toMatchObject({
      inner: expect.any(Number),
      outer: expect.any(Number),
    });
  } finally {
    await closing;
  }
});

test("mapWorkers handles empty input and returns delayed results in input order", async () => {
  configureWorkers({ size: 2 });

  try {
    expect(await mapWorkers(Jobs.reverseDelay, [])).toEqual([]);

    const inputs = Array.from({ length: 20 }, (_, index) => ({
      index,
      delay: index === 0 ? 60 : 0,
    }));

    expect(await mapWorkers(Jobs.reverseDelay, inputs)).toEqual(
      inputs.map((input) => input.index * 2),
    );
  } finally {
    await closeWorkers();
  }
});

test("a free worker can process a later item while the first map item is blocked", async () => {
  configureWorkers({ size: 2, maxQueue: 0 });

  try {
    const gate = new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT));
    const inputs = Array.from({ length: 32 }, (_, index) => ({ index, gate }));
    const results = await mapWorkers(Jobs.unblockMapItem, inputs);

    expect(results.map((result) => result.index)).toEqual(inputs.map((input) => input.index));
    expect(results[0]!.threadId).not.toBe(results[5]!.threadId);
  } finally {
    await closeWorkers();
  }
});

test("shutdown drains every wave of an accepted map with zero queue capacity", async () => {
  configureWorkers({ size: 2, maxQueue: 0 });

  const inputs = Array.from({ length: 64 }, (_, index) => ({ index, delay: 1 }));
  const pending = mapWorkers(Jobs.reverseDelay, inputs);
  const closing = closeWorkers();

  try {
    await expect(Jobs.echo("late")).rejects.toThrow();
    expect(await pending).toEqual(inputs.map((input) => input.index * 2));
  } finally {
    await closing;
  }
});

test("a map failure stops future chunks from being dispatched", async () => {
  configureWorkers({ size: 2, maxQueue: 0 });

  const gate = new Int32Array(new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT));
  const submitted = new Set<number>();
  const inputs = Array.from({ length: 64 }, (_, index) => ({
    gate,
    // Bun reads this getter on the caller when it clones an outgoing chunk.
    get index() {
      submitted.add(index);

      return index;
    },
  }));
  let countAtFailure: number;

  try {
    await expect(mapWorkers(Jobs.failFirstMapItem, inputs)).rejects.toThrow("first item failed");
    countAtFailure = submitted.size;
    expect(countAtFailure).toBeGreaterThan(0);
    expect(countAtFailure).toBeLessThan(inputs.length);
  } finally {
    Atomics.store(gate, 0, 1);
    Atomics.notify(gate, 0);
    await closeWorkers();
  }

  expect(submitted.size).toBe(countAtFailure);
});

test("the first slow item does not hold the next item in its batch", async () => {
  configureWorkers({ size: 2 });

  const gate = new Int32Array(new SharedArrayBuffer(4));
  const inputs = Array.from({ length: 128 }, (_, index) => ({ index, gate, releaseAt: 1 }));

  try {
    const rows = await mapWorkers(Jobs.unblockMapItem, inputs);

    expect(rows.map((row) => row.index)).toEqual(inputs.map((item) => item.index));
    expect(rows[0].threadId).not.toBe(rows[1].threadId);
  } finally {
    await closeWorkers();
  }
});

test("one worker handles a FIFO burst, preserves the static receiver, and drains on close", async () => {
  const pool = new WorkerPool({ size: 1, maxQueue: 32 });
  const labels = Array.from({ length: 32 }, (_, i) => i);
  const finished: number[] = [];

  try {
    const pending = labels.map((label) =>
      pool.run(moduleUrl, "Jobs", "identify", [label]).then((result) => {
        finished.push(label);

        return result as { label: number; threadId: number; prefix: string };
      }),
    );
    const closing = pool.close();

    await expect(pool.run(moduleUrl, "Jobs", "identify", [-1])).rejects.toThrow();

    const results = await Promise.all(pending);

    await closing;
    expect(finished).toEqual(labels);
    expect(results.map((result) => result.label)).toEqual(labels);
    expect(new Set(results.map((result) => result.threadId)).size).toBe(1);
    expect(results.every((result) => result.prefix === "worker")).toBe(true);
  } finally {
    await pool.close();
  }
});

test("queue capacity bounds the number of waiting calls", async () => {
  const pool = new WorkerPool({ size: 1, maxQueue: 1 });

  try {
    const first = pool.run(moduleUrl, "Jobs", "echo", [1]);
    const second = pool.run(moduleUrl, "Jobs", "echo", [2]);

    await expect(pool.run(moduleUrl, "Jobs", "echo", [3])).rejects.toThrow(
      "The regular worker queue is full (waiting job limit 1).",
    );
    expect(await Promise.all([first, second])).toEqual([1, 2]);
    expect(await pool.run(moduleUrl, "Jobs", "echo", [4])).toBe(4);
  } finally {
    await pool.close();
  }
});

test("remote errors and clone failures reject the caller and leave the worker usable", async () => {
  const pool = new WorkerPool({ size: 1 });

  try {
    await expect(pool.run(moduleUrl, "Jobs", "fail", [])).rejects.toMatchObject({
      name: "RangeError",
      message: "out of bounds",
    });
    await expect(pool.run(moduleUrl, "Jobs", "echo", [() => 1])).rejects.toThrow();
    await expect(pool.run(moduleUrl, "Jobs", "badResult", [])).rejects.toThrow();
    expect(await pool.run(moduleUrl, "Jobs", "echo", [new Uint8Array([2, 4])])).toEqual(
      new Uint8Array([2, 4]),
    );
  } finally {
    await pool.close();
  }
});

test("a crashed worker rejects its active job and the replacement handles queued work", async () => {
  const pool = new WorkerPool({ size: 1 });

  try {
    const exit = pool.run(moduleUrl, "Jobs", "exit", []);
    const queued = pool.run(moduleUrl, "Jobs", "echo", ["survived"]);

    await expect(exit).rejects.toThrow();
    expect(await queued).toBe("survived");
  } finally {
    await pool.close();
  }
});
