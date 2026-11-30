import { afterEach, expect, test } from "bun:test";
import { closeWorkers, configureWorkers, Mutex } from "automatic-workers";
import { MutexJobs } from "./fixtures/mutex-jobs.ts";

afterEach(closeWorkers);

test("four worker threads update one protected counter", async () => {
  configureWorkers({ size: 4 });
  const counter = Mutex.new(0);
  const threads = await Promise.all(
    Array.from({ length: 4 }, () => MutexJobs.increment(counter.handle, 100)),
  );

  expect(new Set(threads).size).toBe(4);
  expect(await counter.WithLock((guard) => guard.value)).toBe(400);
});

test("early release commits a snapshot and cannot unlock another owner", async () => {
  const state = Mutex.new({ count: 0 });
  const other = Mutex.from(structuredClone(state.handle));

  await state.WithLock((guard) => {
    guard.value.count++;
    expect(() => other.release()).toThrow("owning mutex");
    state.release();
    guard.value.count++;
    expect(() => state.release()).toThrow("owning mutex");
  });

  expect(await other.WithLock((guard) => guard.value.count)).toBe(1);
});

test("exceptions and oversized commits roll back and release", async () => {
  const state = Mutex.new("before");
  await expect(
    state.WithLock((guard) => {
      guard.value = "after";
      throw new Error("failed");
    }),
  ).rejects.toThrow("failed");
  await expect(
    state.WithLock((guard) => {
      guard.value = "x".repeat(1024);
    }),
  ).rejects.toThrow("capacityBytes");
  expect(await state.WithLock((guard) => guard.value)).toBe("before");
});

test("a dead owner times out without handing out a possibly incomplete value", async () => {
  const state = Mutex.new(1);
  await expect(MutexJobs.exitHolding(state.handle)).rejects.toThrow();
  await expect(state.WithLock(() => 1, { timeoutMs: 20 })).rejects.toThrow("Timed out");
  await expect(state.WithLock(() => 1, { timeoutMs: 0 })).rejects.toThrow("Timed out");
});

test("empty values and accidental async callbacks", async () => {
  const state = Mutex.new();
  expect(await state.WithLock((guard) => guard.value)).toBeUndefined();
  // @ts-expect-error Async callbacks are also rejected for untyped JS consumers.
  await expect(state.WithLock(async () => 1)).rejects.toThrow("synchronous callback");
  expect(await state.WithLock(() => true)).toBe(true);
});
