import { configureWorkers, closeWorkers, mapWorkers, multi_threaded } from "automatic-workers";
import { JobQueue, type Job } from "../src/scheduler/queue.ts";

const priorities = ["high", "normal", "low"] as const;
const count = 1024;
const bursts = 512;

function median(times: number[]) {
  return times.toSorted((a, b) => a - b)[Math.floor(times.length / 2)];
}

function timeQueue(mixed: boolean): number {
  // Reuse descriptors to isolate queue bookkeeping from allocation and worker IPC.
  const noop = () => {};
  const jobs: Job[] = Array.from({ length: count }, (_, id) => ({
    request: {
      id,
      module: "",
      className: "",
      method: "",
      args: [],
      priority: mixed ? priorities[id % priorities.length] : "normal",
    },
    resolve: noop,
    reject: noop,
  }));
  const queue = new JobQueue();
  const start = performance.now();

  for (let burst = 0; burst < bursts; burst++) {
    for (const job of jobs) queue.push(job);

    for (let i = 0; i < count; i++) queue.take();
  }

  return performance.now() - start;
}

@multi_threaded
class SchedulerBenchmark {
  static async identity(value: number) {
    return value;
  }

  static async nestedSum(count: number, finished: Int32Array, workers: number) {
    let sum = 0;

    for (let i = 0; i < count; i++) sum += await this.identity(i);

    // Keep the regular pool occupied for this measurement. Otherwise the last
    // parent could offload its remaining calls onto already-finished siblings.
    if (Atomics.add(finished, 0, 1) + 1 === workers) Atomics.notify(finished, 0);

    for (let n = Atomics.load(finished, 0); n < workers; n = Atomics.load(finished, 0)) {
      if (Atomics.wait(finished, 0, n, 5000) === "timed-out")
        throw new Error("Nested benchmark timed out");
    }

    return sum;
  }

  static async main() {
    configureWorkers({ size: 4, maxQueue: 4096 });

    const values = Array.from({ length: 20_000 }, (_, i) => i);
    const queue: number[] = [];
    const mixed: number[] = [];
    const individual: number[] = [];
    const mapped: number[] = [];
    const nested: number[] = [];

    try {
      for (let round = 0; round < 11; round++) {
        const normalMs = timeQueue(false);
        const mixedMs = timeQueue(true);
        const start = performance.now();
        const calls = await Promise.all(Array.from({ length: 4096 }, (_, i) => this.identity(i)));
        const middle = performance.now();
        const batch = await mapWorkers(this.identity, values);
        const end = performance.now();

        if (
          batch.length !== values.length ||
          calls.length !== 4096 ||
          batch.some((v, i) => v !== i) ||
          calls.some((v, i) => v !== i)
        ) {
          throw new Error("Scheduler returned an incorrect result");
        }

        const finished = new Int32Array(new SharedArrayBuffer(4));
        const nestedStart = performance.now();
        const sums = await Promise.all(
          Array.from({ length: 4 }, () => this.nestedSum(128, finished, 4)),
        );
        const nestedMs = performance.now() - nestedStart;

        if (sums.some((sum) => sum !== (127 * 128) / 2)) throw new Error("Incorrect nested sum");

        if (round >= 2) {
          nested.push(nestedMs);
          queue.push(normalMs);
          mixed.push(mixedMs);
          individual.push(middle - start);
          mapped.push(end - middle);
        }
      }

      console.log(
        JSON.stringify({
          bun: Bun.revision,
          samples: queue.length,
          queueJobs: count * bursts,
          normalQueueMs: median(queue),
          mixedQueueMs: median(mixed),
          individual4096Ms: median(individual),
          map20000Ms: median(mapped),
          nested512Ms: median(nested),
        }),
      );
    } finally {
      await closeWorkers();
    }
  }
}

if (import.meta.main) await SchedulerBenchmark.main();
