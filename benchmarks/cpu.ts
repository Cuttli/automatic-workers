import { availableParallelism } from "node:os";
import { threadId } from "node:worker_threads";
import { closeWorkers, configureWorkers, mapWorkers, multi_threaded } from "automatic-workers";

type Input = { seed: number; rounds: number };

// Every iteration depends on the previous result. Both paths call this same CPU kernel.
function checksum({ seed, rounds }: Input): number {
  let value = seed;

  for (let i = 0; i < rounds; i++) {
    value = Math.imul(value ^ (value >>> 16), 0x45d9f3b);
  }

  return value >>> 0;
}

function median(samples: number[]): number {
  return samples.toSorted((a, b) => a - b)[Math.floor(samples.length / 2)];
}

@multi_threaded
class Benchmark {
  static async compute(input: Input) {
    return { checksum: checksum(input), threadId };
  }

  static async main() {
    const workers = Math.min(4, availableParallelism());

    configureWorkers({ size: workers });

    // Cluster the expensive inputs to exercise load balancing under uneven work.
    const inputs = Array.from({ length: 96 }, (_, i) => ({
      seed: i + 1,
      rounds: i < 12 ? 8_000_000 : 100_000,
    }));
    const expected = inputs.map(checksum);
    const threads = new Set<number>();
    const sequential: number[] = [];
    const parallel: number[] = [];

    function runSequential() {
      const start = performance.now();
      const result = inputs.map(checksum);

      sequential.push(performance.now() - start);

      if (result.some((value, i) => value !== expected[i]))
        throw new Error("Sequential result mismatch");
    }

    async function runParallel() {
      const start = performance.now();
      const result = await mapWorkers(Benchmark.compute, inputs);

      parallel.push(performance.now() - start);

      if (
        result.length !== expected.length ||
        result.some((row, i) => row.checksum !== expected[i])
      ) {
        throw new Error("Parallel result mismatch");
      }

      for (const row of result) threads.add(row.threadId);
    }

    try {
      await runParallel(); // Warm up worker startup and JIT separately from steady-state samples.

      const coldMs = parallel.pop()!;

      for (let i = 0; i < 5; i++) {
        if (i % 2 === 0) runSequential();

        await runParallel();

        if (i % 2 === 1) runSequential();
      }

      console.log(
        JSON.stringify(
          {
            bun: Bun.version,
            revision: Bun.revision,
            inputs: inputs.length,
            samples: parallel.length,
            threadIds: [...threads].sort((a, b) => a - b),
            coldPoolMs: Math.round(coldMs),
            sequentialMedianMs: Math.round(median(sequential)),
            parallelMedianMs: Math.round(median(parallel)),
            speedup: Number((median(sequential) / median(parallel)).toFixed(2)),
          },
          null,
          2,
        ),
      );
    } finally {
      await closeWorkers();
    }
  }
}

if (import.meta.main) await Benchmark.main();
