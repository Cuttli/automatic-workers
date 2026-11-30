# automatic-workers

**0.1.0** · TypeScript 5.9.3 · Bun 1.4.6-canary.1 · Tested on Linux x86_64

Run TypeScript jobs on Bun worker threads. Put `@multi_threaded` on your class once. Each call to a public static async method becomes a job, and the pool picks a worker for it.

## Install

To install from this checkout, run `bun pm pack`, then install the archive in your app.

```sh
bun install /path/to/automatic-workers-0.1.0.tgz
```

Once published to npm, use `bun install automatic-workers@0.1.0`.

## Usage

Save this as `main.ts` and run `bun main.ts main.ts package.json` to hash both files.

```ts
import { mapWorkers, multi_threaded } from "automatic-workers";

@multi_threaded
class App {
  static async hashFile(path: string) {
    const bytes = await Bun.file(path).arrayBuffer();
    return new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
  }

  static async main() {
    const paths = Bun.argv.slice(2);
    console.log(await mapWorkers(App.hashFile, paths));
  }
}

if (import.meta.main) await App.main();
```

`mapWorkers` splits the files across workers and returns the hashes in the same order. Workers import the module too, so keep startup inside `if (import.meta.main)`. If your class lives in a different file, use `@multi_threaded(import.meta.url)` there.

## Scheduling

- Use `spawn_blocking(App.compress, bytes)` to run a synchronous static method in the separate blocking pool. See the [compression example](examples/blocking.ts).
- Use `schedule(App.hashFile, [path], { priority: "high" })` to give a job priority. The choices are `high`, `normal` and `low`. Pass an `AbortSignal` as `signal` to cancel queued work. Jobs already running finish normally.
- Call `configureWorkers({ size: 4, blockingSize: 2 })` before submitting jobs to set thread limits. `getWorkerStats()` shows how many jobs are running or waiting in each pool.
- Use `await closeWorkers()` to finish accepted jobs and shut down the workers.

## Where a call runs

| Call from the app | Where it runs | Follow the code |
| --- | --- | --- |
| Direct call to `main()` or a synchronous static helper | On the caller | [Class decorator](src/decorators/multi_threaded.ts) |
| Direct call to a decorated async helper | Regular worker pool | [Class decorator](src/decorators/multi_threaded.ts) |
| `spawn_blocking(App.compress, bytes)` | Blocking worker pool | [Blocking tasks](src/tasks/spawn_blocking.ts) |
| `schedule(method, args, options)` | Regular pool for async methods, blocking pool for synchronous methods | [Scheduled tasks](src/tasks/schedule.ts) |
| `mapWorkers(method, inputs)` | Regular pool, in chunks | [Map tasks](src/tasks/mapWorkers.ts) |

The [pool](src/scheduler/pool.ts) chooses the lane. Each [lane](src/scheduler/worker-lane.ts) owns its queue and threads. Inside a worker, [nested calls](src/runtime/nested.ts) can run on the current thread when the regular pool is full. A blocking worker keeps its nested calls on its own thread.

## Benchmarks

Four workers ran 96 checksums in **31 ms** with a warm pool. The same work took **117 ms** on the main thread. Those are medians from five runs on an AMD Ryzen 7 5700X with CachyOS and Bun 1.4.6-canary.1. The first worker run took 42 ms including startup.

![Time to compute 96 checksums. Sequential 117 ms, four cold workers 42 ms, four warm workers 31 ms.](benchmarks/images/cpu.png)

The scheduler benchmark uses the same four-worker setup. Each time below is the median of nine runs after two warmups.

| Work | Time |
| --- | ---: |
| Enqueue and dequeue 524,288 jobs at normal priority | 7.72 ms |
| Enqueue and dequeue 524,288 jobs with mixed priorities | 8.16 ms |
| Submit 4,096 individual calls returning their input | 22.30 ms |
| Map the same method over 20,000 inputs | 1.25 ms |
| Run 512 nested calls with all workers busy | 0.42 ms |

The first two rows measure the queue on its own. Run both benchmarks from the checkout with Bun.

```sh
bun run bench
bun run bench:scheduler
```
