# automatic-workers

**0.1.2** · TypeScript 7.0.2 · Bun 1.4.6-canary.1 · Tested on Linux x86_64

Run TypeScript jobs on Bun worker threads. Put `@multi_threaded` on your class once. Each call to a public static async method becomes a job, and the pool picks a worker for it.

## Install

```sh
bun install automatic-workers
```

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

Both pools retire workers after 30 seconds idle. The next job starts a worker on demand.
Set `idleTimeoutMs` in `configureWorkers` to tune the delay, or use `0` to keep workers warm.
Worker-local caches and static fields are recreated when a worker restarts.

Pass a string key to `schedule` when calls must finish in submission order, for example
`schedule(App.updateBalance, [change], { key: accountId })`. Calls with the same key
take turns across regular and blocking workers in the same pool, even with different
priorities. Other keys can run concurrently. Submit keyed jobs from the coordinator.
Each waiting job counts toward its lane’s queue limit and can be cancelled before it starts.

- Use `spawn_blocking(App.compress, bytes)` to run a synchronous static method in the separate blocking pool. See the [compression example](examples/blocking.ts).
- Use `schedule(App.hashFile, [path], { priority: "high" })` to give a job priority. The choices are `high`, `normal` and `low`. Pass an `AbortSignal` as `signal` to cancel queued work. Jobs already running finish normally.
- Call `configureWorkers({ size: 4, blockingSize: 2 })` before submitting jobs to set thread limits. `getWorkerStats()` shows how many jobs are running or waiting in each pool.
- Use `await closeWorkers()` to finish accepted jobs and shut down the workers.

## Shared values

Create a mutex once and pass its handle to each worker that needs the same value.

```ts
import { Mutex, multi_threaded, type MutexHandle } from "automatic-workers";

@multi_threaded
class Counter {
  static async increment(handle: MutexHandle<number>) {
    const counter = Mutex.from(handle);
    return counter.WithLock((guard) => ++guard.value);
  }
}

if (import.meta.main) {
  const counter = Mutex.new(0);
  await Promise.all([Counter.increment(counter.handle), Counter.increment(counter.handle)]);
  console.log(await counter.WithLock((guard) => guard.value)); // 2
}
```

`WithLock` waits asynchronously, then gives its synchronous callback a local snapshot.
Returning commits it and unlocks. Throwing before a commit discards the edits. Call
`counter.release()` inside the callback to commit early. Later edits to that snapshot stay local.

Values must support Bun’s `node:v8` serialization. Each mutex reserves an 8-byte header
plus space for the serialized value (at least 64 bytes by default). For growing values,
choose a capacity at creation, e.g. `Mutex.new({ items: [] as string[] }, { capacityBytes: 4096 })`.
Keep large data and asynchronous work outside the critical section.

Acquisition times out after 5 seconds by default. Override with `WithLock(fn, { timeoutMs })`.
If a worker dies holding a mutex, waiters time out. Create a fresh mutex from a known-good
value and distribute its new handle to recover.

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
