# automatic-workers

Run TypeScript jobs on Bun worker threads. Put `@multi_threaded` on your class once. Each call to a public static async method becomes a job, and the pool picks a worker for it.

## Install

Tested with Bun `1.4.6-canary.1`. To install from this checkout, run `bun pm pack`, then install the archive in your app.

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
