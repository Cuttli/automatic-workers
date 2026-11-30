import { multi_threaded, Mutex, type MutexHandle } from "automatic-workers";
import { threadId } from "node:worker_threads";

@multi_threaded(import.meta.url)
export class MutexJobs {
  static async increment(handle: MutexHandle<number>, times: number) {
    const counter = Mutex.from(handle);
    for (let i = 0; i < times; i++) await counter.WithLock((guard) => ++guard.value);
    return threadId;
  }

  static async exitHolding(handle: MutexHandle<number>) {
    return Mutex.from(handle).WithLock(() => process.exit(7));
  }
}
