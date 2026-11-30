export { multi_threaded } from "./decorator.ts";
export { mapWorkers } from "./scheduler/map.ts";
export type { TaskOptions, TaskPriority } from "./scheduler/options.ts";
export { WorkerPool, type WorkerPoolOptions, type WorkerPoolStats } from "./scheduler/pool.ts";
export {
  closeWorkers,
  configureWorkers,
  getWorkerStats,
  schedule,
  spawnBlocking,
  spawnBlocking as spawn_blocking,
} from "./tasks.ts";
