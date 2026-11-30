import { AsyncLocalStorage } from "node:async_hooks";
import type { TaskPriority } from "../scheduler/options.ts";
import type { JobRequest } from "./protocol.ts";

export interface JobScope {
  request: JobRequest;
  children: Set<Promise<unknown>>;
  active: boolean;
}

// Async callbacks may outlive a job. Keep their originating ID even after Bun
// assigns this worker another job, so an old callback cannot borrow its slot.
interface JobContext {
  scope: JobScope;
  priority?: TaskPriority;
}

export const contexts = new AsyncLocalStorage<JobContext>();
