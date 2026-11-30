import type { TaskPriority } from "./options.ts";
import type { JobRequest } from "../runtime/protocol.ts";

interface Bucket {
  head?: Job;
  tail?: Job;
}

export interface Job {
  request: JobRequest;
  resolve: (value: unknown) => void;
  reject: (reason: unknown) => void;
  releaseKey?: () => void;
  bucket?: Bucket;
  previous?: Job;
  next?: Job;
  abortListener?: Disposable;
}

/** Three FIFO lists allow both priority selection and arbitrary cancellation in O(1). */
export class JobQueue {
  size = 0;
  private contested = 0;
  private readonly buckets: Record<TaskPriority, Bucket> = { high: {}, normal: {}, low: {} };

  push(job: Job): void {
    const bucket = this.buckets[job.request.priority ?? "normal"];

    job.bucket = bucket;
    job.previous = bucket.tail;

    if (bucket.tail) bucket.tail.next = job;
    else bucket.head = job;

    bucket.tail = job;
    this.size++;
  }

  /** Clearing the bucket also disarms late cancellation after dispatch. */
  remove(job: Job): boolean {
    const bucket = job.bucket;

    if (!bucket) return false;

    if (job.previous) job.previous.next = job.next;
    else bucket.head = job.next;

    if (job.next) job.next.previous = job.previous;
    else bucket.tail = job.previous;

    job.bucket = undefined;
    job.next = job.previous = undefined;

    if (job.abortListener) {
      job.abortListener[Symbol.dispose]();
      job.abortListener = undefined;
    }

    this.size--;

    return true;
  }

  take(): Job {
    const high = this.buckets.high.head;
    const normal = this.buckets.normal.head;
    const low = this.buckets.low.head;
    let job = (high ?? normal ?? low)!;

    // FIFO within a bucket already identifies its oldest job. Only compare
    // admission IDs when the fairness rule actually selects across buckets.
    const contested = high ? normal || low : normal && low;

    if (contested && ++this.contested === 8) {
      this.contested = 0;

      if (normal && normal.request.id < job.request.id) job = normal;

      if (low && low.request.id < job.request.id) job = low;
    }

    this.remove(job);

    return job;
  }
}
