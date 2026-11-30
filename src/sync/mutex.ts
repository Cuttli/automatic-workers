import { deserialize, serialize } from "node:v8";
import * as errors from "../errors/mutex-errors.ts";

declare const valueType: unique symbol;

/** Cloneable reference to the same lock and protected bytes in every worker. */
export interface MutexHandle<T> {
  readonly buffer: SharedArrayBuffer;
  readonly [valueType]?: T;
}

/** Assign a new value or mutate this local snapshot while holding the lock. */
export interface MutexGuard<T> {
  value: T;
}

const headerBytes = 2 * Int32Array.BYTES_PER_ELEMENT;

/** A cross-worker mutex protecting one serialized value in fixed-size shared storage. */
export class Mutex<T> {
  readonly handle: MutexHandle<T>;
  readonly #header: Int32Array;
  readonly #bytes: Uint8Array;
  #guard?: MutexGuard<T>;

  private constructor(handle: MutexHandle<T>) {
    this.handle = handle;
    this.#header = new Int32Array(handle.buffer, 0, 2);
    this.#bytes = new Uint8Array(handle.buffer, headerBytes);
  }

  /* oxlint-disable typescript/no-misused-new -- Mutex.new is the public static factory. */
  static new(): Mutex<undefined>;
  /** Create shared storage once. Reserve extra bytes if the serialized value will grow. */
  static new<T>(value: T, options?: { capacityBytes?: number }): Mutex<T>;
  /* oxlint-enable typescript/no-misused-new */
  static new<T>(value?: T, options: { capacityBytes?: number } = {}): Mutex<T | undefined> {
    const initial = serialize(value);
    const capacity = options.capacityBytes ?? Math.max(64, initial.length);

    if (!Number.isSafeInteger(capacity) || capacity < 1 || capacity > 0x7fffffff) {
      throw errors.invalidCapacity();
    }

    if (initial.length > capacity) throw errors.valueTooLarge(initial.length, capacity);

    const mutex = new Mutex<T | undefined>({
      buffer: new SharedArrayBuffer(headerBytes + capacity),
    });
    mutex.#bytes.set(initial);
    Atomics.store(mutex.#header, 1, initial.length);

    return mutex;
  }

  /** Reopen a handle received as a worker argument. The protected storage is shared. */
  static from<T>(handle: MutexHandle<T>): Mutex<T> {
    if (!(handle?.buffer instanceof SharedArrayBuffer) || handle.buffer.byteLength <= headerBytes) {
      throw errors.invalidHandle();
    }

    return new Mutex(handle);
  }

  /**
   * Wait asynchronously, then run a synchronous callback. A normal return commits the
   * guard. A throw discards its uncommitted changes. An acquisition timeout never steals
   * ownership from a slow or terminated worker. Use timeoutMs: 0 for a single attempt.
   */
  async WithLock<R>(
    fn: (guard: MutexGuard<T>) => R extends PromiseLike<unknown> ? never : R,
    { timeoutMs = 5000 }: { timeoutMs?: number } = {},
  ): Promise<R> {
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) throw errors.invalidTimeout();

    const deadline = performance.now() + timeoutMs;
    while (Atomics.compareExchange(this.#header, 0, 0, 1) !== 0) {
      const remaining = deadline - performance.now();
      if (remaining <= 0) throw errors.lockTimedOut();

      const wait = Atomics.waitAsync(this.#header, 0, 1, remaining);
      if (wait.async && (await wait.value) === "timed-out") throw errors.lockTimedOut();
    }

    let guard: MutexGuard<T>;
    try {
      // Deserialize from a private copy so retained references can never mutate shared bytes.
      const bytes = this.#bytes.slice(0, Atomics.load(this.#header, 1));
      guard = { value: deserialize(Buffer.from(bytes.buffer)) as T };
    } catch (error) {
      this.#unlock();
      throw error;
    }

    this.#guard = guard;
    try {
      const result = fn(guard);
      if (result != null && typeof (result as { then?: unknown }).then === "function") {
        void Promise.resolve(result).catch(() => {});
        throw errors.asyncCallback();
      }

      if (this.#guard === guard) this.release();
      return result;
    } catch (error) {
      // release() clears the guard before committing, including on serialization errors.
      if (this.#guard === guard) {
        this.#guard = undefined;
        this.#unlock();
      }
      throw error;
    }
  }

  /** Commit and unlock early. Later edits to the guard are local to the callback. */
  release(): void {
    const guard = this.#guard;
    if (!guard) throw errors.ownerRequired();

    this.#guard = undefined;
    try {
      const bytes = serialize(guard.value);
      if (bytes.length > this.#bytes.length)
        throw errors.valueTooLarge(bytes.length, this.#bytes.length);

      this.#bytes.set(bytes);
      Atomics.store(this.#header, 1, bytes.length);
    } finally {
      this.#unlock();
    }
  }

  #unlock(): void {
    Atomics.store(this.#header, 0, 0);
    Atomics.notify(this.#header, 0, 1);
  }
}
