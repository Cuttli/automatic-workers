import { isMainThread, threadId } from "node:worker_threads";
import { closeWorkers, configureWorkers, mapWorkers, multi_threaded } from "automatic-workers";
import { meetOtherWorker } from "./barrier.ts";

const offset = 7;

@multi_threaded
export class Application {
  static get unused(): never {
    throw new Error("Class decoration must not evaluate getters");
  }

  static calculate(value: number, shared?: SharedArrayBuffer) {
    if (shared) meetOtherWorker(shared);

    return { value: value + offset, threadId, isMainThread };
  }

  static async add(input: { value: number; shared?: SharedArrayBuffer }) {
    return this.calculate(input.value, input.shared);
  }

  static async double(input: { value: number; shared: SharedArrayBuffer }) {
    return this.calculate(input.value * 2, input.shared);
  }

  static async fanOut() {
    const shared = new SharedArrayBuffer(Int32Array.BYTES_PER_ELEMENT);
    const concurrent = await Promise.all([
      this.add({ value: 3, shared }),
      this.double({ value: 3, shared }),
    ]);

    return { parent: threadId, concurrent };
  }

  static async main() {
    const { parent, concurrent } = await this.fanOut();
    const mapped = await mapWorkers(this.add, [{ value: 5 }, { value: 1 }]);

    return { isMainThread, threadId, parent, concurrent, mapped };
  }
}

if (import.meta.main) {
  configureWorkers({ size: 3 });

  try {
    console.log(JSON.stringify(await Application.main()));
  } finally {
    await closeWorkers();
  }
}
