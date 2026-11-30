import { threadId } from "node:worker_threads";
import { closeWorkers, configureWorkers, multi_threaded } from "automatic-workers";

const offset = 7;

export class Arithmetic {
  @multi_threaded
  static async add(value: number) {
    return { value: value + offset, threadId };
  }
}

if (import.meta.main) {
  configureWorkers({ size: 1 });

  try {
    console.log(JSON.stringify(await Arithmetic.add(5)));
  } finally {
    if (!process.argv.includes("--idle-exit")) await closeWorkers();
  }
}
