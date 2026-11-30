import assert from "node:assert/strict";
import { threadId } from "node:worker_threads";
import { closeWorkers, configureWorkers, multi_threaded } from "automatic-workers";

@multi_threaded
class App {
  static async leaf() {
    return threadId;
  }

  static async branch() {
    return { parent: threadId, child: await this.leaf() };
  }

  static async main() {
    configureWorkers({ size: 2 });

    try {
      const { parent, child } = await this.branch();

      assert.ok(parent > 0 && child > 0);
      assert.notEqual(parent, child);
      console.log("ok");
    } finally {
      await closeWorkers();
    }
  }
}

if (import.meta.main) await App.main();
