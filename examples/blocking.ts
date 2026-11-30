import { gzipSync, gunzipSync } from "node:zlib";
import { threadId } from "node:worker_threads";
import { multi_threaded, spawnBlocking } from "automatic-workers";

@multi_threaded
class App {
  static compress(bytes: Uint8Array) {
    return { data: gzipSync(bytes), threadId };
  }

  static async main() {
    const input = new TextEncoder().encode("Bun worker example\n".repeat(10_000));
    const { data, threadId: compressor } = await spawnBlocking(App.compress, input);

    if (!gunzipSync(data).equals(input)) throw new Error("Compression round trip failed");

    console.log(`Compressed ${input.length} bytes to ${data.length} bytes on thread ${compressor}`);
  }
}

if (import.meta.main) await App.main();
