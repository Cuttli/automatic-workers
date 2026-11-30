import { mapWorkers, multi_threaded } from "automatic-workers";

@multi_threaded
class App {
  static async main(): Promise<void> {
    const counts = await mapWorkers(App.countPrimes, [100_000, 200_000, 300_000]);

    console.log(counts);
  }

  static async countPrimes(limit: number): Promise<number> {
    let count = 0;

    for (let n = 2; n <= limit; n++) {
      let divisor = 2;

      while (divisor * divisor <= n && n % divisor !== 0) divisor++;

      if (divisor * divisor > n) count++;
    }

    return count;
  }
}

// A worker also imports this module. Only the entry point launches the app.
if (import.meta.main) await App.main();
