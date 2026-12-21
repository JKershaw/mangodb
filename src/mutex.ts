/**
 * Simple in-process mutex for serializing async operations.
 *
 * Not used directly for storage: collections and GridFS take their locks
 * through `src/lock-registry.ts`, which owns one `Mutex` per file.
 */
export class Mutex {
  private queue = Promise.resolve();

  async runExclusive<T>(fn: () => Promise<T>): Promise<T> {
    let resolve: () => void;
    const tail = this.queue;
    this.queue = new Promise((r) => (resolve = r));

    await tail;
    try {
      return await fn();
    } finally {
      resolve!();
    }
  }
}
