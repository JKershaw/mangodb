import { MangoDb } from './db.ts';
import { mkdir } from 'node:fs/promises';
import { resolveWarnOnCollectionSize, type MangoClientOptions } from './size-warning.ts';

/**
 * MangoClient is the entry point for using MangoDB.
 * It mirrors the MongoClient API from the official MongoDB driver,
 * providing a MongoDB-compatible client interface backed by file storage.
 *
 * @example
 * ```typescript
 * const client = new MangoClient('./data');
 * await client.connect();
 * const db = client.db('myDatabase');
 * await client.close();
 * ```
 */
export class MangoClient {
  private readonly dataDir: string;
  private connected = false;
  private databases = new Map<string, MangoDb>();
  private readonly warnOnCollectionSize: boolean;

  /**
   * Create a new MangoClient.
   * @param dataDir - Directory where data will be stored
   * @param options - `warnOnCollectionSize` (default true): emit one process
   *   warning per collection when it reaches 10,000 documents; `false` silences it
   * @throws MongoInvalidArgumentError for an unknown option or a non-boolean value
   *
   * @example
   * ```typescript
   * const client = new MangoClient('./data');
   * const quiet = new MangoClient('./data', { warnOnCollectionSize: false });
   * ```
   */
  constructor(dataDir: string, options?: MangoClientOptions) {
    this.warnOnCollectionSize = resolveWarnOnCollectionSize(options);
    this.dataDir = dataDir;
  }

  /**
   * Connect to the MangoDB instance.
   * Creates the data directory if it doesn't exist.
   *
   * @returns The client instance for method chaining
   *
   * @example
   * ```typescript
   * const client = new MangoClient('./data');
   * await client.connect();
   * ```
   */
  async connect(): Promise<this> {
    await mkdir(this.dataDir, { recursive: true });
    this.connected = true;
    return this;
  }

  /**
   * Close the MangoDB client connection.
   * Clears all cached database instances.
   *
   * @example
   * ```typescript
   * await client.close();
   * ```
   */
  async close(): Promise<void> {
    this.connected = false;
    this.databases.clear();
  }

  /**
   * Get a database instance.
   * Database instances are cached and reused for the same name.
   *
   * @param name - Database name
   * @returns A MangoDb instance
   *
   * @example
   * ```typescript
   * const db = client.db('myDatabase');
   * const collection = db.collection('users');
   * ```
   */
  db(name: string): MangoDb {
    if (!this.databases.has(name)) {
      this.databases.set(
        name,
        new MangoDb(this.dataDir, name, {
          warnOnCollectionSize: this.warnOnCollectionSize,
        })
      );
    }
    return this.databases.get(name)!;
  }
}
