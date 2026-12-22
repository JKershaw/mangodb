import { MangoCollection } from './collection.ts';
import { AggregationCursor, type AggregationDbContext } from './aggregation/index.ts';
import { rm, readdir, readFile, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { databaseDir, nameFor, fileFor } from './storage-paths.ts';
import { withLocks, fileLockKey, activeFileLockKeysUnder } from './lock-registry.ts';
import { discardKeyState } from './key-state.ts';
import { resolveWarnOnCollectionSize, type MangoClientOptions } from './size-warning.ts';
import { matchesFilter, prepareFilter } from './query-matcher.ts';
import { countStoredDocuments, forgetClean } from './collection-file.ts';
import type {
  Document,
  Filter,
  ListCollectionsOptions,
  CollectionInfo,
  DbStats,
  PipelineStage,
  AggregateOptions,
} from './types.ts';

/**
 * MangoDb represents a database in MangoDB.
 * It mirrors the Db API from the official MongoDB driver,
 * providing methods to work with collections and manage the database.
 *
 * @example
 * ```typescript
 * const client = new MangoClient('./data');
 * await client.connect();
 * const db = client.db('myDatabase');
 * const collection = db.collection('users');
 * ```
 */
export class MangoDb {
  private readonly dataDir: string;
  /** `<dataDir>/<name>`, from `databaseDir`: the one way a name becomes this path. */
  private readonly dir: string;
  private readonly name: string;
  private collections = new Map<string, MangoCollection<Document>>();
  private readonly warnOnCollectionSize: boolean;

  /**
   * Create a new MangoDb instance.
   * Note: Typically you don't create this directly; use MangoClient.db() instead.
   *
   * @param dataDir - Base directory for storing database files
   * @param name - Database name
   * @param options - As on `MangoClient`: `warnOnCollectionSize` (default true)
   *
   * @example
   * ```typescript
   * // Usually obtained via client.db()
   * const db = client.db('myDatabase');
   * ```
   */
  constructor(dataDir: string, name: string, options?: MangoClientOptions) {
    this.warnOnCollectionSize = resolveWarnOnCollectionSize(options);
    // Validates the name (the server's rules) and asserts the folder is
    // directly inside dataDir, so no later use of `this.dir` can leave it.
    this.dir = databaseDir(dataDir, name);
    this.dataDir = dataDir;
    this.name = name;
  }

  /**
   * The name of this database (same as the driver's `Db.databaseName`).
   */
  get databaseName(): string {
    return this.name;
  }

  /**
   * Directory holding this database's files (`<dataDir>/<dbName>`).
   * @internal Used by GridFSBucket to keep file bytes beside the collections.
   */
  _storagePath(): string {
    return this.dir;
  }

  /**
   * Get a collection instance.
   * Collection instances are cached and reused for the same name.
   * The generic type parameter T allows for typed document operations.
   *
   * @param name - Collection name
   * @returns A MangoCollection instance typed to T
   *
   * @example
   * ```typescript
   * // Untyped collection
   * const users = db.collection('users');
   *
   * // Typed collection
   * interface User {
   *   _id?: ObjectId;
   *   name: string;
   *   email: string;
   * }
   * const typedUsers = db.collection<User>('users');
   * ```
   */
  collection<T extends Document = Document>(name: string): MangoCollection<T> {
    if (!this.collections.has(name)) {
      this.collections.set(
        name,
        new MangoCollection<Document>(this.dataDir, this.name, name, {
          warnOnCollectionSize: this.warnOnCollectionSize,
        })
      );
    }
    return this.collections.get(name)! as MangoCollection<T>;
  }

  /**
   * Drop the database.
   * Permanently deletes the database directory and all its collections.
   * Clears all cached collection instances.
   *
   * @example
   * ```typescript
   * await db.dropDatabase();
   * ```
   */
  async dropDatabase(): Promise<void> {
    // Queue behind every write in flight to a collection of this database:
    // the data files on disk, and any file a write is already waiting on
    // (sorted, so two callers cannot deadlock). A collection first created
    // during the drop is a write ordered after it and recreates the folder,
    // as on the server. GridFS byte folders are removed by the same `rm` but
    // are not locked here.
    const keys = new Set(activeFileLockKeysUnder(this.dir));
    try {
      for (const name of await this.collectionNames()) {
        keys.add(fileLockKey(fileFor(this.dir, name, 'data')));
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    }
    await withLocks([...keys], async () => {
      await rm(this.dir, { recursive: true, force: true });
      for (const key of keys) {
        discardKeyState(key);
        forgetClean(key);
      }
    });
    this.collections.clear();
  }

  /**
   * List collections in this database.
   *
   * Returns a cursor that can iterate over collection information documents.
   * Optionally filter collections by name or other properties.
   *
   * @param filter - Filter to match collections (e.g., { name: 'users' })
   * @param options - Options including nameOnly
   * @returns A ListCollectionsCursor for iterating through collections
   *
   * @example
   * ```typescript
   * // List all collections
   * const collections = await db.listCollections().toArray();
   *
   * // Filter by name
   * const filtered = await db.listCollections({ name: 'users' }).toArray();
   *
   * // nameOnly option
   * const names = await db.listCollections({}, { nameOnly: true }).toArray();
   * ```
   */
  listCollections(
    filter: Filter<CollectionInfo> = {},
    options: ListCollectionsOptions = {}
  ): ListCollectionsCursor {
    return new ListCollectionsCursor(
      async () => {
        try {
          const collectionNames = await this.collectionNames();

          return collectionNames.map((name) => ({
            name,
            type: 'collection' as const,
            options: {},
            info: { readOnly: false },
          }));
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
            return [];
          }
          throw error;
        }
      },
      filter,
      options
    );
  }

  /**
   * Names of the collections that have a data file, as `nameFor` reads them:
   * only regular files a collection could have written, not a GridFS bucket
   * folder called `x.json`, `.DS_Store`, or a temp file. Throws ENOENT when
   * the database folder does not exist.
   */
  private async collectionNames(): Promise<string[]> {
    const names: string[] = [];
    for (const entry of await readdir(this.dir, { withFileTypes: true })) {
      const parsed = entry.isFile() ? nameFor(entry.name) : null;
      if (parsed?.kind === 'data') names.push(parsed.name);
    }
    return names;
  }

  /**
   * Get statistics about this database.
   *
   * Returns information about collections, documents, sizes, and indexes.
   *
   * @returns Database statistics object
   *
   * @example
   * ```typescript
   * const stats = await db.stats();
   * console.log(`Collections: ${stats.collections}`);
   * console.log(`Documents: ${stats.objects}`);
   * console.log(`Size: ${stats.dataSize} bytes`);
   * ```
   */
  async stats(): Promise<DbStats> {
    let collections = 0;
    let objects = 0;
    let dataSize = 0;
    let indexes = 0;
    let indexSize = 0;

    try {
      const entries = await readdir(this.dir, { withFileTypes: true });

      for (const entry of entries) {
        const parsed = entry.isFile() ? nameFor(entry.name) : null;
        if (parsed === null) continue;
        const filePath = join(this.dir, entry.name);
        const fileStat = await stat(filePath);

        if (parsed.kind === 'indexes') {
          // Read index count from file
          try {
            const content = JSON.parse(await readFile(filePath, 'utf-8'));
            indexes += content.indexes?.length || 0;
          } catch {
            // If file can't be parsed, assume 0 indexes
          }
          indexSize += fileStat.size;
        } else {
          collections++;
          dataSize += fileStat.size;
          // Read document count (either file format). Counted by streaming rather than
          // readFile+JSON.parse: the whole-file read throws RangeError past
          // V8's max string length (~512MB), and the catch below would have
          // swallowed that and silently reported 0 documents for exactly the
          // largest collections. See src/collection-file.ts.
          try {
            objects += await countStoredDocuments(filePath);
          } catch {
            // If file can't be parsed, assume 0 documents
          }
        }
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        throw error;
      }
      // Database doesn't exist, all values stay at 0
    }

    return {
      db: this.name,
      collections,
      views: 0,
      objects,
      dataSize,
      storageSize: dataSize,
      indexes,
      indexSize,
      ok: 1,
    };
  }

  /**
   * Run an aggregation pipeline on the database.
   *
   * This is used for aggregation stages that don't require a collection,
   * such as $documents which injects literal documents into the pipeline.
   *
   * @param pipeline - Array of aggregation pipeline stages
   * @param _options - Aggregation options (currently unused)
   * @returns An AggregationCursor to iterate results
   *
   * @example
   * ```typescript
   * // Use $documents to inject literal documents
   * const results = await db.aggregate([
   *   { $documents: [{ a: 1 }, { a: 2 }] },
   *   { $match: { a: { $gt: 1 } } }
   * ]).toArray();
   * ```
   */
  aggregate<T extends Document = Document>(
    pipeline: PipelineStage[],
    _options?: AggregateOptions
  ): AggregationCursor<T> {
    // Create database context for $lookup and other stages that need collection access
    const dbContext: AggregationDbContext = {
      // Database-level aggregate runs as {aggregate: 1}; the server names it
      // `<db>.$cmd.aggregate` in error prefixes (MAN-13).
      namespace: `${this.name}.$cmd.aggregate`,
      getCollection: (name: string, db?: string) => {
        return new MangoCollection(this.dataDir, db ?? this.name, name, {
          warnOnCollectionSize: this.warnOnCollectionSize,
        });
      },
    };

    // For database-level aggregate, start with empty documents
    // Stages like $documents will inject their own documents
    return new AggregationCursor<T>(async () => [], pipeline, dbContext);
  }
}

/**
 * Cursor for iterating through collection info from listCollections.
 */
class ListCollectionsCursor {
  private results: CollectionInfo[] | null = null;
  private loader: () => Promise<CollectionInfo[]>;
  private filter: Filter<CollectionInfo>;
  private options: ListCollectionsOptions;

  constructor(
    loader: () => Promise<CollectionInfo[]>,
    filter: Filter<CollectionInfo> = {},
    options: ListCollectionsOptions = {}
  ) {
    this.loader = loader;
    this.filter = filter;
    this.options = options;
  }

  /**
   * Execute the query and return all matching collections as an array.
   * @returns Array of collection information documents
   */
  async toArray(): Promise<CollectionInfo[]> {
    if (this.results === null) {
      // The command's own parse: a malformed filter is refused whatever collections exist (MAN-87).
      prepareFilter(this.filter, 'listCollections');
      this.results = await this.loader();

      // Apply filter if provided
      if (Object.keys(this.filter).length > 0) {
        this.results = this.results.filter((doc) =>
          matchesFilter(doc as unknown as Document, this.filter as Filter<Document>)
        );
      }
    }

    if (this.options.nameOnly) {
      return this.results.map((c) => ({
        name: c.name,
        type: c.type,
      }));
    }
    return this.results;
  }

  /**
   * Alias for toArray() - makes cursor compatible with for-await.
   */
  async *[Symbol.asyncIterator](): AsyncIterator<CollectionInfo> {
    const results = await this.toArray();
    for (const doc of results) {
      yield doc;
    }
  }
}
