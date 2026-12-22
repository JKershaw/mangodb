/**
 * Dual-target test harness for MangoDB.
 *
 * This module provides a unified interface for tests that can run against
 * either real MongoDB or MangoDB, controlled by the MONGODB_URI environment variable.
 *
 * - If MONGODB_URI is set: Tests run against real MongoDB
 * - If MONGODB_URI is not set: Tests run against MangoDB
 */

import { MongoClient, GridFSBucket as MongoGridFSBucket, type Db as MongoDb } from 'mongodb';
import { MangoClient, GridFSBucket as MangoGridFSBucket, type MangoDb } from '../src/index.ts';
import type { Readable, Writable } from 'node:stream';
import { randomUUID } from 'node:crypto';
import { rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';

export interface TestClient {
  connect(): Promise<void>;
  close(): Promise<void>;
  db(name: string): TestDb;
}

// Phase 15: Administrative Operations types
export interface ListCollectionsCursor {
  toArray(): Promise<CollectionInfo[]>;
}

export interface CollectionInfo {
  name: string;
  type: 'collection' | 'view';
  options?: Record<string, unknown>;
  info?: { readOnly: boolean };
}

export interface ListCollectionsOptions {
  nameOnly?: boolean;
}

export interface DbStats {
  db: string;
  collections: number;
  views: number;
  objects: number;
  dataSize: number;
  storageSize: number;
  indexes: number;
  indexSize: number;
  totalSize: number;
  ok: 1;
}

export interface CollectionStats {
  ns: string;
  count: number;
  size: number;
  storageSize: number;
  totalIndexSize: number;
  indexSizes: Record<string, number>;
  totalSize: number;
  nindexes: number;
  ok: 1;
}

export interface RenameOptions {
  dropTarget?: boolean;
}

export interface TestDb {
  collection<T extends Document = Document>(name: string): TestCollection<T>;
  dropDatabase(): Promise<void>;
  listCollections(filter?: Document, options?: ListCollectionsOptions): ListCollectionsCursor;
  stats(): Promise<DbStats>;
  aggregate<T extends Document = Document>(pipeline: Document[]): AggregationCursor<T>;
}

export interface UpdateResult {
  acknowledged: boolean;
  matchedCount: number;
  modifiedCount: number;
  upsertedCount: number;
  upsertedId: unknown | null;
}

export interface UpdateOptions {
  upsert?: boolean;
  arrayFilters?: Record<string, unknown>[];
  hint?: string | Record<string, unknown>;
}

export interface FindOptions {
  projection?: Document;
  sort?: Document;
  skip?: number;
  limit?: number;
}

export interface CountDocumentsOptions {
  skip?: number;
  limit?: number;
  hint?: string | Record<string, unknown>;
}

export interface CollationOptions {
  locale: string;
  strength?: 1 | 2 | 3 | 4 | 5;
  caseLevel?: boolean;
  caseFirst?: 'upper' | 'lower' | 'off';
  numericOrdering?: boolean;
  alternate?: 'non-ignorable' | 'shifted';
  maxVariable?: 'punct' | 'space';
  backwards?: boolean;
}

export interface IndexInfo {
  v: number;
  key: Record<string, 1 | -1 | 'text' | '2d' | '2dsphere' | 'hashed'>;
  name: string;
  unique?: boolean;
  sparse?: boolean;
  expireAfterSeconds?: number;
  partialFilterExpression?: Record<string, unknown>;
  // Phase 11: New index metadata
  hidden?: boolean;
  collation?: CollationOptions;
  weights?: Record<string, number>;
  default_language?: string;
  textIndexVersion?: number;
  wildcardProjection?: Record<string, 0 | 1>;
}

export interface CreateIndexOptions {
  unique?: boolean;
  name?: string;
  sparse?: boolean;
  expireAfterSeconds?: number;
  partialFilterExpression?: Record<string, unknown>;
  // Phase 11: New index options
  hidden?: boolean;
  collation?: CollationOptions;
  weights?: Record<string, number>;
  default_language?: string;
  wildcardProjection?: Record<string, 0 | 1>;
}

export interface IndexCursor {
  toArray(): Promise<IndexInfo[]>;
}

// Phase 8: FindOneAnd* types
// Note: Driver 6.0+ returns document directly, not wrapped in ModifyResult

export interface FindOneAndDeleteOptions {
  projection?: Document;
  sort?: Document;
}

export interface FindOneAndReplaceOptions {
  projection?: Document;
  sort?: Document;
  upsert?: boolean;
  returnDocument?: 'before' | 'after';
}

export interface FindOneAndUpdateOptions {
  projection?: Document;
  sort?: Document;
  upsert?: boolean;
  returnDocument?: 'before' | 'after';
  arrayFilters?: Record<string, unknown>[];
  hint?: string | Record<string, unknown>;
}

export interface BulkWriteOperation {
  insertOne?: { document: Document };
  updateOne?: {
    filter: Document;
    update: Document | Document[];
    upsert?: boolean;
    arrayFilters?: Record<string, unknown>[];
    hint?: string | Record<string, unknown>;
  };
  updateMany?: {
    filter: Document;
    update: Document | Document[];
    upsert?: boolean;
    arrayFilters?: Record<string, unknown>[];
    hint?: string | Record<string, unknown>;
  };
  deleteOne?: { filter: Document };
  deleteMany?: { filter: Document };
  replaceOne?: { filter: Document; replacement: Document; upsert?: boolean };
}

export interface BulkWriteResult {
  acknowledged?: boolean; // May not be present in driver 6.x
  insertedCount: number;
  matchedCount: number;
  modifiedCount: number;
  deletedCount: number;
  upsertedCount: number;
  insertedIds: Record<number, unknown>;
  upsertedIds: Record<number, unknown>;
}

export interface TestCollection<T extends Document = Document> {
  insertOne(doc: T): Promise<{ acknowledged: boolean; insertedId: unknown }>;
  insertMany(docs: T[]): Promise<{
    acknowledged: boolean;
    insertedCount: number;
    insertedIds: Record<number, unknown>;
  }>;
  findOne(filter?: Partial<T>, options?: FindOptions): Promise<T | null>;
  find(filter?: Partial<T>, options?: FindOptions): TestCursor<T>;
  deleteOne(
    filter: Partial<T>,
    options?: { hint?: string | Document }
  ): Promise<{ acknowledged: boolean; deletedCount: number }>;
  deleteMany(filter: Partial<T>): Promise<{ acknowledged: boolean; deletedCount: number }>;
  updateOne(
    filter: Partial<T>,
    update: Document | Document[],
    options?: UpdateOptions
  ): Promise<UpdateResult>;
  updateMany(
    filter: Partial<T>,
    update: Document | Document[],
    options?: UpdateOptions
  ): Promise<UpdateResult>;
  replaceOne(
    filter: Partial<T>,
    replacement: T,
    options?: { upsert?: boolean }
  ): Promise<UpdateResult>;
  countDocuments(filter?: Partial<T>, options?: CountDocumentsOptions): Promise<number>;
  createIndex(
    keySpec: Record<string, 1 | -1 | 'text' | '2d' | '2dsphere' | 'hashed'>,
    options?: CreateIndexOptions
  ): Promise<string>;
  createIndexes(
    indexSpecs: Array<
      { key: Record<string, 1 | -1 | 'text' | '2d' | '2dsphere' | 'hashed'> } & CreateIndexOptions
    >
  ): Promise<string[]>;
  dropIndex(
    indexNameOrSpec: string | Record<string, 1 | -1 | 'text' | '2d' | '2dsphere' | 'hashed'>
  ): Promise<void>;
  dropIndexes(indexNames?: '*' | string[]): Promise<void>;
  indexes(): Promise<IndexInfo[]>;
  listIndexes(): IndexCursor;
  // Phase 8: FindOneAnd* and bulkWrite
  // Driver 6.0+ returns document directly (not wrapped in { value, ok })
  findOneAndDelete(filter: Partial<T>, options?: FindOneAndDeleteOptions): Promise<T | null>;
  findOneAndReplace(
    filter: Partial<T>,
    replacement: T,
    options?: FindOneAndReplaceOptions
  ): Promise<T | null>;
  findOneAndUpdate(
    filter: Partial<T>,
    update: Document | Document[],
    options?: FindOneAndUpdateOptions
  ): Promise<T | null>;
  bulkWrite(
    operations: BulkWriteOperation[],
    options?: { ordered?: boolean }
  ): Promise<BulkWriteResult>;
  aggregate(pipeline: Document[]): AggregationCursor<T>;
  // Phase 15: Administrative Operations
  estimatedDocumentCount(): Promise<number>;
  distinct(
    field: string,
    filter?: Partial<T>,
    options?: { hint?: string | Document }
  ): Promise<unknown[]>;
  drop(): Promise<boolean>;
  stats(): Promise<CollectionStats>;
  rename(newName: string, options?: RenameOptions): Promise<TestCollection<T>>;
}

export interface TestCursor<T> extends AsyncIterable<T> {
  sort(spec: Document): TestCursor<T>;
  limit(n: number): TestCursor<T>;
  skip(n: number): TestCursor<T>;
  hint(indexHint: string | Document): TestCursor<T>;
  toArray(): Promise<T[]>;
  next(): Promise<T | null>;
  hasNext(): Promise<boolean>;
  forEach(iterator: (doc: T) => boolean | void): Promise<void>;
  close(): Promise<void>;
  readonly closed: boolean;
  stream(): Readable;
}

export interface AggregationCursor<T> {
  toArray(): Promise<T[]>;
}

export type Document = Record<string, unknown>;

const MONGODB_URI = process.env.MONGODB_URI;

export function isMongoDBMode(): boolean {
  return !!MONGODB_URI;
}

export function getTestModeName(): string {
  return isMongoDBMode() ? 'MongoDB' : 'MangoDB';
}

/**
 * Creates a test client. Each call creates a unique database name to avoid
 * test interference.
 */
export async function createTestClient(): Promise<{
  client: TestClient;
  dbName: string;
  cleanup: () => Promise<void>;
  /**
   * Open (unconnected) another client on the same storage as `client`: the
   * same server, or the same MangoDB data folder. Models a second process
   * sharing the data. Closed by `cleanup`.
   */
  openPeerClient: () => TestClient;
}> {
  // Use clearly test-only prefix (_mtest_) + short UUID to stay under Atlas 38-byte limit
  const dbName = `_mtest_${randomUUID().replace(/-/g, '').slice(0, 24)}`;

  if (isMongoDBMode()) {
    const client = new MongoClient(MONGODB_URI!);
    const peers: MongoClient[] = [];

    const cleanup = async () => {
      try {
        await client.db(dbName).dropDatabase();
      } catch {
        // Ignore cleanup errors
      }
      await Promise.all(peers.map((peer) => peer.close()));
      await client.close();
    };

    const openPeerClient = () => {
      const peer = new MongoClient(MONGODB_URI!);
      peers.push(peer);
      return peer as unknown as TestClient;
    };

    return {
      client: client as unknown as TestClient,
      dbName,
      cleanup,
      openPeerClient,
    };
  } else {
    const dataDir = `${tmpdir()}/mangodb_test_${randomUUID()}`;
    const client = new MangoClient(dataDir);
    const peers: MangoClient[] = [];

    const cleanup = async () => {
      await Promise.all(peers.map((peer) => peer.close()));
      await client.close();
      try {
        await rm(dataDir, { recursive: true, force: true });
      } catch {
        // Ignore cleanup errors
      }
    };

    const openPeerClient = () => {
      const peer = new MangoClient(dataDir);
      peers.push(peer);
      return peer as unknown as TestClient;
    };

    return {
      client: client as unknown as TestClient,
      dbName,
      cleanup,
      openPeerClient,
    };
  }
}

// GridFS (MAN-46)

export interface TestGridFSFile {
  _id: unknown;
  length: number;
  chunkSize: number;
  filename: string;
  uploadDate: Date;
  metadata?: Document;
  contentType?: string;
  aliases?: string[];
}

export interface TestGridFSUploadStream extends Writable {
  id: unknown;
  gridFSFile: TestGridFSFile | null;
  abort(): Promise<void>;
}

export interface TestGridFSDownloadStream extends Readable {
  start(start?: number): this;
  end(end?: number): this;
  abort(): Promise<void>;
}

export interface TestGridFSBucket {
  openUploadStream(
    filename: string,
    options?: {
      metadata?: Document;
      chunkSizeBytes?: number;
      contentType?: string;
      aliases?: string[];
    }
  ): TestGridFSUploadStream;
  openUploadStreamWithId(
    id: unknown,
    filename: string,
    options?: { metadata?: Document; chunkSizeBytes?: number }
  ): TestGridFSUploadStream;
  openDownloadStream(
    id: unknown,
    options?: { start?: number; end?: number }
  ): TestGridFSDownloadStream;
  openDownloadStreamByName(
    filename: string,
    options?: { start?: number; end?: number; revision?: number }
  ): TestGridFSDownloadStream;
  find(filter?: Document, options?: FindOptions): TestCursor<TestGridFSFile>;
  delete(id: unknown): Promise<void>;
  rename(id: unknown, filename: string): Promise<void>;
  drop(): Promise<void>;
}

/**
 * Create a GridFSBucket for the database under test: the driver's class in
 * MongoDB mode, MangoDB's otherwise. Everything after construction is the
 * same code on both, as an app switching on MONGODB_URI would write it.
 */
export function createGridFSBucket(
  db: TestDb,
  options?: { bucketName?: string; chunkSizeBytes?: number }
): TestGridFSBucket {
  if (isMongoDBMode()) {
    return new MongoGridFSBucket(db as unknown as MongoDb, options) as unknown as TestGridFSBucket;
  }
  return new MangoGridFSBucket(db as unknown as MangoDb, options) as unknown as TestGridFSBucket;
}
