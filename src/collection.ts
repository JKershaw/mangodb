/**
 * MangoCollection - File-based MongoDB-compatible collection.
 *
 * This module provides the main collection class that uses extracted modules:
 * - types.ts: Type definitions
 * - document-utils.ts: Serialization, path access, cloning
 * - query-matcher.ts: Query matching logic
 * - update-operators.ts: Update operations
 * - index-manager.ts: Index management
 */
import { ObjectId } from 'bson';
import { isObjectIdLike } from './bson-types.ts';
import { MangoCursor, IndexCursor } from './cursor.ts';
import { AggregationCursor, type AggregationDbContext } from './aggregation/index.ts';
import { applyProjection, compareValuesForSort, prepareProjection } from './utils.ts';
import { mkdir, unlink, rename as renameFile, access, stat } from 'node:fs/promises';
import {
  appendFrame,
  countStoredDocuments,
  ensureRecovered,
  fileStamp,
  isAppending,
  forgetClean,
  markClean,
  streamStoredEntries,
  writeCollectionFile,
} from './collection-file.ts';
import { databaseDir, fileFor, validateCollectionName } from './storage-paths.ts';

import type {
  Document,
  Filter,
  InsertOneResult,
  InsertManyResult,
  DeleteResult,
  UpdateResult,
  UpdateOptions,
  ArrayFilter,
  FindOptions,
  CountDocumentsOptions,
  DistinctOptions,
  DeleteOptions,
  ReplaceOptions,
  InsertManyOptions,
  NoEffectOptions,
  UpdateOperators,
  UpdateDocument,
  FindOneAndDeleteOptions,
  FindOneAndReplaceOptions,
  FindOneAndUpdateOptions,
  BulkWriteOperation,
  BulkWriteOptions,
  BulkWriteResult,
  IndexKeySpec,
  CreateIndexOptions,
  IndexInfo,
  PipelineStage,
  AggregateOptions,
  RenameOptions,
  CollectionStats,
} from './types.ts';

import {
  serializeDocument,
  deserializeDocument,
  getValueByPath,
  setValueByPath,
  documentsEqual,
  valuesEqual,
  cloneDocument,
  valueKey,
} from './document-utils.ts';
import { formatBsonValue } from './bson-format.ts';
import { isFinal } from './aggregation/stage-errors.ts';
import {
  assertDriverAcceptsPipeline,
  isCommandLevelUpdateError,
  isPipelineUpdate,
  runUpdatePipeline,
  settlePipelineOutput,
  validateUpdatePipeline,
  type UpdateCommand,
} from './update-pipeline.ts';

import { matchesFilter, matchedArrayIndex, prepareFilter } from './query-matcher.ts';
import { carryPrepared } from './parse-tripwire.ts';

import {
  applyUpdateOperators,
  checkReplacementFields,
  createDocumentFromFilter,
  idFromFilter,
  prepareArrayFilters,
  prepareUpdatePulls,
  validateReplacement,
  validateUpdateDocument,
} from './update-operators.ts';

import { IndexManager } from './index-manager.ts';
import { withLocks, fileLockKey } from './lock-registry.ts';
import {
  noteCollectionSize,
  resolveClientOptions,
  COLLECTION_SIZE_WARNING_THRESHOLD,
  type MangoClientOptions,
  type ResolvedClientOptions,
} from './size-warning.ts';
import {
  type KeyState,
  takeKeyState,
  putKeyState,
  discardKeyState,
  buildKeyState,
} from './key-state.ts';
import type { MergeDecision } from './aggregation/types.ts';
import { analyzeQuery, type IndexScanPlan } from './query-analyzer.ts';

import {
  MongoServerError,
  MongoBulkWriteError,
  type BulkWriteErrorEntry,
  TextIndexRequiredError,
  NamespaceNotFoundError,
  TargetNamespaceExistsError,
  IllegalOperationError,
  InvalidNamespaceError,
  UnsupportedOptionError,
} from './errors.ts';
import {
  validateOptions,
  hintToCheck,
  badHintError,
  countWindow,
  bulkOperationKind,
  type HintSpec,
} from './options.ts';

import { extractNearQuery, evaluateNear, GeoIndexRequiredError } from './geo/index.ts';

// Re-export types for backward compatibility
export type { IndexKeySpec, CreateIndexOptions, IndexInfo };

/** What every update verb passes to the one update core (`MangoCollection.runUpdate`). */
interface UpdateCoreOptions {
  arrayFilters?: ArrayFilter[];
  upsert?: boolean;
  /** Which document `limitOne` takes: the first in this order (findOneAndUpdate). */
  sort?: Record<string, 1 | -1>;
  /** Update the first match only (updateOne, findOneAndUpdate), not every match. */
  limitOne: boolean;
  /** The command a failure is reported under: `Plan executor error during <command>`. */
  command: UpdateCommand;
}

/** What the update core did, for each verb to shape into its own result. */
interface UpdateRun<T> {
  matchedCount: number;
  modifiedCount: number;
  /** The document an upsert inserted. */
  upserted: T | null;
  /** The first document updated, as it was and as it is now. */
  first: { before: T; after: T } | null;
}

/** One compact Extended JSON line per document, produced lazily (see `writeDocuments`). */
function* serializedLines(documents: readonly Document[]): Generator<string> {
  for (const doc of documents) yield JSON.stringify(serializeDocument(doc));
}

/**
 * Prefix an error raised while applying a write to a matched document the
 * way the server's plan executor does. `op` is the command: `update` for
 * updateOne/updateMany/replaceOne, `findAndModify` for findOneAnd*.
 */
function planExecutorError(error: unknown, op: UpdateCommand): unknown {
  // An error already in the server's final form (a pipeline update's parse-time error) has no executor prefix.
  if (error instanceof MongoServerError && !isFinal(error)) {
    const message = `Plan executor error during ${op} :: caused by :: ${error.message}`;
    error.message = message;
    error.errmsg = message;
    error.errorResponse = { ...error.errorResponse, errmsg: message };
  }
  return error;
}

/**
 * Reshape a server error into the form the driver gives a failed
 * insert/update/delete command: the driver rethrows the first write error,
 * which has `index: 0` and no `codeName`.
 */
function asWriteError(error: unknown): unknown {
  // A pipeline the server cannot parse fails the whole command, not a write: it keeps its codeName.
  if (isCommandLevelUpdateError(error)) return error;
  if (error instanceof MongoServerError && !(error instanceof MongoBulkWriteError)) {
    const e = error as MongoServerError & {
      index?: number;
      keyPattern?: unknown;
      keyValue?: unknown;
    };
    delete (e as { codeName?: string }).codeName;
    e.index = 0;
    (e as { errorResponse: unknown }).errorResponse = {
      index: 0,
      code: e.code,
      errmsg: e.errmsg,
      ...(e.keyPattern !== undefined ? { keyPattern: e.keyPattern, keyValue: e.keyValue } : {}),
    };
  }
  return error;
}

/** The `op` the server reports for a failed bulk write operation. */
function bulkOpDocument(op: object): unknown {
  const [kind, spec] = Object.entries(op)[0] ?? [];
  if (kind === 'insertOne') return (spec as { document: unknown }).document;
  if (kind === 'updateOne' || kind === 'updateMany') {
    const s = spec as {
      filter: unknown;
      update: unknown;
      upsert?: boolean;
      hint?: unknown;
      arrayFilters?: unknown;
    };
    return {
      q: s.filter,
      u: s.update,
      multi: kind === 'updateMany',
      upsert: !!s.upsert,
      ...(s.hint !== undefined ? { hint: s.hint } : {}),
      ...(s.arrayFilters !== undefined ? { arrayFilters: s.arrayFilters } : {}),
    };
  }
  if (kind === 'replaceOne') {
    const s = spec as { filter: unknown; replacement: unknown; upsert?: boolean; hint?: unknown };
    return {
      q: s.filter,
      u: s.replacement,
      multi: false,
      upsert: !!s.upsert,
      ...(s.hint !== undefined ? { hint: s.hint } : {}),
    };
  }
  if (kind === 'deleteOne' || kind === 'deleteMany') {
    const s = spec as { filter: unknown; hint?: unknown };
    return {
      q: s.filter,
      limit: kind === 'deleteOne' ? 1 : 0,
      ...(s.hint !== undefined ? { hint: s.hint } : {}),
    };
  }
  return op;
}

/** Collection names the server rejects as a rename target. */
function checkRenameTarget(dbName: string, newName: string): void {
  // The empty name has rename's own wording; the NUL and leading-dot refusals
  // are the shared rule, which also keeps the name inside the store.
  if (newName === '') {
    throw new InvalidNamespaceError(`Invalid target namespace: ${dbName}`);
  }
  validateCollectionName(newName, dbName);
  const ns = `${dbName}.${newName}`;
  if (ns.length > 255) {
    throw new IllegalOperationError(
      `error with target namespace: Fully qualified namespace is too long. Namespace: ${ns} Max: 255`
    );
  }
  if (newName.includes('$')) {
    throw new IllegalOperationError(
      `error with target namespace: Invalid collection name: ${newName}`
    );
  }
  if (newName.startsWith('system.')) {
    throw new IllegalOperationError(`error with target namespace: Invalid system namespace: ${ns}`);
  }
}

/** Whether a filter asks for a `$text` search, which scores the whole set and cannot stream. */
function hasTextSearch(filter: unknown): boolean {
  return '$text' in (filter as Record<string, unknown>);
}

/**
 * Compare two _id values for equality: an ObjectId from any bson copy equals the same
 * bytes, anything else by MongoDB value equality.
 */
function idsEqual(id1: unknown, id2: unknown): boolean {
  if (id1 === undefined || id2 === undefined) return false;
  return valuesEqual(id1, id2);
}

/**
 * _id is immutable (server code 66, ImmutableField). Reject an update
 * operator pass that changed or removed it; called before the unique-index
 * check so a colliding new _id gives 66 rather than 11000.
 */
function assertIdUnchangedByUpdate(before: unknown, after: unknown): void {
  const oldId = (before as { _id?: unknown })._id;
  const newId = (after as { _id?: unknown })._id;
  if (!valuesEqual(oldId, newId)) {
    throw new MongoServerError(
      "Performing an update on the path '_id' would modify the immutable field '_id'",
      66
    );
  }
}

/**
 * A replacement that names a different _id than the matched document is
 * rejected with 66; a replacement without _id keeps the existing one.
 */
function assertIdUnchangedByReplacement(original: unknown, replacement: unknown): void {
  if (!replacement || !('_id' in (replacement as object))) return;
  const newId = (replacement as { _id?: unknown })._id;
  if (!valuesEqual(original, newId)) {
    throw new MongoServerError(
      `After applying the update, the (immutable) field '_id' was found to have been altered to _id: ${formatBsonValue(newId)}`,
      66
    );
  }
}

/**
 * The document a replacement upsert inserts: the replacement with its `_id`
 * first. The `_id` is the replacement's own, else the filter's equality on
 * `_id` (a replacement that names another one is 66, as for a matched
 * document), else a new ObjectId. Throws the bare error; the verb wraps it.
 */
function replaceUpsertDocument<T extends Document>(filter: Filter<T>, replacement: T): T {
  const fromFilter = idFromFilter(filter as Filter<Document>);
  if (fromFilter.found) assertIdUnchangedByReplacement(fromFilter.value, replacement);
  const { _id: ownId, ...rest } = replacement as Record<string, unknown>;
  const _id = '_id' in replacement ? ownId : fromFilter.found ? fromFilter.value : new ObjectId();
  return { _id, ...rest } as unknown as T;
}

/**
 * MangoCollection - A file-based MongoDB-compatible collection.
 *
 * This class provides MongoDB Collection API methods backed by NDJSON file storage (`src/collection-file.ts`).
 * It supports standard CRUD operations, indexing, bulk writes, and advanced queries
 * with full compatibility with the official MongoDB driver API.
 *
 * @template T - The document type for this collection, must extend Document
 *
 * @example
 * ```typescript
 * const collection = new MangoCollection<User>('./data', 'mydb', 'users');
 * await collection.insertOne({ name: 'John', age: 30 });
 * const user = await collection.findOne({ name: 'John' });
 * ```
 */
export class MangoCollection<T extends Document = Document> {
  private readonly filePath: string;
  private readonly indexFilePath: string;
  private readonly indexManager: IndexManager;
  private readonly dataDir: string;
  /** `<dataDir>/<db>`, from `databaseDir`. */
  private readonly dbDir: string;
  private readonly dbName: string;
  private readonly name: string;
  /**
   * Key of the one write lock for this data file (`src/lock-registry.ts`).
   * Only the key is kept: the lock itself is looked up on every use, so every
   * handle and client on this file shares it.
   */
  private readonly lockKey: string;
  /** Resolved client options; handed to every handle this one builds (`src/size-warning.ts`). */
  private readonly options: ResolvedClientOptions;

  /**
   * Create a new MangoCollection instance.
   *
   * @param dataDir - Base directory for data storage
   * @param dbName - Database name
   * @param collectionName - Collection name
   * @param options - As on `MangoClient`: `warnOnCollectionSize` (default true)
   *
   * @example
   * ```typescript
   * const collection = new MangoCollection('./data', 'mydb', 'users');
   * ```
   */
  constructor(
    dataDir: string,
    dbName: string,
    collectionName: string,
    options?: MangoClientOptions
  ) {
    this.options = resolveClientOptions(options);
    // Both names are caller input that becomes a path (MAN-59): validated
    // here, and every path built through `src/storage-paths.ts`, so each way
    // to reach a file (CRUD, drop, indexes, rename, the aggregation stages)
    // is covered from this one place.
    const dbDir = databaseDir(dataDir, dbName);
    validateCollectionName(collectionName, dbName);
    this.dataDir = dataDir;
    this.dbDir = dbDir;
    this.dbName = dbName;
    this.name = collectionName;
    this.filePath = fileFor(dbDir, collectionName, 'data');
    this.lockKey = fileLockKey(this.filePath);
    this.indexFilePath = fileFor(dbDir, collectionName, 'indexes');
    this.indexManager = new IndexManager(this.indexFilePath, dbName, collectionName);
  }

  /** The collection's name (as on the driver's `Collection`). */
  get collectionName(): string {
    return this.name;
  }

  /** `<db>.<collection>`, as the server names it in messages. */
  private get namespace(): string {
    return `${this.dbName}.${this.name}`;
  }

  /** Report a live-document count seen at a read or write (`src/size-warning.ts`). */
  private noteSize(count: number, exact: boolean): void {
    noteCollectionSize(
      this.options.warnOnCollectionSize,
      this.lockKey,
      this.namespace,
      count,
      exact
    );
  }

  /** Whether the collection exists: a data file or an index file is there. */
  private async hasStore(): Promise<boolean> {
    for (const path of [this.filePath, this.indexFilePath]) {
      try {
        await access(path);
        return true;
      } catch {
        // try the next file
      }
    }
    return false;
  }

  /**
   * Whether `hint` names an index of this collection (by name or by exact key pattern).
   * A collection that does not exist has no plan to check, so the server accepts any hint
   * there; `creates` is for a write that would create it (an upsert), which is checked.
   */
  private async hintIsValid(hint: HintSpec, creates = false): Promise<boolean> {
    if (!creates && !(await this.hasStore())) return true;
    const indexes = await this.indexManager.indexes();
    if (typeof hint === 'string') return indexes.some((idx) => idx.name === hint);
    return indexes.some((idx) => this.indexManager.keySpecsEqual(idx.key, hint as IndexKeySpec));
  }

  /**
   * The one hint check for every method that takes a `hint` option (the cursor's `.hint()`
   * calls `hintIsValid` through the same `hintToCheck` and `badHintError`). Throws the
   * server's error for a hint that names no index, code 2.
   */
  private async assertHint(hint: unknown, creates = false): Promise<void> {
    const spec = hintToCheck(hint);
    if (spec === null) return;
    if (!(await this.hintIsValid(spec, creates))) {
      throw badHintError();
    }
  }

  // ==================== Private Helpers ====================

  /**
   * `assertHint` for the write verbs (update*, replaceOne, delete*): they report a bad hint
   * as the driver's write error, which has no `codeName`. `creates` is an upsert.
   */
  private async assertWriteHint(hint: unknown, creates = false): Promise<void> {
    try {
      await this.assertHint(hint, creates);
    } catch (error) {
      throw asWriteError(error);
    }
  }

  /**
   * Parse a write command's filter (MAN-87) and report a malformed one as the write error the
   * server sends: no `codeName`.
   */
  private prepareWriteFilter(filter: Filter<T>): void {
    try {
      prepareFilter(filter);
    } catch (error) {
      throw asWriteError(error);
    }
  }

  /**
   * An update command's own parse, in the server's order: the array filters, the update
   * document (or pipeline), its `$pull` conditions, then the filter. All of it precedes the
   * hint check and any read, and it is raised even when no document matches.
   */
  private prepareUpdate(
    filter: Filter<T>,
    update: UpdateDocument,
    options: Pick<UpdateCoreOptions, 'arrayFilters' | 'command'>
  ): void {
    prepareArrayFilters(options.arrayFilters);
    if (isPipelineUpdate(update)) {
      validateUpdatePipeline(update, options);
    } else {
      validateUpdateDocument(update, options.arrayFilters);
      prepareUpdatePulls(update);
    }
    prepareFilter(filter);
  }

  /** A copy of `doc` with an `_id`: its own, or a new ObjectId. */
  private withGeneratedId(doc: T): T {
    const copy = { ...doc };
    if (!('_id' in copy)) {
      (copy as Record<string, unknown>)._id = new ObjectId();
    }
    return copy;
  }

  /** Whether the collection exists (has a data or index file). */
  private async exists(): Promise<boolean> {
    for (const path of [this.filePath, this.indexFilePath]) {
      try {
        await access(path);
        return true;
      } catch {
        // try the next file
      }
    }
    return false;
  }

  /**
   * Every document, as one array: for read-modify-write callers, which need
   * the whole collection. Drains `streamDocuments()` so there is one parser;
   * it is streamed rather than readFile+JSON.parse because building the whole
   * file as one string throws RangeError past V8's max string length (~512MB),
   * which used to leave a large collection permanently unreadable and
   * therefore unshrinkable. See src/collection-file.ts.
   */
  private async readDocuments(): Promise<T[]> {
    const documents: T[] = [];
    for await (const doc of this.streamDocuments()) {
      documents.push(doc);
    }
    return documents;
  }

  /**
   * Yield the collection's documents one at a time as they are parsed from the
   * file, deserialized per document. A missing file yields nothing.
   *
   * Takes no lock: a rewrite renames a fresh file over the old one and an
   * insert appends past the end, so a reader that already has the file open
   * keeps reading the version it opened (it stops at the size it captured),
   * whole, however many writes happen meanwhile. The documents are the
   * collection as of the first read from this generator. Closing the generator
   * (return, break, or running to the end) releases the file handle.
   */
  private async *streamDocuments(): AsyncGenerator<T> {
    try {
      const parse = (text: string) =>
        deserializeDocument<T>(JSON.parse(text) as Record<string, unknown>);
      let seen = 0;
      for await (const doc of streamStoredEntries(this.filePath, parse)) {
        // One compare per document; a stream that stops early never gets here.
        if (++seen === COLLECTION_SIZE_WARNING_THRESHOLD) this.noteSize(seen, false);
        yield doc;
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        return;
      }
      throw error;
    }
  }

  /** The documents matching `filter`, in file order, without holding the rest. */
  private async *streamMatching(filter: Filter<T>): AsyncGenerator<T> {
    for await (const doc of this.streamDocuments()) {
      if (matchesFilter(doc, filter)) {
        yield doc;
      }
    }
  }

  /**
   * A stream of the documents matching `filter` when the query can be answered
   * by a plain scan, or null when it needs the whole collection.
   *
   * Null for `$text` (scores are computed over the set) and for any filter an
   * index can serve: the in-memory index is built from the full array, so
   * using it means materializing. Deciding that from the index metadata
   * before reading is safe because a scan is always a correct answer; an index
   * only makes the same answer faster (see docs/areas/indexes.md). If the
   * metadata changes between this check and the read, the worst case is a
   * scan where an index lookup would have done.
   */
  private async streamIfScan(filter: Filter<T>): Promise<AsyncGenerator<T> | null> {
    if (hasTextSearch(filter)) return null;
    const plan = analyzeQuery(filter, await this.indexManager.indexes());
    if (plan) return null;
    return this.streamMatching(filter);
  }

  /** Stamp of the data file and index metadata file together. */
  private async storageStamp(): Promise<string> {
    const [data, idx] = await Promise.all([
      fileStamp(this.filePath),
      fileStamp(this.indexFilePath),
    ]);
    return `${data}|${idx}`;
  }

  /**
   * Read the documents together with the stamp of the on-disk state they
   * came from. The stamp is null when the files changed during the read, so
   * the documents cannot be tied to one state (the index is then not used).
   *
   * It is also null when an append to the data file is in progress at either
   * end of the read (MAN-104): from the commit line being written until the
   * append is acknowledged the file already has its final size and time, but
   * readers stop at the old end, so the documents are not what that stamp
   * names. An append that starts and ends between the two stamps changes the
   * size, so the stamps differ.
   *
   * The first check comes after the first stamp, not before it: an append can
   * begin after an earlier check yet write its commit line before a slow stat
   * runs, making `before` already final. Any append whose commit line is in
   * `before` started before that stat finished, so at this check it is either
   * still in flight (null stamp) or acknowledged (the read below is complete).
   */
  private async readDocumentsWithStamp(): Promise<{ documents: T[]; stamp: string | null }> {
    const before = await this.storageStamp();
    const appendingBefore = isAppending(this.filePath);
    const documents = await this.readDocuments();
    const after = await this.storageStamp();
    const settled = !appendingBefore && !isAppending(this.filePath);
    return { documents, stamp: settled && before === after ? before : null };
  }

  private async writeDocuments(documents: T[]): Promise<void> {
    // Every rewrite changes the keys of the file in ways the key state does
    // not follow (updates, deletes, `$out`): forget it before the file moves.
    // Inserts hold their state outside the map and put it back afterwards.
    discardKeyState(this.lockKey);
    await mkdir(this.dbDir, { recursive: true });

    // The live set as an NDJSON base image: temp file, fsync, rename, directory
    // fsync (src/collection-file.ts). Only live documents are written, so every
    // rewrite is also the compaction. Lines are produced lazily so a large
    // collection never exists as one string (RangeError past V8's limit).
    await writeCollectionFile(this.filePath, serializedLines(documents));
    // A rewrite is a whole base image: the file ends at a committed boundary.
    await markClean(this.lockKey, this.filePath);
    this.noteSize(documents.length, true);
  }

  /**
   * Add `inserted` after the stored documents, under this file's lock: one
   * frame appended in place when the file is NDJSON (the insert paths: nothing
   * existing is read or rewritten), or, when there is nothing to append to (a
   * missing, empty or legacy-array file), a rewrite of the whole file with
   * `inserted` last, which is also how a legacy file converts. `documents` is
   * the collection as the caller already read it under this hold, if it did.
   *
   * An append that fails leaves the file as it was (or, if that cannot be
   * ensured, marks it for recovery before the next write: src/collection-file.ts),
   * and in both cases throws, so no caller publishes state for it.
   *
   * After a successful append the live count is reported for the size warning
   * (a rewrite reports it itself, in `writeDocuments`). It is `liveCount` when
   * the caller knows it (from staged key state), else the documents it read
   * plus `inserted`; the append path must not gain a read to find out.
   */
  private async appendOrRewrite(inserted: T[], documents?: T[], liveCount?: number): Promise<void> {
    // A key state not taken out by the caller describes the file as it was.
    discardKeyState(this.lockKey);
    await ensureRecovered(this.lockKey, this.filePath);
    const lines = Array.from(serializedLines(inserted));
    if ((await appendFrame(this.lockKey, this.filePath, lines)) === 'appended') {
      const live = liveCount ?? (documents ? documents.length + inserted.length : 0);
      this.noteSize(live, true);
      return;
    }
    const all = documents ?? (await this.readDocuments());
    await this.writeDocuments([...all, ...inserted]);
  }

  private sortDocuments(docs: T[], sortSpec: Record<string, 1 | -1>): T[] {
    const sortFields = Object.entries(sortSpec) as [string, 1 | -1][];
    return [...docs].sort((a, b) => {
      for (const [field, direction] of sortFields) {
        const aValue = getValueByPath(a, field);
        const bValue = getValueByPath(b, field);
        const comparison = compareValuesForSort(aValue, bValue, direction);
        if (comparison !== 0) {
          return direction === 1 ? comparison : -comparison;
        }
      }
      return 0;
    });
  }

  // ==================== Index Utilization Helpers ====================

  /**
   * Get the document ID as a string for index lookups.
   * Returns null if the document has no _id field (undefined or null).
   * Note: Documents with _id: '' (empty string) are valid and will return ''.
   */
  private getDocIdString(doc: T): string | null {
    const id = (doc as { _id?: unknown })._id;
    if (id === undefined || id === null) {
      return null;
    }
    return isObjectIdLike(id) ? id.toHexString() : String(id);
  }

  /**
   * Execute an index lookup plan and return the documents matching `filter`.
   *
   * The index only narrows the candidates. They are taken in collection order,
   * so `limit`, `skip` and `findOne` without a sort pick the same rows as a
   * scan, and the whole filter is applied to each one, exactly as a scan does.
   * That is why the plan never needs to say what the index "already applied".
   *
   * @param plan - The index scan plan from query analysis
   * @param documents - All documents in the collection
   * @param filter - The full query filter
   * @returns Matching documents in collection order, or null if the lookup failed
   */
  private executeIndexLookup(plan: IndexScanPlan, documents: T[], filter: Filter<T>): T[] | null {
    const docIds = this.indexManager.lookup(plan.indexName, plan.equalityValues, plan.rangeBounds);
    if (docIds === null) {
      return null;
    }

    const matched: T[] = [];
    for (const doc of documents) {
      const docId = this.getDocIdString(doc);
      if (docId !== null && docIds.has(docId) && matchesFilter(doc, filter)) {
        matched.push(doc);
      }
    }
    return matched;
  }

  /**
   * Try to use an index for a query.
   * Returns matching documents if index can be used, null otherwise.
   *
   * The index is only used when its data was built from the same on-disk
   * state as `documents` (see IndexManager.builtStamp): any other client may
   * have written since this one last built it (MAN-51).
   *
   * @param filter - The query filter
   * @param documents - All documents in the collection
   * @param stamp - Stamp of the on-disk state `documents` were read from
   * @returns Matching documents if index used, null for full scan fallback
   */
  private async tryIndexLookup(
    filter: Filter<T>,
    documents: T[],
    stamp: string | null
  ): Promise<T[] | null> {
    if (stamp === null) {
      return null; // Null stamp: state unknown (see readDocumentsWithStamp)
    }

    await this.indexManager.ensureBuiltFor(documents, stamp);

    // From here to the lookup there is no await, so no concurrent query can
    // rebuild the index data between this check and its use. Plan against the
    // metadata the data was built with, not the file's current contents.
    if (!this.indexManager.isBuiltFor(stamp)) {
      return null;
    }
    const plan = analyzeQuery(filter, this.indexManager.builtIndexInfos());

    if (!plan) {
      return null; // Full scan required
    }

    return this.executeIndexLookup(plan, documents, filter);
  }

  /**
   * Parse a text search string into include terms, exclude terms, and phrases.
   */
  private parseTextSearch(searchString: string): {
    includeTerms: string[];
    excludeTerms: string[];
    phrases: string[];
  } {
    const includeTerms: string[] = [];
    const excludeTerms: string[] = [];
    const phrases: string[] = [];

    // Extract phrases in quotes first
    const phraseRegex = /"([^"]*)"/g;
    let match;
    let remaining = searchString;

    while ((match = phraseRegex.exec(searchString)) !== null) {
      // Only add non-empty phrases
      if (match[1].trim().length > 0) {
        phrases.push(match[1]);
      }
      remaining = remaining.replace(match[0], ' ');
    }

    // Process remaining terms
    const tokens = remaining.split(/\s+/).filter((t) => t.length > 0);
    for (const token of tokens) {
      if (token.startsWith('-') && token.length > 1) {
        excludeTerms.push(token.slice(1));
      } else if (!token.startsWith('-')) {
        includeTerms.push(token);
      }
    }

    return { includeTerms, excludeTerms, phrases };
  }

  /**
   * Tokenize text into words for matching.
   */
  private tokenizeText(text: string): string[] {
    return text.split(/[\s\-_.,;:!?'"()[\]{}]+/).filter((t) => t.length > 0);
  }

  /**
   * Check if a document matches a text search query and calculate score.
   * Supports:
   * - Multiple terms (OR matching)
   * - Phrases in quotes (exact phrase matching)
   * - Negation with minus prefix
   * - Case sensitivity option
   *
   * @param doc - Document to check
   * @param searchString - Text to search for
   * @param textFields - Fields that are text-indexed
   * @param caseSensitive - Whether to match case-sensitively
   * @returns Score (0 if no match, positive if match)
   */
  private matchesTextSearch(
    doc: T,
    searchString: string,
    textFields: string[],
    caseSensitive: boolean = false
  ): number {
    // Empty search string matches nothing
    if (!searchString || searchString.trim() === '') {
      return 0;
    }

    const { includeTerms, excludeTerms, phrases } = this.parseTextSearch(searchString);

    // If nothing to search for, no match
    if (includeTerms.length === 0 && phrases.length === 0) {
      return 0;
    }

    // Collect all text content from indexed fields
    const allTextContent: string[] = [];
    for (const field of textFields) {
      const value = getValueByPath(doc, field);
      if (typeof value === 'string') {
        allTextContent.push(value);
      }
    }

    if (allTextContent.length === 0) {
      return 0;
    }

    const fullText = allTextContent.join(' ');
    const normalizedFullText = caseSensitive ? fullText : fullText.toLowerCase();
    const textTokens = this.tokenizeText(normalizedFullText);

    // Check exclusions first - if any excluded term is found, no match
    for (const term of excludeTerms) {
      const normalizedTerm = caseSensitive ? term : term.toLowerCase();
      if (textTokens.some((t) => t === normalizedTerm || t.includes(normalizedTerm))) {
        return 0;
      }
    }

    // Check phrases - all phrases must match
    for (const phrase of phrases) {
      const normalizedPhrase = caseSensitive ? phrase : phrase.toLowerCase();
      if (!normalizedFullText.includes(normalizedPhrase)) {
        return 0;
      }
    }

    // Check include terms - at least one must match (OR logic)
    let score = 0;

    for (const term of includeTerms) {
      const normalizedTerm = caseSensitive ? term : term.toLowerCase();
      // Count occurrences for scoring
      const matches = textTokens.filter(
        (t) => t === normalizedTerm || t.includes(normalizedTerm)
      ).length;
      if (matches > 0) {
        score += matches;
      }
    }

    // Add phrase matches to score
    for (const phrase of phrases) {
      const normalizedPhrase = caseSensitive ? phrase : phrase.toLowerCase();
      // Use 'g' flag only; case sensitivity is already handled by normalizing text
      const regexFlags = caseSensitive ? 'g' : 'gi';
      const regex = new RegExp(normalizedPhrase.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), regexFlags);
      const matches = (normalizedFullText.match(regex) || []).length;
      score += matches * 2; // Weight phrases higher
    }

    // If we have include terms but none matched, no match
    if (includeTerms.length > 0 && score === 0) {
      return 0;
    }

    // Normalize score by total text length for fairer comparison
    return score / Math.max(1, Math.sqrt(textTokens.length));
  }

  /**
   * Symbol for storing text scores on documents (internal use).
   * Shared with cursor.ts via Symbol.for() for cross-module access.
   */
  private static readonly TEXT_SCORE_KEY = Symbol.for('mangodb.textScore');

  /**
   * Filter documents with $text query support.
   * Handles $text operator and delegates to matchesFilter for other conditions.
   * Attaches text scores to documents for $meta projection.
   *
   * @param documents - Documents to filter
   * @param filter - Query filter that may contain $text
   * @returns Filtered documents with text scores attached
   * @throws TextIndexRequiredError if $text is used without a text index
   */
  private async filterWithTextSupport(documents: T[], filter: Filter<T>): Promise<T[]> {
    const textQuery = (filter as Record<string, unknown>).$text as
      | { $search?: string; $caseSensitive?: boolean }
      | undefined;

    if (textQuery) {
      // Get text index fields
      const textFields = await this.indexManager.getTextIndexFields();
      if (textFields.length === 0) {
        throw new TextIndexRequiredError((await this.exists()) ? undefined : this.namespace);
      }

      const searchString = textQuery.$search || '';
      const caseSensitive = textQuery.$caseSensitive || false;

      // Create a filter without $text for additional conditions
      const remainingFilter = { ...filter } as Record<string, unknown>;
      delete remainingFilter.$text;
      carryPrepared(filter, remainingFilter); // the filter without `$text` was prepared with it

      // Apply both text search and regular filter, storing scores
      const results: T[] = [];
      for (const doc of documents) {
        const score = this.matchesTextSearch(doc, searchString, textFields, caseSensitive);
        if (score > 0) {
          const matchesOther =
            Object.keys(remainingFilter).length === 0 ||
            matchesFilter(doc, remainingFilter as Filter<T>);
          if (matchesOther) {
            // Create a shallow copy to avoid mutating the original document
            // and attach score to the copy using Object.defineProperty
            const docWithScore = { ...doc };
            Object.defineProperty(docWithScore, MangoCollection.TEXT_SCORE_KEY, {
              value: score,
              enumerable: false,
              writable: false,
            });
            results.push(docWithScore);
          }
        }
      }
      return results;
    }

    return documents.filter((doc) => matchesFilter(doc, filter));
  }

  // ==================== Index Operations ====================

  /**
   * Create an index on the collection.
   *
   * Indexes can improve query performance and enforce unique constraints.
   * Multiple indexes can be created on a single collection.
   *
   * @param keySpec - The fields to index, e.g., { name: 1 } for ascending or { age: -1 } for descending
   * @param options - Index creation options, including unique constraint
   * @returns The name of the created index
   * @throws DuplicateKeyError if unique constraint is violated by existing documents
   *
   * @example
   * ```typescript
   * // Create a simple index
   * await collection.createIndex({ name: 1 });
   *
   * // Create a unique index
   * await collection.createIndex({ email: 1 }, { unique: true });
   *
   * // Create a compound index
   * await collection.createIndex({ lastName: 1, firstName: 1 });
   * ```
   */
  async createIndex(keySpec: IndexKeySpec, options: CreateIndexOptions = {}): Promise<string> {
    return withLocks([this.lockKey], async () => {
      return this.indexManager.createIndex(keySpec, options, await this.readDocuments());
    });
  }

  /**
   * Drop an index from the collection. An index that does not exist is not an error
   * (MongoDB 8.3; see docs/COMPATIBILITY.md#errors).
   *
   * @param indexNameOrSpec - Either the index name (string) or the key specification object
   * @throws NamespaceNotFoundError if the collection does not exist
   * @throws CannotDropIdIndexError for the _id index
   *
   * @example
   * ```typescript
   * // Drop by name
   * await collection.dropIndex('name_1');
   *
   * // Drop by specification
   * await collection.dropIndex({ name: 1 });
   * ```
   */
  async dropIndex(indexNameOrSpec: string | IndexKeySpec): Promise<void> {
    return withLocks([this.lockKey], async () => {
      if (!(await this.exists())) {
        throw new NamespaceNotFoundError(`ns not found ${this.namespace}`);
      }
      return this.indexManager.dropIndex(indexNameOrSpec);
    });
  }

  /**
   * Create multiple indexes on the collection.
   *
   * @param indexSpecs - Array of index specifications, each with key and optional options
   * @returns Array of created index names
   *
   * @example
   * ```typescript
   * const names = await collection.createIndexes([
   *   { key: { email: 1 }, unique: true },
   *   { key: { lastName: 1, firstName: 1 } },
   *   // expireAfterSeconds is stored but never enforced (docs/COMPATIBILITY.md, Deviations)
   *   { key: { createdAt: 1 }, expireAfterSeconds: 3600 }
   * ]);
   * ```
   */
  async createIndexes(
    indexSpecs: Array<{ key: IndexKeySpec } & CreateIndexOptions>
  ): Promise<string[]> {
    return withLocks([this.lockKey], async () => {
      const names: string[] = [];
      const documents = await this.readDocuments();
      for (const spec of indexSpecs) {
        const { key, ...options } = spec;
        const name = await this.indexManager.createIndex(key, options, documents);
        names.push(name);
      }
      return names;
    });
  }

  /**
   * Drop all indexes on the collection except _id.
   *
   * When called with no arguments, drops all non-_id indexes.
   * When called with "*", drops all non-_id indexes.
   * When called with an array of names, drops those specific indexes.
   *
   * @param indexNames - Optional: "*" to drop all, or array of index names
   *
   * @example
   * ```typescript
   * // Drop all indexes except _id
   * await collection.dropIndexes();
   *
   * // Drop all indexes except _id (explicit)
   * await collection.dropIndexes("*");
   *
   * // Drop specific indexes
   * await collection.dropIndexes(["email_1", "name_1"]);
   * ```
   */
  async dropIndexes(indexNames?: '*' | string[]): Promise<void> {
    return withLocks([this.lockKey], async () => {
      const indexes = await this.indexManager.indexes();

      if (indexNames === '*' || indexNames === undefined) {
        // Drop all non-_id indexes
        for (const idx of indexes) {
          if (idx.name !== '_id_') {
            await this.indexManager.dropIndex(idx.name);
          }
        }
      } else {
        // Drop specific indexes
        for (const name of indexNames) {
          await this.indexManager.dropIndex(name);
        }
      }
    });
  }

  /**
   * Get all indexes on the collection.
   *
   * @returns Array of index information objects
   *
   * @example
   * ```typescript
   * const indexes = await collection.indexes();
   * console.log(indexes); // [{ name: 'name_1', key: { name: 1 }, unique: false }, ...]
   * ```
   */
  async indexes(): Promise<IndexInfo[]> {
    return this.indexManager.indexes();
  }

  /**
   * List all indexes on the collection using a cursor.
   *
   * @returns An IndexCursor for iterating through indexes
   *
   * @example
   * ```typescript
   * const cursor = collection.listIndexes();
   * const indexes = await cursor.toArray();
   * ```
   */
  listIndexes(): IndexCursor {
    return new IndexCursor(() => this.indexManager.indexes());
  }

  // ==================== Insert Operations ====================

  /**
   * Insert a single document into the collection.
   *
   * If the document does not have an _id field, one will be automatically generated.
   * The operation will fail if a unique index constraint is violated.
   *
   * @param doc - The document to insert
   * @returns Result containing the inserted document's ObjectId
   * @throws DuplicateKeyError if a unique constraint is violated
   *
   * @example
   * ```typescript
   * const result = await collection.insertOne({ name: 'John', age: 30 });
   * console.log(result.insertedId); // ObjectId('...')
   *
   * // Insert with custom _id
   * await collection.insertOne({ _id: new ObjectId(), name: 'Jane' });
   * ```
   */
  async insertOne(doc: T, options?: NoEffectOptions): Promise<InsertOneResult> {
    validateOptions('insertOne', options);
    try {
      return await this.performInsertOne(doc);
    } catch (error) {
      throw asWriteError(error);
    }
  }

  private async performInsertOne(doc: T): Promise<InsertOneResult> {
    return withLocks([this.lockKey], () => this.insertOneLocked(doc));
  }

  /**
   * The body of `insertOne`. The caller holds this file's lock; `documents`,
   * when given, is the collection as it read it under that hold.
   */
  private async insertOneLocked(doc: T, documents?: T[]): Promise<InsertOneResult> {
    const docWithId = this.withGeneratedId(doc);
    const checked = await this.validateInserts([docWithId], true, documents);
    if (checked.errors.length > 0) {
      // The validator took back the keys it had added: the state is as it was.
      this.keepKeyState(checked.state);
      throw checked.errors[0].error;
    }

    await this.appendDocuments(checked, [docWithId]);

    return {
      acknowledged: true,
      insertedId: (docWithId as unknown as { _id: ObjectId })._id,
    };
  }

  /**
   * Check `docs` for insertion against the collection's unique indexes
   * (`_id` included). The caller holds this file's lock.
   *
   * With `documents` (the caller already read the collection) the keys come
   * from them. Otherwise they come from resident key state when it was built
   * from the files as they are now (no read at all); failing that the
   * collection is read once, the state is built from that read, and the
   * same validator runs on it. Either way `collectWriteErrors` is the one body
   * (MAN-82). `state` is the state the validator updated, or null when there
   * is none (the documents were given, or the stamp was null: see
   * readDocumentsWithStamp);
   * the caller owns it and must `keepKeyState` it, or drop it by not doing so.
   */
  private async validateInserts(
    docs: T[],
    ordered: boolean,
    documents?: T[]
  ): Promise<{
    errors: Array<{ index: number; error: MongoServerError }>;
    state: KeyState | null;
    documents: T[] | undefined;
  }> {
    let state: KeyState | null = null;
    if (documents === undefined) {
      // A torn tail is cut before the stamp is taken: the cut changes the file.
      await ensureRecovered(this.lockKey, this.filePath);
      const stamp = await this.storageStamp();
      state = takeKeyState(this.lockKey, stamp) ?? null;
      if (!state) {
        const read = await this.readDocumentsWithStamp();
        const stored = read.documents;
        documents = stored;
        if (read.stamp !== null) {
          state = await buildKeyState(read.stamp, () => this.indexManager.buildKeySets(stored));
        }
      }
    }
    const errors = await this.indexManager.collectWriteErrors(
      docs,
      state ?? documents!,
      new Set(),
      ordered
    );
    return { errors, state, documents };
  }

  /** Put key state back after a validation that wrote nothing (its stamp still holds). */
  private keepKeyState(state: KeyState | null): void {
    if (state) putKeyState(this.lockKey, state);
  }

  /**
   * Add `inserted` to the collection and publish the key state the validation
   * staged, under the stamp of what was written. If anything here throws the
   * state is not put back: it holds keys that may not be stored.
   */
  private async appendDocuments(
    checked: { state: KeyState | null; documents: T[] | undefined },
    inserted: T[]
  ): Promise<void> {
    // `_id_` is always unique, so its key set is the live count, accepted
    // documents included. Read before the state is put back (and possibly evicted).
    const stagedCount = checked.state?.sets.get('_id_')?.size;
    await this.appendOrRewrite(inserted, checked.documents, stagedCount);
    if (checked.state) {
      checked.state.stamp = await this.storageStamp();
      putKeyState(this.lockKey, checked.state);
    }
  }

  /**
   * Insert multiple documents into the collection.
   *
   * Documents without an _id field will have one automatically generated.
   * All documents are validated against unique constraints before insertion.
   *
   * As on the server, an ordered insert (the default) writes the documents
   * before the first failing one and stops; `ordered: false` writes every
   * document that does not fail.
   *
   * @param docs - Array of documents to insert
   * @param options - `ordered` (default true)
   * @returns Result containing a map of inserted document ObjectIds
   * @throws MongoBulkWriteError if any document fails (e.g. a duplicate key)
   *
   * @example
   * ```typescript
   * const result = await collection.insertMany([
   *   { name: 'John', age: 30 },
   *   { name: 'Jane', age: 25 }
   * ]);
   * console.log(result.insertedIds); // { 0: ObjectId('...'), 1: ObjectId('...') }
   * console.log(result.insertedCount); // 2
   * ```
   */
  async insertMany(docs: T[], options: InsertManyOptions = {}): Promise<InsertManyResult> {
    validateOptions('insertMany', options);
    const ordered = options.ordered !== false;
    return withLocks([this.lockKey], async () => {
      const insertedIds: Record<number, ObjectId> = {};
      const docsWithIds: T[] = [];

      for (let i = 0; i < docs.length; i++) {
        const docWithId = this.withGeneratedId(docs[i]);
        docsWithIds.push(docWithId);
      }

      const checked = await this.validateInserts(docsWithIds, ordered);
      const errors = checked.errors;
      const failed = new Set(errors.map((e) => e.index));
      const lastToTry = ordered && errors.length > 0 ? errors[0].index : docsWithIds.length;
      const inserted: T[] = [];
      for (let i = 0; i < lastToTry; i++) {
        if (failed.has(i)) continue;
        inserted.push(docsWithIds[i]);
        insertedIds[i] = (docsWithIds[i] as unknown as { _id: ObjectId })._id;
      }

      if (inserted.length > 0) {
        await this.appendDocuments(checked, inserted);
      } else {
        this.keepKeyState(checked.state);
      }

      if (errors.length > 0) {
        throw new MongoBulkWriteError(
          errors.map(({ index, error }) => ({
            index,
            code: error.code,
            errmsg: error.message,
            op: docsWithIds[index],
          })),
          {
            acknowledged: true,
            insertedCount: inserted.length,
            matchedCount: 0,
            modifiedCount: 0,
            deletedCount: 0,
            upsertedCount: 0,
            insertedIds,
            upsertedIds: {},
          }
        );
      }

      return {
        acknowledged: true,
        insertedCount: inserted.length,
        insertedIds,
      };
    });
  }

  // ==================== Query Operations ====================

  /**
   * Find a single document matching the filter.
   *
   * Returns the first document that matches the filter criteria.
   * If no document matches, returns null. Supports sorting to control
   * which document is returned when multiple match, and skip to return
   * the Nth matching document.
   *
   * @param filter - Query filter to match documents (default: empty object matches all)
   * @param options - Query options including projection, sort, and skip
   * @returns The matching document or null if not found
   *
   * @example
   * ```typescript
   * // Find by field value
   * const user = await collection.findOne({ name: 'John' });
   *
   * // Find with projection
   * const user = await collection.findOne(
   *   { age: { $gte: 18 } },
   *   { projection: { name: 1, age: 1 } }
   * );
   *
   * // Find by _id
   * const user = await collection.findOne({ _id: new ObjectId('...') });
   *
   * // Get the most recent active order (sort)
   * const latest = await collection.findOne(
   *   { status: 'active' },
   *   { sort: { createdAt: -1 } }
   * );
   *
   * // Get the second-highest scorer (sort + skip)
   * const runnerUp = await collection.findOne(
   *   { tournament: 'finals' },
   *   { sort: { score: -1 }, skip: 1 }
   * );
   * ```
   */
  async findOne(filter: Filter<T> = {}, options: FindOptions = {}): Promise<T | null> {
    validateOptions('findOne', options);
    // The find cursor, limited to one: sort, skip, projection and their errors are
    // find's own. A plain scan still stops at the first match (see `streamIfScan`);
    // a limit met closes the cursor and with it the file.
    const cursor = this.openCursor(filter, { ...options, limit: undefined }).limit(1);
    try {
      return await cursor.next();
    } finally {
      await cursor.close();
    }
  }

  /**
   * Find all documents matching the filter.
   *
   * Returns a cursor that can be used to iterate through matching documents.
   * The cursor supports toArray(), sort(), limit(), skip(), hint(), and iteration
   * (for await, next(), hasNext(), forEach(), stream()), which reads a plain scan
   * without loading the whole collection (see docs/EDGE-CASES.md).
   *
   * @param filter - Query filter to match documents (default: empty object matches all)
   * @param options - Query options including projection
   * @returns A MangoCursor for iterating through matching documents
   *
   * @example
   * ```typescript
   * // Find all documents
   * const cursor = collection.find();
   * const allDocs = await cursor.toArray();
   *
   * // Find with filter
   * const adults = await collection.find({ age: { $gte: 18 } }).toArray();
   *
   * // Find with sorting and limiting
   * const topUsers = await collection.find({ active: true })
   *   .sort({ score: -1 })
   *   .limit(10)
   *   .toArray();
   *
   * // Find with projection
   * const names = await collection.find({}, { projection: { name: 1 } }).toArray();
   *
   * // Find with index hint
   * const results = await collection.find({ email: 'test@test.com' })
   *   .hint('email_1')
   *   .toArray();
   * ```
   */
  find(filter: Filter<T> = {}, options: FindOptions = {}): MangoCursor<T> {
    validateOptions('find', options);
    return this.openCursor(filter, options);
  }

  /** The cursor behind `find` and `findOne`; the caller has checked `options`. */
  private openCursor(filter: Filter<T>, options: FindOptions): MangoCursor<T> {
    // The same check the other hint-taking methods run (`assertHint`).
    const hintValidator = (hint: HintSpec): Promise<boolean> => this.hintIsValid(hint);

    // The command's own parse of the filter and the filters in the projection: once, at the
    // first read, before anything is planned, streamed or read from an index (MAN-87).
    const prepare = (): void => {
      prepareFilter(filter);
      prepareProjection(options.projection);
    };

    // Check if this is a $near or $nearSphere query
    const nearQuery = extractNearQuery(filter as Record<string, unknown>);

    let cursor: MangoCursor<T>;
    if (nearQuery) {
      // Handle $near/$nearSphere query with special geo processing
      cursor = new MangoCursor<T>(
        async () => {
          // The cursor prepares `filter` at its first read, before this runs; the rest of it,
          // without the `$near` field, is as prepared as the filter.
          carryPrepared(filter, nearQuery.remainingFilter);
          return this.executeNearQuery(
            nearQuery.geoField,
            nearQuery.nearSpec,
            nearQuery.spherical,
            nearQuery.remainingFilter as Filter<T>
          );
        },
        options.projection || null,
        hintValidator,
        { geoSorted: true, prepare }
      );
    } else {
      cursor = new MangoCursor<T>(
        async () => {
          const { documents, stamp } = await this.readDocumentsWithStamp();

          // Check if this is a text search query - always use filterWithTextSupport for $text
          const hasTextQuery = hasTextSearch(filter);

          // Try to use index lookup for better performance (skip for $text queries)
          const indexResult = hasTextQuery
            ? null
            : await this.tryIndexLookup(filter, documents, stamp);
          if (indexResult !== null) {
            return indexResult;
          }

          // Fallback to full scan with text support
          return this.filterWithTextSupport(documents, filter);
        },
        options.projection || null,
        hintValidator,
        {
          // Iteration reads the file as it goes when the query is a plain scan;
          // toArray() always takes the materialized path above.
          streamSource: () => this.streamIfScan(filter),
          prepare,
        }
      );
    }

    // The driver accepts sort/skip/limit/hint as find() options as well as cursor
    // methods; these used to be silently ignored here.
    if (options.sort) cursor.sort(options.sort);
    if (options.skip !== undefined) cursor.skip(options.skip);
    if (options.limit !== undefined) cursor.limit(options.limit);
    if (options.hint !== undefined) cursor.hint(options.hint);
    return cursor;
  }

  /**
   * Execute a $near or $nearSphere query.
   * Requires a geo index on the field and returns documents sorted by distance.
   */
  private async executeNearQuery(
    geoField: string,
    nearSpec: unknown,
    spherical: boolean,
    remainingFilter: Filter<T>
  ): Promise<T[]> {
    // Verify geo index exists on the field
    const indexType = await this.indexManager.hasGeoIndex(geoField);
    if (!indexType) {
      throw new GeoIndexRequiredError(spherical ? '$nearSphere' : '$near');
    }

    // Use spherical calculations for 2dsphere indexes regardless of operator
    const useSpherical = indexType === '2dsphere' || spherical;

    // Read all documents
    const documents = await this.readDocuments();

    // Apply remaining filter first
    const filtered =
      Object.keys(remainingFilter).length > 0
        ? await this.filterWithTextSupport(documents, remainingFilter)
        : documents;

    // Calculate distances and filter
    const withDistances: Array<{ doc: T; distance: number }> = [];

    for (const doc of filtered) {
      const docValue = getValueByPath(doc, geoField);
      if (docValue === undefined) continue;

      const result = evaluateNear(docValue, nearSpec, useSpherical);
      if (result.matches) {
        withDistances.push({ doc, distance: result.distance });
      }
    }

    // Sort by distance ascending
    withDistances.sort((a, b) => a.distance - b.distance);

    return withDistances.map((item) => item.doc);
  }

  /**
   * Execute an aggregation pipeline on the collection.
   *
   * The aggregation pipeline processes documents through a sequence of stages,
   * each transforming the document stream. Stages are executed in order.
   *
   * Supported stages:
   * - $match: Filter documents using query syntax
   * - $project: Include, exclude, or rename fields
   * - $sort: Order documents by field values
   * - $limit: Limit the number of documents
   * - $skip: Skip the first n documents
   * - $count: Count documents and output a single document
   * - $unwind: Deconstruct array fields into multiple documents
   *
   * @param pipeline - Array of pipeline stages to execute
   * @param options - Aggregation options (reserved for future use)
   * @returns An AggregationCursor for iterating through results
   *
   * @example
   * ```typescript
   * // Filter and sort
   * const results = await collection.aggregate([
   *   { $match: { status: "active" } },
   *   { $sort: { createdAt: -1 } },
   *   { $limit: 10 }
   * ]).toArray();
   *
   * // Project specific fields
   * const names = await collection.aggregate([
   *   { $project: { name: 1, email: 1, _id: 0 } }
   * ]).toArray();
   *
   * // Count documents
   * const countResult = await collection.aggregate([
   *   { $match: { age: { $gte: 18 } } },
   *   { $count: "adultCount" }
   * ]).toArray();
   *
   * // Unwind arrays
   * const unwound = await collection.aggregate([
   *   { $unwind: "$tags" }
   * ]).toArray();
   * ```
   */
  aggregate(pipeline: PipelineStage[], options?: AggregateOptions): AggregationCursor<T> {
    validateOptions('aggregate', options);
    // Create database context for $lookup, $out, and $geoNear stages
    const dbContext: AggregationDbContext = {
      // Prefixes runtime errors the way the server does (MAN-13).
      namespace: `${this.dbName}.${this.name}`,
      getCollection: (name: string, db?: string) => {
        return new MangoCollection(this.dataDir, db ?? this.dbName, name, this.options);
      },
      getGeoIndexes: async () => {
        return this.indexManager.getGeoIndexes();
      },
    };

    // A hint is checked when the cursor first reads, as the server does at planning.
    const hint = options?.hint;
    const load = async () => {
      await this.assertHint(hint);
      return this.readDocuments();
    };
    return new AggregationCursor<T>(load, pipeline, dbContext);
  }

  /**
   * Count the number of documents matching the filter.
   *
   * @param filter - Query filter to match documents (default: empty object matches all)
   * @returns The number of matching documents
   *
   * @example
   * ```typescript
   * // Count all documents
   * const total = await collection.countDocuments();
   *
   * // Count with filter
   * const adultCount = await collection.countDocuments({ age: { $gte: 18 } });
   * ```
   */
  async countDocuments(
    filter: Filter<T> = {},
    options: CountDocumentsOptions = {}
  ): Promise<number> {
    validateOptions('countDocuments', options);
    // The server runs [$match, $skip, $limit, $group]: the filter is parsed first (it beats a
    // bad skip, limit or hint), then skip and limit are checked as the pipeline checks them,
    // before the hint is planned.
    prepareFilter(filter);
    const { skip, limit } = countWindow(options);
    await this.assertHint(options.hint);

    // Matches the skip drops, then the limit caps; a count past skip + limit is not needed.
    const wanted = (skip ?? 0) + (limit ?? Infinity);
    let matches = 0;
    if (hasTextSearch(filter)) {
      const documents = await this.readDocuments();
      matches = (await this.filterWithTextSupport(documents, filter)).length;
    } else {
      for await (const _doc of this.streamMatching(filter)) {
        if (++matches >= wanted) break;
      }
    }
    return Math.min(Math.max(matches - (skip ?? 0), 0), limit ?? Infinity);
  }

  // ==================== Delete Operations ====================

  /**
   * Delete a single document matching the filter.
   *
   * Deletes the first document that matches the filter criteria.
   * If no document matches, no operation is performed.
   *
   * @param filter - Query filter to match the document to delete
   * @returns Result containing the count of deleted documents (0 or 1)
   *
   * @example
   * ```typescript
   * // Delete by field value
   * const result = await collection.deleteOne({ name: 'John' });
   * console.log(result.deletedCount); // 1 if deleted, 0 if not found
   *
   * // Delete by _id
   * await collection.deleteOne({ _id: new ObjectId('...') });
   * ```
   */
  async deleteOne(filter: Filter<T>, options: DeleteOptions = {}): Promise<DeleteResult> {
    validateOptions('deleteOne', options);
    this.prepareWriteFilter(filter);
    await this.assertWriteHint(options.hint);
    return withLocks([this.lockKey], async () => {
      const documents = await this.readDocuments();
      let deletedCount = 0;

      const remaining: T[] = [];
      let deleted = false;

      for (const doc of documents) {
        if (!deleted && matchesFilter(doc, filter)) {
          deleted = true;
          deletedCount = 1;
        } else {
          remaining.push(doc);
        }
      }

      await this.writeDocuments(remaining);

      return {
        acknowledged: true,
        deletedCount,
      };
    });
  }

  /**
   * Delete all documents matching the filter.
   *
   * Deletes all documents that match the filter criteria.
   * If no documents match, no operation is performed.
   *
   * @param filter - Query filter to match documents to delete
   * @returns Result containing the count of deleted documents
   *
   * @example
   * ```typescript
   * // Delete all matching documents
   * const result = await collection.deleteMany({ age: { $lt: 18 } });
   * console.log(result.deletedCount); // Number of deleted documents
   *
   * // Delete all documents
   * await collection.deleteMany({});
   * ```
   */
  async deleteMany(filter: Filter<T>, options: DeleteOptions = {}): Promise<DeleteResult> {
    validateOptions('deleteMany', options);
    this.prepareWriteFilter(filter);
    await this.assertWriteHint(options.hint);
    return withLocks([this.lockKey], async () => {
      const documents = await this.readDocuments();
      const remaining: T[] = [];
      const deletedDocs: T[] = [];

      for (const doc of documents) {
        if (matchesFilter(doc, filter)) {
          deletedDocs.push(doc);
        } else {
          remaining.push(doc);
        }
      }

      await this.writeDocuments(remaining);

      return {
        acknowledged: true,
        deletedCount: deletedDocs.length,
      };
    });
  }

  // ==================== Update Operations ====================

  /**
   * The one update entry point: updateOne, updateMany and findOneAndUpdate (and so
   * bulk writes, which call the verbs) all run it, so an option or an operator form
   * is honoured by all of them or by none. The verb keeps only what is its own: how
   * the result is shaped and how its errors are reported, and the command's own parse
   * (`prepareUpdate`), which it makes ahead of the hint check.
   */
  private async runUpdate(
    filter: Filter<T>,
    update: UpdateDocument,
    options: UpdateCoreOptions
  ): Promise<UpdateRun<T>> {
    return withLocks([this.lockKey], () => this.updateLocked(filter, update, options));
  }

  /**
   * Match, apply and write, under the file lock. Picks the documents (all matches,
   * or the first one in `sort` order for `limitOne`), applies the update to each with
   * its `arrayFilters` and its matched array index, checks `_id` and unique
   * constraints, and writes once. Throws the bare error; the caller names the command.
   */
  private async updateLocked(
    filter: Filter<T>,
    update: UpdateDocument,
    options: UpdateCoreOptions
  ): Promise<UpdateRun<T>> {
    const documents = await this.readDocuments();

    // A filter the server rejects is rejected with its own message, not the plan
    // executor's, so matching is outside the try below.
    let targets: T[] = [];
    for (const doc of documents) {
      if (!matchesFilter(doc, filter)) continue;
      targets.push(doc);
      if (options.limitOne && !options.sort) break;
    }
    if (options.sort) targets = this.sortDocuments(targets, options.sort);
    if (options.limitOne) targets = targets.slice(0, 1);

    const run: UpdateRun<T> = {
      matchedCount: targets.length,
      modifiedCount: 0,
      upserted: null,
      first: null,
    };
    if (targets.length === 0 && !options.upsert) return run;

    const replacements = new Map<T, T>();
    const modifiedDocs: T[] = [];
    let upserted: T | null = null;
    try {
      // A pipeline runs once over every target (one `$$NOW` for the call); operators run per document.
      const outputs = isPipelineUpdate(update) ? await runUpdatePipeline(update, targets) : null;
      for (const [i, doc] of targets.entries()) {
        let updatedDoc: T;
        let changed: boolean;
        if (outputs) {
          const settled = settlePipelineOutput(doc, outputs[i]);
          updatedDoc = settled.doc as T;
          changed = settled.changed;
        } else {
          updatedDoc = applyUpdateOperators(doc, update as UpdateOperators, {
            arrayFilters: options.arrayFilters,
            matchedArrayIndex: () => matchedArrayIndex(doc, filter),
          });
          assertIdUnchangedByUpdate(doc, updatedDoc);
          changed = !documentsEqual(doc, updatedDoc);
        }
        if (changed) {
          replacements.set(doc, updatedDoc);
          modifiedDocs.push(updatedDoc);
        }
        run.first ??= { before: doc, after: changed ? updatedDoc : doc };
      }

      if (targets.length === 0) {
        upserted = await this.buildUpsertDocument(filter, update, options.arrayFilters);
        modifiedDocs.push(upserted);
      }

      if (modifiedDocs.length > 0) {
        await this.indexManager.checkUniqueConstraints(
          modifiedDocs,
          documents.filter((doc) => !replacements.has(doc))
        );
      }
    } catch (error) {
      throw planExecutorError(error, options.command);
    }

    if (upserted) {
      // An upsert inserts only when nothing matched, so it is the only change: append it.
      await this.appendOrRewrite([upserted], documents);
    } else {
      await this.writeDocuments(documents.map((doc) => replacements.get(doc) ?? doc));
    }

    run.modifiedCount = replacements.size;
    run.upserted = upserted;
    return run;
  }

  /**
   * The document an upsert inserts: the filter's equality fields, then `$setOnInsert`,
   * then the update's operators, with an `_id` of its own if none of those gave one.
   */
  private async buildUpsertDocument(
    filter: Filter<T>,
    update: UpdateDocument,
    arrayFilters: ArrayFilter[] | undefined
  ): Promise<T> {
    const baseDoc = createDocumentFromFilter(filter);

    // A pipeline starts from the filter's equality fields, like an operator update;
    // there is no $setOnInsert in it.
    if (isPipelineUpdate(update)) {
      const [output] = await runUpdatePipeline(update, [baseDoc]);
      return this.withGeneratedId(settlePipelineOutput(baseDoc, output).doc as T);
    }

    // Apply $setOnInsert fields - only during upsert insert
    if (update.$setOnInsert) {
      for (const [path, value] of Object.entries(update.$setOnInsert)) {
        setValueByPath(baseDoc as Record<string, unknown>, path, value);
      }
    }

    return this.withGeneratedId(applyUpdateOperators(baseDoc, update, { arrayFilters }));
  }

  private async performUpdate(
    filter: Filter<T>,
    update: UpdateDocument,
    options: UpdateOptions,
    limitOne: boolean
  ): Promise<UpdateResult> {
    validateOptions(limitOne ? 'updateOne' : 'updateMany', options);
    // Errors in the update document itself are raised even if nothing matches.
    this.prepareUpdate(filter, update, {
      arrayFilters: options.arrayFilters,
      command: 'update',
    });
    await this.assertWriteHint(options.hint, options.upsert);
    const run = await this.runUpdate(filter, update, {
      arrayFilters: options.arrayFilters,
      upsert: options.upsert,
      limitOne,
      command: 'update',
    });
    return {
      acknowledged: true,
      matchedCount: run.matchedCount,
      modifiedCount: run.modifiedCount,
      upsertedCount: run.upserted ? 1 : 0,
      upsertedId: run.upserted ? (run.upserted as unknown as { _id: ObjectId })._id : null,
    };
  }

  /**
   * Update a single document matching the filter.
   *
   * Updates the first document that matches the filter using update operators.
   * Supports MongoDB update operators like $set, $inc, $push, etc.
   * Shares one match-apply-write core with updateMany and findOneAndUpdate.
   *
   * @param filter - Query filter to match the document to update
   * @param update - Update operations to apply (must use update operators)
   * @param options - Update options: upsert, arrayFilters (for `$[<id>]` paths) and hint
   * @returns Result containing matched, modified, and upserted counts
   * @throws DuplicateKeyError if upsert violates a unique constraint
   *
   * @example
   * ```typescript
   * // Update with $set
   * const result = await collection.updateOne(
   *   { name: 'John' },
   *   { $set: { age: 31 } }
   * );
   * console.log(result.modifiedCount); // 1 if modified
   *
   * // Update with upsert
   * await collection.updateOne(
   *   { email: 'john@example.com' },
   *   { $set: { name: 'John', age: 30 } },
   *   { upsert: true }
   * );
   *
   * // Multiple operators
   * await collection.updateOne(
   *   { _id: userId },
   *   { $set: { lastLogin: new Date() }, $inc: { loginCount: 1 } }
   * );
   * ```
   */
  async updateOne(
    filter: Filter<T>,
    update: UpdateDocument,
    options: UpdateOptions = {}
  ): Promise<UpdateResult> {
    try {
      return await this.performUpdate(filter, update, options, true);
    } catch (error) {
      throw asWriteError(error);
    }
  }

  /**
   * Update all documents matching the filter.
   *
   * Updates all documents that match the filter using update operators.
   * Supports MongoDB update operators like $set, $inc, $push, etc.
   * Shares one match-apply-write core with updateOne and findOneAndUpdate.
   *
   * @param filter - Query filter to match documents to update
   * @param update - Update operations to apply (must use update operators)
   * @param options - Update options: upsert, arrayFilters (for `$[<id>]` paths) and hint
   * @returns Result containing matched, modified, and upserted counts
   * @throws DuplicateKeyError if upsert violates a unique constraint
   *
   * @example
   * ```typescript
   * // Update multiple documents
   * const result = await collection.updateMany(
   *   { status: 'pending' },
   *   { $set: { status: 'active' } }
   * );
   * console.log(result.modifiedCount); // Number of modified documents
   *
   * // Increment all matching documents
   * await collection.updateMany(
   *   { active: true },
   *   { $inc: { points: 10 } }
   * );
   * ```
   */
  async updateMany(
    filter: Filter<T>,
    update: UpdateDocument,
    options: UpdateOptions = {}
  ): Promise<UpdateResult> {
    try {
      return await this.performUpdate(filter, update, options, false);
    } catch (error) {
      throw asWriteError(error);
    }
  }

  /**
   * Replace a single document matching the filter.
   *
   * Finds the first document matching the filter and replaces it entirely with
   * the replacement document. The _id field is preserved from the original document.
   *
   * @param filter - Query filter to match the document
   * @param replacement - Replacement document (must not contain update operators)
   * @param options - Options including upsert
   * @returns Result containing matchedCount, modifiedCount, and optionally upsertedId
   * @throws Error if replacement contains update operators
   * @throws DuplicateKeyError if replacement or upsert violates a unique constraint
   *
   * @example
   * ```typescript
   * // Replace a document
   * const result = await collection.replaceOne(
   *   { name: 'John' },
   *   { name: 'John Doe', age: 31, email: 'john@example.com' }
   * );
   *
   * // Replace with upsert
   * const result = await collection.replaceOne(
   *   { name: 'New User' },
   *   { name: 'New User', age: 25 },
   *   { upsert: true }
   * );
   * ```
   */
  async replaceOne(
    filter: Filter<T>,
    replacement: T,
    options: ReplaceOptions = {}
  ): Promise<UpdateResult> {
    validateOptions('replaceOne', options);
    validateReplacement(replacement);

    try {
      return await this.performReplace(filter, replacement, options);
    } catch (error) {
      throw asWriteError(error);
    }
  }

  private async performReplace(
    filter: Filter<T>,
    replacement: T,
    options: ReplaceOptions
  ): Promise<UpdateResult> {
    prepareFilter(filter);
    await this.assertWriteHint(options.hint, options.upsert);
    return withLocks([this.lockKey], () => this.replaceLocked(filter, replacement, options));
  }

  /**
   * The body of `replaceOne`. The caller holds this file's lock; `documents`,
   * when given, is the collection as it read it under that hold.
   */
  private async replaceLocked(
    filter: Filter<T>,
    replacement: T,
    options: { upsert?: boolean },
    documents?: T[]
  ): Promise<UpdateResult> {
    documents ??= await this.readDocuments();
    const matches = documents.filter((doc) => matchesFilter(doc, filter));

    if (matches.length === 0) {
      if (options.upsert) {
        let newDoc: T;
        try {
          newDoc = replaceUpsertDocument(filter, replacement);
          await this.indexManager.checkUniqueConstraints([newDoc], documents);
        } catch (error) {
          throw planExecutorError(error, 'update');
        }
        await this.appendOrRewrite([newDoc], documents);

        return {
          acknowledged: true,
          matchedCount: 0,
          modifiedCount: 0,
          upsertedCount: 1,
          upsertedId: (newDoc as unknown as { _id: ObjectId })._id,
        };
      }
      return {
        acknowledged: true,
        matchedCount: 0,
        modifiedCount: 0,
        upsertedCount: 0,
        upsertedId: null,
      };
    }

    const docToReplace = matches[0];
    const originalId = (docToReplace as { _id?: unknown })._id;
    try {
      checkReplacementFields(replacement);
      assertIdUnchangedByReplacement(originalId, replacement);
    } catch (error) {
      throw planExecutorError(error, 'update');
    }
    const newDoc = { ...replacement } as T;
    if (originalId !== undefined) {
      (newDoc as Record<string, unknown>)._id = originalId;
    }

    // Convert _id to string for unique constraint check
    // Use explicit undefined check to handle falsy _id values like 0 or ""
    const getIdString = (id: unknown): string => {
      if (id === undefined) return '';
      return isObjectIdLike(id) ? id.toHexString() : String(id);
    };
    const idString = getIdString(originalId);

    try {
      await this.indexManager.checkUniqueConstraints(
        [newDoc],
        documents,
        originalId !== undefined ? new Set([idString]) : new Set()
      );
    } catch (error) {
      throw planExecutorError(error, 'update');
    }

    const idx = documents.findIndex((doc) => {
      const id = (doc as { _id?: unknown })._id;
      return idsEqual(id, originalId);
    });

    if (idx !== -1) {
      documents[idx] = newDoc;
    }

    await this.writeDocuments(documents);

    return {
      acknowledged: true,
      matchedCount: 1,
      modifiedCount: 1,
      upsertedCount: 0,
      upsertedId: null,
    };
  }

  /**
   * @internal The step `$merge` makes for one source document: under one hold
   * of this file's lock, find the document matching `filter`, ask `decide`
   * what to do with it, and apply that. A write that lands between the check
   * and the write (an `$inc` from another handle) cannot be overwritten.
   *
   * `decide` runs while the lock is held, so it must work in memory only: it
   * must not call any operation on this collection, or on another handle of
   * this file (locks are not re-entrant, so it would wait for itself). It may
   * throw (`whenMatched: 'fail'`, `whenNotMatched: 'fail'`); nothing is
   * written then. The write itself is `replaceOne` / `insertOne`'s own code,
   * so unique-index errors, `_id` handling and error shapes are theirs.
   */
  async _mergeOne(
    filter: Filter<T>,
    decide: (existing: T | null) => MergeDecision<T> | Promise<MergeDecision<T>>
  ): Promise<void> {
    return withLocks([this.lockKey], async () => {
      const documents = await this.readDocuments();
      const existing = documents.find((doc) => matchesFilter(doc, filter)) ?? null;
      const decision = await decide(existing);
      try {
        if (decision.action === 'replace') {
          await this.replaceLocked(filter, decision.doc, {}, documents);
        } else if (decision.action === 'insert') {
          await this.insertOneLocked(decision.doc, documents);
        }
      } catch (error) {
        throw asWriteError(error);
      }
    });
  }

  /**
   * @internal Make `docs` the whole collection in one step (`$out`). Under
   * the lock, the documents get the checks `insertMany` makes on an empty
   * collection (`_id` assigned, duplicate `_id`, unique indexes), then one
   * `writeDocuments` writes a temp file and renames it over the data file. A
   * reader sees the old collection or the new one, never an empty one, and a
   * failed check leaves the old documents as they were. The index file is not
   * touched, so indexes survive.
   */
  async _replaceAll(docs: T[]): Promise<void> {
    return withLocks([this.lockKey], async () => {
      const docsWithIds = docs.map((doc) => this.withGeneratedId(doc));
      const errors = await this.indexManager.collectWriteErrors(docsWithIds, [], new Set(), true);
      if (errors.length > 0) {
        throw errors[0].error;
      }
      await this.writeDocuments(docsWithIds);
    });
  }

  // ==================== FindOneAnd* Operations ====================

  /**
   * Find a single document and delete it.
   *
   * Finds the first document matching the filter, deletes it, and returns it.
   * Returns null if no document matches. Supports sorting to control which
   * document is selected when multiple match.
   *
   * @param filter - Query filter to match the document
   * @param options - Options including sort and projection
   * @returns The deleted document or null if not found
   * @throws Error if the document doesn't have an _id field
   *
   * @example
   * ```typescript
   * // Delete and return document
   * const deletedUser = await collection.findOneAndDelete({ name: 'John' });
   *
   * // Delete with sorting (deletes the oldest)
   * const oldest = await collection.findOneAndDelete(
   *   { status: 'inactive' },
   *   { sort: { createdAt: 1 } }
   * );
   *
   * // Delete with projection
   * const user = await collection.findOneAndDelete(
   *   { _id: userId },
   *   { projection: { name: 1, email: 1 } }
   * );
   * ```
   */
  async findOneAndDelete(
    filter: Filter<T>,
    options: FindOneAndDeleteOptions = {}
  ): Promise<T | null> {
    validateOptions('findOneAndDelete', options);
    prepareFilter(filter);
    prepareProjection(options.projection);
    await this.assertHint(options.hint);
    return withLocks([this.lockKey], async () => {
      const documents = await this.readDocuments();

      let matches = documents.filter((doc) => matchesFilter(doc, filter));

      if (matches.length === 0) {
        return null;
      }

      if (options.sort) {
        matches = this.sortDocuments(matches, options.sort);
      }

      const docToDelete = matches[0];
      const docId = (docToDelete as { _id?: ObjectId })._id;

      if (!docId) {
        throw new Error('Cannot delete document without _id');
      }

      const remaining = documents.filter((doc) => {
        const id = (doc as { _id?: unknown })._id;
        return !idsEqual(id, docId);
      });

      await this.writeDocuments(remaining);

      if (options.projection) {
        return applyProjection(docToDelete, options.projection);
      }

      return docToDelete;
    });
  }

  /**
   * Find a single document and replace it.
   *
   * Finds the first document matching the filter and replaces it entirely with
   * the replacement document. The _id field is preserved from the original document.
   * By default, returns the original document; use returnDocument: 'after' to return
   * the replacement document.
   *
   * @param filter - Query filter to match the document
   * @param replacement - Replacement document (must not contain update operators)
   * @param options - Options including upsert, sort, projection, and returnDocument
   * @returns The original or replaced document, or null if not found and no upsert
   * @throws Error if replacement contains update operators
   * @throws DuplicateKeyError if replacement or upsert violates a unique constraint
   *
   * @example
   * ```typescript
   * // Replace and return original
   * const original = await collection.findOneAndReplace(
   *   { name: 'John' },
   *   { name: 'John Doe', age: 31, email: 'john@example.com' }
   * );
   *
   * // Replace and return new document
   * const updated = await collection.findOneAndReplace(
   *   { name: 'John' },
   *   { name: 'John Doe', age: 31 },
   *   { returnDocument: 'after' }
   * );
   *
   * // Replace with upsert
   * const result = await collection.findOneAndReplace(
   *   { email: 'jane@example.com' },
   *   { name: 'Jane', email: 'jane@example.com' },
   *   { upsert: true, returnDocument: 'after' }
   * );
   * ```
   */
  async findOneAndReplace(
    filter: Filter<T>,
    replacement: T,
    options: FindOneAndReplaceOptions = {}
  ): Promise<T | null> {
    validateOptions('findOneAndReplace', options);
    validateReplacement(replacement);
    prepareFilter(filter);
    prepareProjection(options.projection);
    await this.assertHint(options.hint, options.upsert);

    return withLocks([this.lockKey], async () => {
      const documents = await this.readDocuments();
      const returnAfter = options.returnDocument === 'after';

      let matches = documents.filter((doc) => matchesFilter(doc, filter));

      if (matches.length === 0) {
        if (options.upsert) {
          let newDoc: T;
          try {
            newDoc = replaceUpsertDocument(filter, replacement);
            await this.indexManager.checkUniqueConstraints([newDoc], documents);
          } catch (error) {
            throw planExecutorError(error, 'findAndModify');
          }

          await this.appendOrRewrite([newDoc], documents);

          if (returnAfter) {
            // Clone so the result is driver-shaped (Buffer -> Binary) and
            // does not alias the caller's input or the stored document.
            const out = cloneDocument(newDoc);
            return options.projection ? applyProjection(out, options.projection) : out;
          }
          return null;
        }
        return null;
      }

      if (options.sort) {
        matches = this.sortDocuments(matches, options.sort);
      }

      const docToReplace = matches[0];
      const originalId = (docToReplace as { _id?: ObjectId })._id;
      try {
        checkReplacementFields(replacement);
        assertIdUnchangedByReplacement(originalId, replacement);
      } catch (error) {
        throw planExecutorError(error, 'findAndModify');
      }

      const newDoc = { ...replacement } as T;
      if (originalId) {
        (newDoc as Record<string, unknown>)._id = originalId;
      }

      const updatedDocuments: T[] = [];
      const unchangedDocs: T[] = [];
      let replaced = false;

      for (const doc of documents) {
        const id = (doc as { _id?: unknown })._id;
        if (!replaced && idsEqual(id, originalId)) {
          updatedDocuments.push(newDoc);
          replaced = true;
        } else {
          updatedDocuments.push(doc);
          unchangedDocs.push(doc);
        }
      }

      try {
        await this.indexManager.checkUniqueConstraints([newDoc], unchangedDocs);
      } catch (error) {
        throw planExecutorError(error, 'findAndModify');
      }

      await this.writeDocuments(updatedDocuments);

      const resultDoc = cloneDocument(returnAfter ? newDoc : docToReplace);
      if (options.projection) {
        return applyProjection(resultDoc, options.projection);
      }

      return resultDoc;
    });
  }

  /**
   * Find a single document and update it.
   *
   * Finds the first document matching the filter and updates it using update operators.
   * By default, returns the original document; use returnDocument: 'after' to return
   * the updated document. Supports sorting to control which document is selected.
   * Shares one match-apply-write core with updateOne and updateMany, so arrayFilters and
   * the positional `$` operator behave identically.
   *
   * @param filter - Query filter to match the document
   * @param update - Update operations to apply (must use update operators)
   * @param options - Options including upsert, arrayFilters, hint, sort, projection, and returnDocument
   * @returns The original or updated document, or null if not found and no upsert
   * @throws DuplicateKeyError if update or upsert violates a unique constraint
   *
   * @example
   * ```typescript
   * // Update and return original
   * const original = await collection.findOneAndUpdate(
   *   { name: 'John' },
   *   { $set: { age: 31 } }
   * );
   *
   * // Update and return new document
   * const updated = await collection.findOneAndUpdate(
   *   { name: 'John' },
   *   { $inc: { loginCount: 1 }, $set: { lastLogin: new Date() } },
   *   { returnDocument: 'after' }
   * );
   *
   * // Update with upsert
   * const result = await collection.findOneAndUpdate(
   *   { email: 'john@example.com' },
   *   { $set: { name: 'John', lastLogin: new Date() } },
   *   { upsert: true, returnDocument: 'after' }
   * );
   *
   * // Update with sorting (updates the newest)
   * const newest = await collection.findOneAndUpdate(
   *   { status: 'pending' },
   *   { $set: { status: 'processing' } },
   *   { sort: { createdAt: -1 }, returnDocument: 'after' }
   * );
   * ```
   */
  async findOneAndUpdate(
    filter: Filter<T>,
    update: UpdateDocument,
    options: FindOneAndUpdateOptions = {}
  ): Promise<T | null> {
    validateOptions('findOneAndUpdate', options);
    this.prepareUpdate(filter, update, {
      arrayFilters: options.arrayFilters,
      command: 'findAndModify',
    });
    prepareProjection(options.projection);
    await this.assertHint(options.hint, options.upsert);
    const run = await this.runUpdate(filter, update, {
      arrayFilters: options.arrayFilters,
      upsert: options.upsert,
      sort: options.sort,
      limitOne: true,
      command: 'findAndModify',
    });

    // A document found is returned before or after the update; an upsert has no
    // "before", and the document it inserted is returned only for 'after'.
    const found = run.first
      ? options.returnDocument === 'after'
        ? run.first.after
        : run.first.before
      : options.returnDocument === 'after'
        ? run.upserted
        : null;
    if (!found) return null;

    // Clone so the result is driver-shaped (Buffer -> Binary) and does not alias
    // the caller's input or the stored document.
    const out = cloneDocument(found);
    return options.projection ? applyProjection(out, options.projection) : out;
  }

  // ==================== Bulk Write ====================

  /**
   * Execute multiple write operations in bulk.
   *
   * Performs multiple insert, update, replace, and delete operations in a single call.
   * By default, operations are executed in order and stop on the first error (ordered: true).
   * Set ordered: false to execute all operations regardless of errors.
   *
   * Supported operations:
   * - insertOne: Insert a single document
   * - updateOne: Update a single document
   * - updateMany: Update multiple documents
   * - replaceOne: Replace a single document
   * - deleteOne: Delete a single document
   * - deleteMany: Delete multiple documents
   *
   * @param operations - Array of write operations to execute
   * @param options - Bulk write options, including ordered flag (default: true)
   * @returns Result containing counts for all operations and any upserted IDs
   * @throws Error if ordered is true and any operation fails
   * @throws Error with writeErrors property if ordered is false and any operations fail
   * @throws DuplicateKeyError if any operation violates a unique constraint
   *
   * @example
   * ```typescript
   * // Ordered bulk write (stops on first error)
   * const result = await collection.bulkWrite([
   *   { insertOne: { document: { name: 'John', age: 30 } } },
   *   { updateOne: { filter: { name: 'Jane' }, update: { $set: { age: 26 } } } },
   *   { deleteOne: { filter: { status: 'inactive' } } }
   * ]);
   * console.log(result.insertedCount); // 1
   * console.log(result.modifiedCount); // 1
   * console.log(result.deletedCount); // 1
   *
   * // Unordered bulk write (attempts all operations)
   * const result = await collection.bulkWrite([
   *   { insertOne: { document: { name: 'Alice' } } },
   *   { insertOne: { document: { name: 'Bob' } } },
   *   { updateMany: { filter: { active: false }, update: { $set: { archived: true } } } }
   * ], { ordered: false });
   *
   * // With upserts
   * const result = await collection.bulkWrite([
   *   { updateOne: {
   *       filter: { email: 'john@example.com' },
   *       update: { $set: { name: 'John', lastSeen: new Date() } },
   *       upsert: true
   *     }
   *   }
   * ]);
   * if (result.upsertedCount > 0) {
   *   console.log('Upserted IDs:', result.upsertedIds);
   * }
   * ```
   */
  async bulkWrite(
    operations: BulkWriteOperation<T>[],
    options: BulkWriteOptions = {}
  ): Promise<BulkWriteResult> {
    // Every option of the call and of each operation is checked before anything runs:
    // a refused option writes nothing, and is not a write error of the bulk result.
    validateOptions('bulkWrite', options);
    for (const op of operations) {
      const kind = bulkOperationKind(op);
      validateOptions(
        `bulkWrite.${kind}`,
        (op as unknown as Record<string, unknown>)[kind],
        `bulkWrite ${kind}`
      );
    }
    const ordered = options.ordered !== false;

    const result: BulkWriteResult = {
      acknowledged: true,
      insertedCount: 0,
      matchedCount: 0,
      modifiedCount: 0,
      deletedCount: 0,
      upsertedCount: 0,
      insertedIds: {},
      upsertedIds: {},
    };

    const errors: BulkWriteErrorEntry[] = [];

    // The driver checks every update before it sends any operation.
    for (const op of operations) {
      for (const update of [op.updateOne?.update, op.updateMany?.update]) {
        if (isPipelineUpdate(update)) assertDriverAcceptsPipeline(update);
      }
    }

    for (let i = 0; i < operations.length; i++) {
      const op = operations[i];

      try {
        if (op.insertOne) {
          const insertResult = await this.insertOne(op.insertOne.document);
          result.insertedCount++;
          result.insertedIds[i] = insertResult.insertedId;
        } else if (op.updateOne) {
          const updateResult = await this.updateOne(op.updateOne.filter, op.updateOne.update, {
            upsert: op.updateOne.upsert,
            arrayFilters: op.updateOne.arrayFilters,
            hint: op.updateOne.hint,
          });
          result.matchedCount += updateResult.matchedCount;
          result.modifiedCount += updateResult.modifiedCount;
          if (updateResult.upsertedId) {
            result.upsertedCount++;
            result.upsertedIds[i] = updateResult.upsertedId;
          }
        } else if (op.updateMany) {
          const updateResult = await this.updateMany(op.updateMany.filter, op.updateMany.update, {
            upsert: op.updateMany.upsert,
            arrayFilters: op.updateMany.arrayFilters,
            hint: op.updateMany.hint,
          });
          result.matchedCount += updateResult.matchedCount;
          result.modifiedCount += updateResult.modifiedCount;
          if (updateResult.upsertedId) {
            result.upsertedCount++;
            result.upsertedIds[i] = updateResult.upsertedId;
          }
        } else if (op.deleteOne) {
          const deleteResult = await this.deleteOne(op.deleteOne.filter, {
            hint: op.deleteOne.hint,
          });
          result.deletedCount += deleteResult.deletedCount;
        } else if (op.deleteMany) {
          const deleteResult = await this.deleteMany(op.deleteMany.filter, {
            hint: op.deleteMany.hint,
          });
          result.deletedCount += deleteResult.deletedCount;
        } else if (op.replaceOne) {
          const replaceResult = await this.replaceOne(
            op.replaceOne.filter,
            op.replaceOne.replacement,
            { upsert: op.replaceOne.upsert, hint: op.replaceOne.hint }
          );
          result.matchedCount += replaceResult.matchedCount;
          result.modifiedCount += replaceResult.modifiedCount;
          if (replaceResult.upsertedId) {
            result.upsertedCount++;
            result.upsertedIds[i] = replaceResult.upsertedId;
          }
        }
      } catch (error) {
        // Server failures become write errors of a MongoBulkWriteError, as
        // with the driver; anything else (driver-side checks) is thrown as is.
        // MangoDB's own refusal of an option is not a server failure either.
        if (!(error instanceof MongoServerError) || error instanceof UnsupportedOptionError) {
          throw error;
        }
        // A pipeline the server cannot parse fails the command, not the operation.
        if (isCommandLevelUpdateError(error)) throw new MongoBulkWriteError([], result, error);
        errors.push({ index: i, code: error.code, errmsg: error.message, op: bulkOpDocument(op) });
        if (ordered) break;
      }
    }

    if (errors.length > 0) {
      throw new MongoBulkWriteError(errors, result);
    }

    return result;
  }

  // ==================== Administrative Operations ====================

  /**
   * Get an estimated count of documents in the collection.
   *
   * This method returns the count of documents without taking a query filter.
   * It's faster than countDocuments() because it can use collection metadata.
   * For MangoDB, it reads the document count from the file.
   *
   * @returns The estimated number of documents in the collection
   *
   * @example
   * ```typescript
   * const count = await collection.estimatedDocumentCount();
   * console.log(`Approximately ${count} documents`);
   * ```
   */
  async estimatedDocumentCount(options?: NoEffectOptions): Promise<number> {
    validateOptions('estimatedDocumentCount', options);
    return this.countStored();
  }

  /** How many documents the file holds, counted without keeping any of them. */
  private async countStored(): Promise<number> {
    try {
      const count = await countStoredDocuments(this.filePath);
      this.noteSize(count, true);
      return count;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        return 0;
      }
      throw error;
    }
  }

  /**
   * Get distinct values for a specified field.
   *
   * Returns an array of distinct values for the given field across all documents
   * that match the optional filter. If a field value is an array, each element
   * is treated as a separate value.
   *
   * @param field - The field name to get distinct values for (supports dot notation)
   * @param filter - Optional query filter to limit the documents considered
   * @returns An array of distinct values
   *
   * @example
   * ```typescript
   * // Get all distinct categories
   * const categories = await collection.distinct('category');
   *
   * // Get distinct categories for active items only
   * const activeCategories = await collection.distinct('category', { active: true });
   *
   * // Array field - each element is distinct
   * // Given: [{ tags: ['a', 'b'] }, { tags: ['b', 'c'] }]
   * const tags = await collection.distinct('tags');
   * // Returns: ['a', 'b', 'c']
   * ```
   */
  async distinct(
    field: string,
    filter: Filter<T> = {},
    options: DistinctOptions = {}
  ): Promise<unknown[]> {
    validateOptions('distinct', options);
    prepareFilter(filter);
    await this.assertHint(options.hint);
    const filtered: AsyncIterable<T> | T[] = hasTextSearch(filter)
      ? await this.filterWithTextSupport(await this.readDocuments(), filter)
      : this.streamMatching(filter);

    const seen = new Set<string>();
    const values: unknown[] = [];

    for await (const doc of filtered) {
      const value = getValueByPath(doc, field);

      // Skip undefined (missing field)
      if (value === undefined) {
        continue;
      }

      // If value is an array, add each element separately
      if (Array.isArray(value)) {
        for (const elem of value) {
          const key = valueKey(elem);
          if (!seen.has(key)) {
            seen.add(key);
            values.push(elem);
          }
        }
      } else {
        const key = valueKey(value);
        if (!seen.has(key)) {
          seen.add(key);
          values.push(value);
        }
      }
    }

    return values;
  }

  /**
   * Drop (delete) the collection.
   *
   * Permanently removes the collection and all its indexes from the database.
   * Returns true regardless of whether the collection existed.
   *
   * @returns true (always)
   *
   * @example
   * ```typescript
   * // Drop the collection
   * const dropped = await collection.drop();
   * console.log(dropped); // true
   *
   * // Collection is now empty
   * const docs = await collection.find({}).toArray();
   * console.log(docs); // []
   * ```
   */
  async drop(): Promise<boolean> {
    return withLocks([this.lockKey], async () => {
      discardKeyState(this.lockKey);
      forgetClean(this.lockKey);
      // Delete data file
      try {
        await unlink(this.filePath);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
          throw error;
        }
      }

      // Delete index file
      try {
        await unlink(this.indexFilePath);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
          throw error;
        }
      }

      // Reset index manager
      await this.indexManager.reset();

      return true;
    });
  }

  /**
   * Get statistics about the collection.
   *
   * Returns information about document count, size, and indexes.
   *
   * @returns Collection statistics object
   *
   * @example
   * ```typescript
   * const stats = await collection.stats();
   * console.log(`Documents: ${stats.count}`);
   * console.log(`Size: ${stats.size} bytes`);
   * console.log(`Indexes: ${stats.nindexes}`);
   * ```
   */
  async stats(): Promise<CollectionStats> {
    const count = await this.countStored();
    const indexes = await this.indexManager.indexes();

    let dataSize = 0;
    let indexSize = 0;

    try {
      const fileStat = await stat(this.filePath);
      dataSize = fileStat.size;
    } catch {
      // File doesn't exist, size is 0
    }

    try {
      const indexStat = await stat(this.indexFilePath);
      indexSize = indexStat.size;
    } catch {
      // Index file doesn't exist, size is 0
    }

    // Distribute index size roughly among indexes
    const indexSizes: Record<string, number> = {};
    const perIndexSize = indexes.length > 0 ? Math.floor(indexSize / indexes.length) : 0;
    for (const idx of indexes) {
      indexSizes[idx.name] = perIndexSize;
    }

    return {
      ns: this.namespace,
      count,
      size: dataSize,
      storageSize: dataSize,
      totalIndexSize: indexSize,
      indexSizes,
      totalSize: dataSize + indexSize,
      nindexes: indexes.length,
      ok: 1,
    };
  }

  /**
   * Rename the collection.
   *
   * Renames this collection to a new name. By default, fails if the target
   * collection already exists. Use dropTarget: true to overwrite an existing
   * collection.
   *
   * @param newName - The new name for the collection
   * @param options - Options including dropTarget
   * @returns A new Collection instance pointing to the renamed collection
   * @throws NamespaceNotFoundError if this collection doesn't exist (code 26)
   * @throws TargetNamespaceExistsError if target exists and dropTarget is false (code 48)
   * @throws IllegalOperationError if newName is the same as current name
   * @throws InvalidNamespaceError if newName is invalid
   *
   * @example
   * ```typescript
   * // Basic rename
   * const newCollection = await collection.rename('newName');
   *
   * // Rename with overwrite
   * const newCollection = await collection.rename('existingName', { dropTarget: true });
   * ```
   */
  async rename(newName: string, options: RenameOptions = {}): Promise<MangoCollection<T>> {
    // Validate new name (validation doesn't need lock)
    checkRenameTarget(this.dbName, newName);
    if (this.name === newName) {
      throw new IllegalOperationError("Can't rename a collection to itself");
    }

    const newFilePath = fileFor(this.dbDir, newName, 'data');
    const newIndexPath = fileFor(this.dbDir, newName, 'indexes');

    // Both names are held (in sorted order, see the lock registry): a write
    // to the target must not land in the file `dropTarget` is deleting, and a
    // write to the source must not land in the file being moved.
    return withLocks([this.lockKey, fileLockKey(newFilePath)], async () => {
      // Both files change under their names: nothing known of either holds.
      discardKeyState(this.lockKey);
      discardKeyState(fileLockKey(newFilePath));
      forgetClean(this.lockKey);
      forgetClean(fileLockKey(newFilePath));
      // Check source exists
      try {
        await access(this.filePath);
      } catch {
        throw new NamespaceNotFoundError(`Source collection ${this.namespace} does not exist`);
      }

      // Check if target exists
      let targetExists = false;
      try {
        await access(newFilePath);
        targetExists = true;
      } catch {
        // Target doesn't exist, which is fine
      }

      if (targetExists) {
        if (!options.dropTarget) {
          throw new TargetNamespaceExistsError();
        }
        // Drop target
        try {
          await unlink(newFilePath);
        } catch {
          // Ignore errors
        }
        try {
          await unlink(newIndexPath);
        } catch {
          // Ignore errors
        }
      }

      // Rename data file
      await renameFile(this.filePath, newFilePath);

      // Rename index file if it exists
      try {
        await access(this.indexFilePath);
        await renameFile(this.indexFilePath, newIndexPath);
      } catch {
        // Index file doesn't exist, that's okay
      }

      // Return new collection instance
      return new MangoCollection(this.dataDir, this.dbName, newName, this.options);
    });
  }
}
