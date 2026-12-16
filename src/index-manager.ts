/**
 * Index management for MangoDB collections.
 */
import { readFile, writeFile, mkdir, rename as renameFile, unlink } from 'node:fs/promises';
import { dirname } from 'node:path';
import { randomUUID } from 'node:crypto';
import type { Document, IndexKeySpec, IndexInfo, CreateIndexOptions } from './types.ts';
import { getValueByPath, transformValue, valuesEqual } from './document-utils.ts';
import {
  MongoServerError,
  DuplicateKeyError,
  IndexNotFoundError,
  CannotDropIdIndexError,
  InvalidIndexOptionsError,
} from './errors.ts';
import { bsonTypeName, formatBsonDocument } from './bson-format.ts';

import { matchesFilter } from './query-matcher.ts';
import { compareScalarValues } from './utils.ts';
import type { RangeBounds } from './query-analyzer.ts';

/**
 * Result of getGeoIndexInfo() describing a geo index.
 */
export interface GeoIndexInfo {
  field: string;
  type: '2d' | '2dsphere';
  indexName: string;
}

/**
 * In-memory index data structure for query optimization.
 * Stores document references by their _id for efficient lookup.
 */
export interface IndexData {
  /** For equality lookups: Map<serializedKeyValue, Set<documentIdString>> */
  equalityMap: Map<string, Set<string>>;

  /** For range queries: sorted array of { value, docIds } for single-field indexes */
  sortedEntries: Array<{ value: unknown; docIds: Set<string> }>;

  /** The first field in the index (used for range queries) */
  firstField: string;

  /** Reference to the index metadata */
  indexInfo: IndexInfo;
}

/**
 * Default _id index that exists on all collections.
 */
const DEFAULT_ID_INDEX: IndexInfo = { v: 2, key: { _id: 1 }, name: '_id_' };

/**
 * Index options the driver forwards to the server, in the order it accepts
 * them (it drops anything else; `version` is sent as `v`).
 */
const DRIVER_INDEX_OPTIONS = new Set([
  'background',
  'unique',
  'name',
  'partialFilterExpression',
  'sparse',
  'hidden',
  'expireAfterSeconds',
  'storageEngine',
  'collation',
  'version',
  'weights',
  'default_language',
  'language_override',
  'textIndexVersion',
  '2dsphereIndexVersion',
  'bits',
  'min',
  'max',
  'bucketSize',
  'wildcardProjection',
]);

/** Fields the server accepts in an `_id` index specification. */
const ID_INDEX_FIELDS = new Set(['name', 'key', 'v', 'collation', 'background', 'ns']);

type SpecField = [string, unknown];

/**
 * The index specification exactly as the driver sends it: the user's options
 * in their order, then `name` (unless given) and `key`.
 */
function specFields(
  keySpec: IndexKeySpec,
  options: Record<string, unknown>,
  name: string
): SpecField[] {
  const fields: SpecField[] = [];
  for (const [field, value] of Object.entries(options)) {
    if (!DRIVER_INDEX_OPTIONS.has(field) || value === undefined) continue;
    fields.push([field === 'version' ? 'v' : field, value]);
  }
  if (!fields.some(([field]) => field === 'name')) fields.push(['name', name]);
  fields.push(['key', keySpec]);
  return fields;
}

/** Render specification fields as the server prints a document. */
function renderSpec(fields: SpecField[]): string {
  return formatBsonDocument(Object.fromEntries(fields));
}

/** A collation with the server's defaults filled in (ICU 57.1). */
function normalizeCollation(collation: object): Record<string, unknown> {
  return {
    locale: undefined,
    caseLevel: false,
    caseFirst: 'off',
    strength: 3,
    numericOrdering: false,
    alternate: 'non-ignorable',
    maxVariable: 'punct',
    normalization: false,
    backwards: false,
    ...collation,
    version: '57.1',
  };
}

/** The index a createIndex call asks for, as the server would store it. */
function requestedIndex(
  keySpec: IndexKeySpec,
  options: CreateIndexOptions,
  name: string
): Record<string, unknown> {
  const index: Record<string, unknown> = { v: 2, key: keySpec, name };
  for (const [field, value] of Object.entries(options)) {
    if (!DRIVER_INDEX_OPTIONS.has(field) || field === 'name' || value === undefined) continue;
    index[field] = value;
  }
  if (Object.values(keySpec).includes('2dsphere')) index['2dsphereIndexVersion'] = 3;
  return index;
}

/**
 * An index specification in the server's normalized field order (as in
 * index conflict and index build messages): `v`, `unique`, `hidden`, `key`,
 * `name`, the other options, then the full collation.
 */
function normalizedSpec(index: Record<string, unknown> | IndexInfo): string {
  const idx = index as Record<string, unknown>;
  const key = idx.key as IndexKeySpec;
  const isWildcard = Object.keys(key).some((k) => k.endsWith('$**'));
  const fields: SpecField[] = [['v', idx.v ?? 2]];
  if (idx.unique) fields.push(['unique', true]);
  if (idx.hidden) fields.push(['hidden', true]);
  fields.push(['key', key], ['name', idx.name]);
  for (const [field, value] of Object.entries(idx)) {
    if (['v', 'unique', 'hidden', 'key', 'name', 'collation', 'min', 'max'].includes(field)) {
      continue;
    }
    if (value === undefined || value === false) continue;
    // Wildcard indexes are stored sparse by MangoDB; the server does not show it.
    if (field === 'sparse' && isWildcard) continue;
    fields.push([field, value]);
  }
  if (idx.collation) fields.push(['collation', normalizeCollation(idx.collation as object)]);
  return renderSpec(fields);
}

/** Options that make two indexes on the same key different indexes. */
function sameIdentity(existing: IndexInfo, options: CreateIndexOptions): boolean {
  return (
    !!existing.unique === !!options.unique &&
    !!existing.sparse === !!options.sparse &&
    valuesEqual(existing.partialFilterExpression, options.partialFilterExpression) &&
    valuesEqual(
      existing.collation ? normalizeCollation(existing.collation) : undefined,
      options.collation ? normalizeCollation(options.collation) : undefined
    ) &&
    valuesEqual(existing.wildcardProjection, options.wildcardProjection)
  );
}

/** Options that may differ only if the index name differs too. */
function sameNonIdentifying(existing: IndexInfo, options: CreateIndexOptions): boolean {
  return (
    existing.expireAfterSeconds === options.expireAfterSeconds &&
    !!existing.hidden === !!options.hidden
  );
}

/**
 * The dotted path at which a document holds an array along `path`, or null.
 * `{ a: [{ b: 1 }] }` has one at `a` for path `a.b`.
 */
function arrayAlongPath(doc: unknown, path: string): string | null {
  const segments = path.split('.');
  let current: unknown = doc;
  for (let i = 0; i < segments.length; i++) {
    if (current === null || typeof current !== 'object') return null;
    current = (current as Record<string, unknown>)[segments[i]];
    if (Array.isArray(current)) return segments.slice(0, i + 1).join('.');
  }
  return null;
}

/** The server's error for a document with an array in a hashed field. */
function hashedArrayError(path: string): MongoServerError {
  return new MongoServerError(
    `Error: hashed indexes do not currently support array values. Found array at path: ${path}`,
    16766
  );
}

/**
 * IndexManager handles index operations for a MangoDB collection.
 * Stores index metadata in a separate JSON file and manages index creation,
 * deletion, and unique constraint validation.
 */
export class IndexManager {
  private readonly indexFilePath: string;
  private readonly dbName: string;
  private readonly collectionName: string;
  /** Stands in for the server's collection UUID in index build errors. */
  private readonly collectionUUID = randomUUID();

  /** In-memory index data structures for query optimization */
  private indexData: Map<string, IndexData> = new Map();

  /** Whether indexes have been built from documents */
  private indexesBuilt = false;

  /** Promise that resolves when current build completes (null if no build in progress) */
  private buildInProgress: Promise<void> | null = null;

  /**
   * Create an IndexManager for a collection.
   * @param indexFilePath - Path to the index metadata file
   * @param dbName - Database name (for error messages)
   * @param collectionName - Collection name (for error messages)
   */
  constructor(indexFilePath: string, dbName: string, collectionName: string) {
    this.indexFilePath = indexFilePath;
    this.dbName = dbName;
    this.collectionName = collectionName;
  }

  // ==================== Index Data Methods ====================

  /**
   * Check if index data structures have been built.
   */
  isIndexDataBuilt(): boolean {
    return this.indexesBuilt;
  }

  /**
   * Get the document ID as a string for index storage.
   * Returns null if the document has no _id field (undefined or null).
   * Note: Documents with _id: '' (empty string) are valid and will return ''.
   */
  private getDocIdString(doc: Document): string | null {
    const id = (doc as { _id?: unknown })._id;
    if (id === undefined || id === null) {
      return null;
    }
    if (typeof (id as { toHexString?: () => string }).toHexString === 'function') {
      return (id as { toHexString(): string }).toHexString();
    }
    return String(id);
  }

  /**
   * Serialize a key value for use as a map key.
   * Handles ObjectId, Date, and other special types.
   */
  private serializeKeyValue(value: unknown): string {
    if (value === undefined) {
      return JSON.stringify(null);
    }
    if (
      value !== null &&
      typeof (value as { toHexString?: () => string }).toHexString === 'function'
    ) {
      return JSON.stringify({ $oid: (value as { toHexString(): string }).toHexString() });
    }
    if (value instanceof Date) {
      return JSON.stringify({ $date: value.toISOString() });
    }
    // Key through the storage serializer so a Buffer, Uint8Array and Binary
    // (from any bson copy) all key as { $binary: { base64, subType } }.
    return JSON.stringify(transformValue(value, 'serialize'));
  }

  /**
   * Serialize a compound key (multiple fields) for equality map.
   */
  private serializeCompoundKey(keyValues: Record<string, unknown>): string {
    const serialized: Record<string, string> = {};
    for (const [field, value] of Object.entries(keyValues)) {
      serialized[field] = this.serializeKeyValue(value);
    }
    return JSON.stringify(serialized);
  }

  /**
   * Build all index data structures from documents.
   * Called lazily on first query after documents are loaded.
   *
   * @param documents - All documents in the collection
   */
  async buildIndexes<T extends Document>(documents: T[]): Promise<void> {
    // If a build is already in progress, wait for it
    if (this.buildInProgress) {
      await this.buildInProgress;
      return;
    }

    // If already built, nothing to do
    if (this.indexesBuilt) {
      return;
    }

    // Create a promise that will resolve when build completes
    let resolveBuild: () => void;
    this.buildInProgress = new Promise((resolve) => {
      resolveBuild = resolve;
    });

    try {
      const indexes = await this.loadIndexes();
      this.indexData.clear();

      for (const indexInfo of indexes) {
        // Skip special index types (text, geo, hashed) for now
        const indexValues = Object.values(indexInfo.key);
        if (
          indexValues.some((v) => v === 'text' || v === '2d' || v === '2dsphere' || v === 'hashed')
        ) {
          continue;
        }

        // Skip hidden indexes
        if (indexInfo.hidden) {
          continue;
        }

        const indexFields = Object.keys(indexInfo.key);
        const firstField = indexFields[0];
        const isSparse = indexInfo.sparse === true;
        const partialFilter = indexInfo.partialFilterExpression;

        const data: IndexData = {
          equalityMap: new Map(),
          sortedEntries: [],
          firstField,
          indexInfo,
        };

        // Build a temporary map for sorted entries (value -> Set<docId>)
        const sortedMap = new Map<string, { value: unknown; docIds: Set<string> }>();

        for (const doc of documents) {
          const docId = this.getDocIdString(doc);
          if (docId === null) continue;

          // Check sparse index condition
          if (isSparse && !this.shouldIncludeInSparseIndex(doc, indexFields)) {
            continue;
          }

          // Check partial filter condition
          if (partialFilter && !this.matchesPartialFilter(doc, partialFilter)) {
            continue;
          }

          // Extract key values for this document
          const keyValues = this.extractKeyValue(doc, indexInfo.key);

          // Add to equality map (compound key)
          const compoundKey = this.serializeCompoundKey(keyValues);
          if (!data.equalityMap.has(compoundKey)) {
            data.equalityMap.set(compoundKey, new Set());
          }
          data.equalityMap.get(compoundKey)!.add(docId);

          // Add to sorted entries (first field only, for range queries)
          const firstValue = keyValues[firstField];
          const serializedFirst = this.serializeKeyValue(firstValue);
          if (!sortedMap.has(serializedFirst)) {
            sortedMap.set(serializedFirst, { value: firstValue, docIds: new Set() });
          }
          sortedMap.get(serializedFirst)!.docIds.add(docId);
        }

        // Convert sorted map to sorted array
        data.sortedEntries = Array.from(sortedMap.values());
        data.sortedEntries.sort((a, b) => compareScalarValues(a.value, b.value));

        this.indexData.set(indexInfo.name, data);
      }

      this.indexesBuilt = true;
    } finally {
      this.buildInProgress = null;
      resolveBuild!();
    }
  }

  /**
   * Add a document to all indexes.
   * Called after insert operations.
   * Waits for any in-progress build to complete before updating.
   *
   * @param doc - The document that was inserted
   */
  async addToIndexes<T extends Document>(doc: T): Promise<void> {
    // Wait for any in-progress build to complete
    if (this.buildInProgress) {
      await this.buildInProgress;
    }

    // If indexes were never built (no queries yet), skip the update.
    // The document is already in the data file, so the next build will include it.
    if (!this.indexesBuilt) return;

    const docId = this.getDocIdString(doc);
    if (docId === null) return;

    for (const [, data] of this.indexData) {
      const indexInfo = data.indexInfo;
      const indexFields = Object.keys(indexInfo.key);
      const isSparse = indexInfo.sparse === true;
      const partialFilter = indexInfo.partialFilterExpression;

      // Check sparse index condition
      if (isSparse && !this.shouldIncludeInSparseIndex(doc, indexFields)) {
        continue;
      }

      // Check partial filter condition
      if (partialFilter && !this.matchesPartialFilter(doc, partialFilter)) {
        continue;
      }

      // Extract key values
      const keyValues = this.extractKeyValue(doc, indexInfo.key);

      // Add to equality map
      const compoundKey = this.serializeCompoundKey(keyValues);
      if (!data.equalityMap.has(compoundKey)) {
        data.equalityMap.set(compoundKey, new Set());
      }
      data.equalityMap.get(compoundKey)!.add(docId);

      // Add to sorted entries using binary search
      const firstValue = keyValues[data.firstField];
      const insertIdx = this.findInsertPosition(data.sortedEntries, firstValue);

      // Check if there's an existing entry at or before this position with the same value
      if (
        insertIdx < data.sortedEntries.length &&
        compareScalarValues(data.sortedEntries[insertIdx].value, firstValue) === 0
      ) {
        // Add to existing entry
        data.sortedEntries[insertIdx].docIds.add(docId);
      } else {
        // Insert new entry at sorted position
        const newEntry = { value: firstValue, docIds: new Set([docId]) };
        data.sortedEntries.splice(insertIdx, 0, newEntry);
      }
    }
  }

  /**
   * Remove a document from all indexes.
   * Called after delete operations.
   * Waits for any in-progress build to complete before updating.
   *
   * @param doc - The document that was deleted
   */
  async removeFromIndexes<T extends Document>(doc: T): Promise<void> {
    // Wait for any in-progress build to complete
    if (this.buildInProgress) {
      await this.buildInProgress;
    }

    // If indexes were never built, skip the update
    if (!this.indexesBuilt) return;

    const docId = this.getDocIdString(doc);
    if (docId === null) return;

    for (const [, data] of this.indexData) {
      const indexInfo = data.indexInfo;

      // Extract key values
      const keyValues = this.extractKeyValue(doc, indexInfo.key);

      // Remove from equality map
      const compoundKey = this.serializeCompoundKey(keyValues);
      const docIds = data.equalityMap.get(compoundKey);
      if (docIds) {
        docIds.delete(docId);
        if (docIds.size === 0) {
          data.equalityMap.delete(compoundKey);
        }
      }

      // Remove from sorted entries using binary search
      const firstValue = keyValues[data.firstField];
      const idx = this.findInsertPosition(data.sortedEntries, firstValue);

      // Check if entry exists at this position
      if (
        idx < data.sortedEntries.length &&
        compareScalarValues(data.sortedEntries[idx].value, firstValue) === 0
      ) {
        data.sortedEntries[idx].docIds.delete(docId);
        if (data.sortedEntries[idx].docIds.size === 0) {
          data.sortedEntries.splice(idx, 1);
        }
      }
    }
  }

  /**
   * Update a document in all indexes.
   * Called after update operations.
   * Waits for any in-progress build to complete before updating.
   *
   * @param oldDoc - The document before update
   * @param newDoc - The document after update
   */
  async updateInIndexes<T extends Document>(oldDoc: T, newDoc: T): Promise<void> {
    // Wait for any in-progress build to complete
    if (this.buildInProgress) {
      await this.buildInProgress;
    }

    // If indexes were never built, skip the update
    if (!this.indexesBuilt) return;

    // Simple implementation: remove old, add new
    // Note: these calls won't need to wait again since buildInProgress is now null
    await this.removeFromIndexes(oldDoc);
    await this.addToIndexes(newDoc);
  }

  /**
   * Clear all index data structures.
   * Called when collection is dropped.
   */
  clearIndexData(): void {
    this.indexData.clear();
    this.indexesBuilt = false;
  }

  /**
   * Find the insert position for a value in a sorted array using binary search.
   */
  private findInsertPosition(
    entries: Array<{ value: unknown; docIds: Set<string> }>,
    value: unknown
  ): number {
    let low = 0;
    let high = entries.length;

    while (low < high) {
      const mid = Math.floor((low + high) / 2);
      if (compareScalarValues(entries[mid].value, value) < 0) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }

    return low;
  }

  /**
   * Look up documents by equality on indexed fields.
   *
   * @param indexName - Name of the index to use
   * @param keyValues - Field values to match
   * @returns Set of document IDs matching the query, or null if index not found
   */
  lookupEquality(indexName: string, keyValues: Record<string, unknown>): Set<string> | null {
    const data = this.indexData.get(indexName);
    if (!data) return null;

    const compoundKey = this.serializeCompoundKey(keyValues);
    const docIds = data.equalityMap.get(compoundKey);

    return docIds ? new Set(docIds) : new Set();
  }

  /**
   * Look up documents by range on the first field of an index.
   *
   * @param indexName - Name of the index to use
   * @param bounds - Range bounds for the query
   * @returns Set of document IDs matching the range, or null if index not found
   */
  lookupRange(indexName: string, bounds: RangeBounds): Set<string> | null {
    const data = this.indexData.get(indexName);
    if (!data) return null;

    const entries = data.sortedEntries;
    const result = new Set<string>();

    // Find start position using binary search
    let startIdx = 0;
    if (bounds.lower !== undefined) {
      startIdx = this.findLowerBound(entries, bounds.lower.value, bounds.lower.inclusive);
    }

    // Find end position
    let endIdx = entries.length;
    if (bounds.upper !== undefined) {
      endIdx = this.findUpperBound(entries, bounds.upper.value, bounds.upper.inclusive);
    }

    // Collect all document IDs in the range
    for (let i = startIdx; i < endIdx; i++) {
      for (const docId of entries[i].docIds) {
        result.add(docId);
      }
    }

    return result;
  }

  /**
   * Find the lower bound index for a range query.
   */
  private findLowerBound(
    entries: Array<{ value: unknown; docIds: Set<string> }>,
    value: unknown,
    inclusive: boolean
  ): number {
    let low = 0;
    let high = entries.length;

    while (low < high) {
      const mid = Math.floor((low + high) / 2);
      const cmp = compareScalarValues(entries[mid].value, value);
      if (cmp < 0 || (!inclusive && cmp === 0)) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }

    return low;
  }

  /**
   * Find the upper bound index for a range query.
   */
  private findUpperBound(
    entries: Array<{ value: unknown; docIds: Set<string> }>,
    value: unknown,
    inclusive: boolean
  ): number {
    let low = 0;
    let high = entries.length;

    while (low < high) {
      const mid = Math.floor((low + high) / 2);
      const cmp = compareScalarValues(entries[mid].value, value);
      if (cmp < 0 || (inclusive && cmp === 0)) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }

    return low;
  }

  /**
   * Read index metadata from the index file.
   * If the file doesn't exist, returns the default _id index.
   * @returns Array of index metadata objects
   * @throws Error if file read or JSON parsing fails (except ENOENT)
   */
  async loadIndexes(): Promise<IndexInfo[]> {
    try {
      const content = await readFile(this.indexFilePath, 'utf-8');
      const parsed = JSON.parse(content);
      return parsed.indexes || [];
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        return [DEFAULT_ID_INDEX];
      }
      throw error;
    }
  }

  /**
   * Write index metadata to the index file.
   * Creates the parent directory if it doesn't exist.
   * @param indexes - Array of index metadata objects to save
   * @throws Error if directory creation or file write fails
   */
  async saveIndexes(indexes: IndexInfo[]): Promise<void> {
    await mkdir(dirname(this.indexFilePath), { recursive: true });
    const content = JSON.stringify({ indexes }, null, 2);

    // Atomic write: write to temp file, then rename
    const tempPath = `${this.indexFilePath}.tmp-${randomUUID()}`;
    try {
      await writeFile(tempPath, content);
      await renameFile(tempPath, this.indexFilePath);
    } finally {
      // Clean up temp file if rename failed
      try {
        await unlink(tempPath);
      } catch {
        // Ignore - file was renamed or never created
      }
    }
  }

  /**
   * Generate an index name from the key specification.
   * Concatenates field names and directions with underscores.
   * @param keySpec - Fields to index (e.g., { email: 1, age: -1 })
   * @returns Generated index name (e.g., "email_1_age_-1")
   */
  generateIndexName(keySpec: IndexKeySpec): string {
    return Object.entries(keySpec)
      .map(([field, direction]) => `${field}_${direction}`)
      .join('_');
  }

  /**
   * Check if two key specifications are equivalent.
   * Compares both field names and their sort directions in order.
   * @param a - First index key specification
   * @param b - Second index key specification
   * @returns True if the specifications are identical, false otherwise
   */
  keySpecsEqual(a: IndexKeySpec, b: IndexKeySpec): boolean {
    const aKeys = Object.keys(a);
    const bKeys = Object.keys(b);
    if (aKeys.length !== bKeys.length) return false;
    for (let i = 0; i < aKeys.length; i++) {
      if (aKeys[i] !== bKeys[i]) return false;
      if (a[aKeys[i]] !== b[bKeys[i]]) return false;
    }
    return true;
  }

  /**
   * Create an index on the collection.
   * Creating an index that already exists (same name, key and options) is a
   * no-op. Specifications, conflicts with existing indexes and failures
   * building the index over `existingDocs` raise the server's errors.
   * @param keySpec - Fields to index (e.g., { email: 1 })
   * @param options - Index options (unique, name, sparse, expireAfterSeconds, partialFilterExpression)
   * @param existingDocs - The collection's documents, to build the index over
   * @returns The name of the index
   * @throws MongoServerError with the server's message and code
   */
  async createIndex<T extends Document>(
    keySpec: IndexKeySpec,
    options: CreateIndexOptions = {},
    existingDocs: T[] = []
  ): Promise<string> {
    const indexName = options.name || this.generateIndexName(keySpec);
    const opts = options as Record<string, unknown>;
    const spec = specFields(keySpec, opts, indexName);
    const specStr = renderSpec(spec);
    const specWithV = renderSpec([...spec, ['v', 2]]);
    const keyFields = Object.keys(keySpec);
    const keyValues = Object.values(keySpec);

    // _id index: only a handful of fields are allowed, and only {_id: 1}.
    if (keyFields.length === 1 && keyFields[0] === '_id' && typeof keySpec._id === 'number') {
      const invalid = spec.find(([field]) => !ID_INDEX_FIELDS.has(field));
      if (invalid) {
        throw new MongoServerError(
          `The field '${invalid[0]}' is not valid for an _id index specification. Specification: ${specWithV}`,
          197
        );
      }
      if (keySpec._id !== 1) {
        throw new MongoServerError(
          `The field 'key' for an _id index must be {_id: 1}, but got ${formatBsonDocument(keySpec)}`,
          2
        );
      }
      // Creating the _id index again is a no-op.
      return indexName;
    }

    // TTL options are checked while the command is parsed.
    if (options.expireAfterSeconds !== undefined) {
      const ttl = options.expireAfterSeconds as unknown;
      const ttlError = (reason: string) =>
        new InvalidIndexOptionsError(`. Index spec: ${specStr} :: caused by :: ${reason}`);
      if (typeof ttl !== 'number') {
        throw ttlError(
          `TTL index 'expireAfterSeconds' option must be numeric, but received a type of '${bsonTypeName(ttl)}`
        );
      }
      if (Number.isNaN(ttl)) {
        throw ttlError("TTL index 'expireAfterSeconds' option must not be NaN");
      }
      if (ttl < 0) {
        throw ttlError("TTL index 'expireAfterSeconds' option cannot be less than 0");
      }
      if (ttl > 2147483647) {
        throw ttlError(
          "TTL index 'expireAfterSeconds' must be within the range of a 32-bit integer"
        );
      }
      if (keyFields.length > 1) {
        throw new InvalidIndexOptionsError(
          `TTL indexes are single-field indexes, compound indexes do not support TTL. Index spec: ${specStr}`
        );
      }
    }

    // Collation must name a locale.
    if (options.collation !== undefined) {
      const collation = options.collation as unknown as Record<string, unknown>;
      const prefix = `failed to add collation information to index spec for index creation: ${specWithV} :: caused by :: `;
      if (!('locale' in collation)) {
        throw new MongoServerError(
          `${prefix}BSON field 'collation.locale' is missing but a required field`,
          40414,
          'IDLFailedToParse'
        );
      }
      if (typeof collation.locale !== 'string') {
        throw new MongoServerError(
          `${prefix}BSON field 'collation.locale' is the wrong type '${bsonTypeName(collation.locale)}', expected type 'string'`,
          14
        );
      }
      if (collation.locale === '') {
        throw new MongoServerError(
          `${prefix}Field 'locale' cannot be the empty string in: ${formatBsonDocument(collation)}`,
          2
        );
      }
      if (collation.locale.trim() === '') {
        throw new MongoServerError(
          `${prefix}Field 'locale' is invalid in: ${formatBsonDocument(collation)}`,
          2
        );
      }
    }

    // "Error in specification" checks.
    const inSpec = (rendered: string, reason: string, code = 67) =>
      new MongoServerError(`Error in specification ${rendered} :: caused by :: ${reason}`, code);
    const plugins = new Set(
      keyValues
        .map((v, i) =>
          keyFields[i].endsWith('$**') ? 'wildcard' : typeof v === 'string' ? v : null
        )
        .filter((p) => p !== null)
    );
    if (plugins.size > 1) {
      throw inSpec(specStr, "Can't use more than one index plugin for a single index.");
    }
    const isWildcard = plugins.has('wildcard');
    const isText = plugins.has('text');
    if (isWildcard) {
      if (keyFields.length > 1 && '$**' in keySpec && !options.wildcardProjection) {
        throw inSpec(
          specStr,
          "Compound wildcard indexes on all fields must also specify 'wildcardProjection' option"
        );
      }
      if (options.wildcardProjection) {
        let mode: 0 | 1 | undefined;
        for (const [field, value] of Object.entries(options.wildcardProjection)) {
          if (field === '_id') continue;
          const v = value ? 1 : 0;
          if (mode === undefined) {
            mode = v;
          } else if (v !== mode) {
            throw inSpec(
              specStr,
              `Failed to parse projection: wildcardProjection :: caused by :: Cannot do ${v ? 'inclusion' : 'exclusion'} on field ${field} in ${mode ? 'inclusion' : 'exclusion'} projection`,
              31254
            );
          }
        }
      }
    }
    if (options.weights !== undefined && !isText) {
      throw inSpec(
        specStr,
        `Invalid index specification ${specStr}; the field 'weights' can only be specified with text indexes`
      );
    }
    if (options.sparse && options.partialFilterExpression) {
      throw inSpec(specWithV, 'cannot mix "partialFilterExpression" and "sparse" options');
    }
    if (isWildcard && options.unique) {
      throw inSpec(specWithV, "Index type 'wildcard' does not support the 'unique' option");
    }
    if (isText && options.weights) {
      for (const weight of Object.values(options.weights) as unknown[]) {
        if (typeof weight !== 'number') {
          throw inSpec(specWithV, 'weight for text index needs numeric type');
        }
        if (!(weight > 0 && weight < 100000)) {
          throw inSpec(
            specWithV,
            `text index weight must be in the exclusive interval (0,100000) but found: ${String(Math.trunc(weight))}`
          );
        }
      }
    }
    if (isText && options.collation) {
      const collation = formatBsonDocument(normalizeCollation(options.collation));
      const rest = spec.filter(([field]) => field !== 'collation');
      throw inSpec(
        `${renderSpec(rest).slice(0, -2)}, v: 2, collation: ${collation} }`,
        `Index type 'text' does not support collation: ${collation}`
      );
    }

    // Conflicts with an index that already exists.
    const indexes = await this.loadIndexes();
    const requested = normalizedSpec({ ...requestedIndex(keySpec, options, indexName) });
    const sameName = indexes.find((idx) => idx.name === indexName);
    if (sameName) {
      const existing = normalizedSpec(sameName);
      const keysMatch = this.keySpecsEqual(sameName.key, keySpec);
      if (!keysMatch || !sameIdentity(sameName, options)) {
        throw new MongoServerError(
          `An existing index has the same name as the requested index. When index names are not specified, they are auto generated and can cause conflicts. Please refer to our documentation. Requested index: ${requested}, existing index: ${existing}`,
          86
        );
      }
      if (!sameNonIdentifying(sameName, options)) {
        throw new MongoServerError(
          `An equivalent index already exists with the same name but different options. Requested index: ${requested}, existing index: ${existing}`,
          85
        );
      }
      return indexName;
    }
    for (const idx of indexes) {
      if (this.keySpecsEqual(idx.key, keySpec) && sameIdentity(idx, options)) {
        if (sameNonIdentifying(idx, options)) {
          throw new MongoServerError(`Index already exists with a different name: ${idx.name}`, 85);
        }
        throw new MongoServerError(
          `An equivalent index already exists with a different name and options. Requested index: ${requested}, existing index: ${normalizedSpec(idx)}`,
          85
        );
      }
    }

    // Failures of the index build itself.
    const buildFailure = (reason: string, code: number) =>
      new MongoServerError(
        `${this.buildFailedPrefix()}Caught exception during index builder ((None)) initialization on namespace ${this.dbName}.${this.collectionName} (${this.collectionUUID}). 1 index specs provided. First index spec: ${requested} :: caused by :: ${reason}`,
        code
      );
    const hashedFields = keyFields.filter((f) => keySpec[f] === 'hashed');
    if (hashedFields.length > 0 && options.unique) {
      throw buildFailure(
        'Currently hashed indexes cannot guarantee uniqueness. Use a regular index.',
        16764
      );
    }
    if (hashedFields.length > 1) {
      throw buildFailure(
        `A maximum of one index field is allowed to be hashed but found ${hashedFields.length} for 'key' ${formatBsonDocument(keySpec)}`,
        31303
      );
    }
    const twoDFields = keyFields.filter((f) => keySpec[f] === '2d');
    if (twoDFields.length > 1) {
      throw buildFailure("can't have 2 geo fields", 16800);
    }
    if (twoDFields.length === 1 && keySpec[keyFields[0]] !== '2d') {
      throw buildFailure('2d has to be first in index', 16801);
    }

    const geoFields = this.extractGeoFields(keySpec);
    const wildcardFields = keyFields.filter((k) => k.includes('$**'));

    const newIndex: IndexInfo = {
      v: 2,
      key: keySpec,
      name: indexName,
    };

    if (options.unique) {
      newIndex.unique = true;
    }

    if (options.sparse) {
      newIndex.sparse = true;
    }

    // TTL index expireAfterSeconds (already validated above - single-field only)
    if (options.expireAfterSeconds !== undefined) {
      newIndex.expireAfterSeconds = options.expireAfterSeconds;
    }

    if (options.partialFilterExpression) {
      newIndex.partialFilterExpression = options.partialFilterExpression;
    }

    // Add geo-specific metadata
    if (geoFields.length > 0) {
      const geoField = geoFields[0];
      if (geoField.type === '2d') {
        // 2d index bounds (default -180 to 180 for lat/lng)
        newIndex.min = options.min ?? -180;
        newIndex.max = options.max ?? 180;
      } else if (geoField.type === '2dsphere') {
        newIndex['2dsphereIndexVersion'] = 3;
      }
    }

    // Phase 11: Add new index metadata

    // Hidden option
    if (options.hidden !== undefined) {
      newIndex.hidden = options.hidden;
    }

    // Collation option
    if (options.collation) {
      newIndex.collation = options.collation;
    }

    // Text index options
    if (options.weights) {
      newIndex.weights = options.weights;
      newIndex.textIndexVersion = 3;
    }
    if (options.default_language !== undefined) {
      newIndex.default_language = options.default_language;
      newIndex.textIndexVersion = 3;
    }

    // Wildcard index metadata (implicitly sparse)
    if (wildcardFields.length > 0) {
      newIndex.sparse = true;
      if (options.wildcardProjection) {
        newIndex.wildcardProjection = options.wildcardProjection;
      }
    }

    // Build the index over the existing documents.
    this.checkIndexBuild(newIndex, existingDocs);

    indexes.push(newIndex);
    await this.saveIndexes(indexes);

    // Clear index data so it will be rebuilt on next query
    this.clearIndexData();

    return indexName;
  }

  /**
   * Extract geo fields from a key specification.
   * @param keySpec - Index key specification
   * @returns Array of { field, type } for each geo field
   */
  private extractGeoFields(
    keySpec: IndexKeySpec
  ): Array<{ field: string; type: '2d' | '2dsphere' }> {
    const result: Array<{ field: string; type: '2d' | '2dsphere' }> = [];
    for (const [field, direction] of Object.entries(keySpec)) {
      if (direction === '2d' || direction === '2dsphere') {
        result.push({ field, type: direction });
      }
    }
    return result;
  }

  /**
   * Drop an index from the collection.
   * The _id index cannot be dropped.
   * @param indexNameOrSpec - Index name or key specification to drop
   * @throws CannotDropIdIndexError if attempting to drop the _id index
   * @throws IndexNotFoundError if the index does not exist
   */
  async dropIndex(indexNameOrSpec: string | IndexKeySpec): Promise<void> {
    const indexes = await this.loadIndexes();

    if (indexNameOrSpec === '_id_') {
      throw new CannotDropIdIndexError();
    }

    if (typeof indexNameOrSpec === 'object' && this.keySpecsEqual(indexNameOrSpec, { _id: 1 })) {
      throw new CannotDropIdIndexError();
    }

    // By name, or by key specification (whatever the index is called).
    const indexIdx =
      typeof indexNameOrSpec === 'string'
        ? indexes.findIndex((idx) => idx.name === indexNameOrSpec)
        : indexes.findIndex((idx) => this.keySpecsEqual(idx.key, indexNameOrSpec));
    if (indexIdx === -1) {
      throw new IndexNotFoundError(indexNameOrSpec);
    }

    indexes.splice(indexIdx, 1);
    await this.saveIndexes(indexes);

    // Clear index data so it will be rebuilt without the dropped index
    this.clearIndexData();
  }

  /**
   * List all indexes on the collection.
   * @returns Array of all index metadata objects
   */
  async indexes(): Promise<IndexInfo[]> {
    return this.loadIndexes();
  }

  /**
   * Reset the index manager to the default state.
   * Used when a collection is dropped to clear any cached indexes.
   * After reset, the collection will only have the default _id index.
   */
  async reset(): Promise<void> {
    // Clear in-memory index data structures
    this.clearIndexData();
  }

  /**
   * Get the fields that are part of a text index.
   * Returns an empty array if no text index exists.
   * @returns Array of field names that are text-indexed
   */
  async getTextIndexFields(): Promise<string[]> {
    const indexes = await this.loadIndexes();
    for (const idx of indexes) {
      const fields: string[] = [];
      for (const [field, direction] of Object.entries(idx.key)) {
        if (direction === 'text') {
          fields.push(field);
        }
      }
      if (fields.length > 0) {
        return fields;
      }
    }
    return [];
  }

  /**
   * Hash a value for hashed index comparison.
   * Floating-point numbers are truncated to 64-bit integer before hashing.
   * Arrays cannot be hashed (multikey not supported for hashed indexes).
   * @param value - Value to hash
   * @returns A string representation of the hashed value
   * @throws Error if value is an array (hashed indexes don't support arrays)
   */
  private hashValue(value: unknown, field: string): string {
    if (Array.isArray(value)) {
      // Unreachable for documents written through MangoDB (writes are
      // rejected by checkUniqueConstraints); kept for older data files.
      throw hashedArrayError(field);
    }

    // Truncate floating-point to integer (MongoDB behavior)
    let normalizedValue = value;
    if (typeof value === 'number' && !Number.isInteger(value)) {
      normalizedValue = Math.trunc(value);
    }

    // Use consistent JSON representation for hashing
    return `hashed:${JSON.stringify(transformValue(normalizedValue, 'serialize'))}`;
  }

  /**
   * Extract the key value from a document for a given index key specification.
   * Supports nested field paths using dot notation.
   * Missing fields are treated as null (matching MongoDB behavior).
   * For hashed indexes, values are hashed and arrays are rejected.
   * @param doc - Document to extract values from
   * @param keySpec - Index key specification
   * @returns Object mapping field names to their values in the document
   * @throws Error if a hashed field contains an array value
   */
  extractKeyValue<T extends Document>(doc: T, keySpec: IndexKeySpec): Record<string, unknown> {
    const result: Record<string, unknown> = {};
    for (const [field, direction] of Object.entries(keySpec)) {
      const value = getValueByPath(doc, field);
      // Missing fields (undefined) are treated as null for uniqueness checks
      // This matches MongoDB behavior where { a: 1 } and { a: 1, b: null }
      // have the same index key for index { a: 1, b: 1 }
      const normalizedValue = value === undefined ? null : value;

      if (direction === 'hashed') {
        // For hashed indexes, hash the value (arrays will throw)
        result[field] = this.hashValue(normalizedValue, field);
      } else {
        result[field] = normalizedValue;
      }
    }
    return result;
  }

  /**
   * Check if a document should be included in a sparse index.
   * For sparse indexes, documents are only indexed if at least one indexed field exists.
   * @param doc - Document to check
   * @param indexFields - Array of field names in the index
   * @returns true if document should be indexed, false if it should be skipped
   */
  private shouldIncludeInSparseIndex<T extends Document>(doc: T, indexFields: string[]): boolean {
    // Include if at least one indexed field exists (is not undefined)
    return indexFields.some((field) => {
      const value = getValueByPath(doc, field);
      return value !== undefined;
    });
  }

  /**
   * Check if a document matches a partial index filter.
   * @param doc - Document to check
   * @param filter - Partial filter expression
   * @returns true if document matches the filter
   */
  private matchesPartialFilter<T extends Document>(
    doc: T,
    filter: Record<string, unknown>
  ): boolean {
    return matchesFilter(doc, filter);
  }

  /**
   * Check the documents being inserted or updated against the collection's
   * indexes: no array in a hashed field, no duplicate key in a unique index
   * (the _id index is always unique). Handles sparse indexes (skip if all
   * indexed fields missing) and partial indexes (only enforce uniqueness for
   * documents matching the filter).
   * @param docs - Documents to be inserted or updated
   * @param existingDocs - All existing documents in the collection
   * @param excludeIds - Document IDs to exclude from constraint checking (for updates)
   * @throws DuplicateKeyError if a unique constraint would be violated
   * @throws MongoServerError (16766) for an array in a hashed field
   */
  async checkUniqueConstraints<T extends Document>(
    docs: T[],
    existingDocs: T[],
    excludeIds: Set<string> = new Set()
  ): Promise<void> {
    const errors = await this.collectWriteErrors(docs, existingDocs, excludeIds, true);
    if (errors.length > 0) throw errors[0].error;
  }

  /**
   * Like {@link checkUniqueConstraints}, but reports which documents fail:
   * each document is checked against the existing ones and the documents
   * before it that passed (as a bulk insert would apply them).
   * @param stopAtFirst - Stop at the first failure (an ordered write)
   * @returns The failures, by position in `docs`
   */
  async collectWriteErrors<T extends Document>(
    docs: T[],
    existingDocs: T[],
    excludeIds: Set<string> = new Set(),
    stopAtFirst = false
  ): Promise<Array<{ index: number; error: MongoServerError }>> {
    const indexes = await this.loadIndexes();
    const hashedFields = indexes.flatMap((idx) =>
      Object.entries(idx.key)
        .filter(([, type]) => type === 'hashed')
        .map(([field]) => field)
    );
    // The _id index is always unique.
    const uniqueIndexes = indexes.filter((idx) => idx.unique || idx.name === '_id_');

    /** The index key of a document, or null if the index skips it. */
    const keyFor = (
      doc: T,
      idx: IndexInfo
    ): { keyStr: string; keyValue: Record<string, unknown> } | null => {
      if (idx.sparse === true && !this.shouldIncludeInSparseIndex(doc, Object.keys(idx.key))) {
        return null;
      }
      if (
        idx.partialFilterExpression &&
        !this.matchesPartialFilter(doc, idx.partialFilterExpression)
      ) {
        return null;
      }
      const keyValue = this.extractKeyValue(doc, idx.key);
      return { keyStr: JSON.stringify(transformValue(keyValue, 'serialize')), keyValue };
    };

    const existingValues = new Map<string, Set<string>>();
    if (docs.length > 0) {
      for (const idx of uniqueIndexes) {
        const keys = new Set<string>();
        for (const doc of existingDocs) {
          const docId = (doc as { _id?: unknown })._id;
          if (docId !== undefined && excludeIds.size > 0) {
            const idStr =
              typeof (docId as { toHexString?: () => string }).toHexString === 'function'
                ? (docId as { toHexString(): string }).toHexString()
                : String(docId);
            if (excludeIds.has(idStr)) {
              continue;
            }
          }
          const key = keyFor(doc, idx);
          if (key) keys.add(key.keyStr);
        }
        existingValues.set(idx.name, keys);
      }
    }

    const errors: Array<{ index: number; error: MongoServerError }> = [];
    docLoop: for (let i = 0; i < docs.length; i++) {
      const doc = docs[i];
      for (const field of hashedFields) {
        const arrayPath = arrayAlongPath(doc, field);
        if (arrayPath !== null) {
          errors.push({ index: i, error: hashedArrayError(arrayPath) });
          if (stopAtFirst) break docLoop;
          continue docLoop;
        }
      }
      const added: Array<[Set<string>, string]> = [];
      for (const idx of uniqueIndexes) {
        const key = keyFor(doc, idx);
        if (!key) continue;
        const keys = existingValues.get(idx.name)!;
        if (keys.has(key.keyStr)) {
          errors.push({
            index: i,
            error: new DuplicateKeyError(
              this.dbName,
              this.collectionName,
              idx.name,
              idx.key,
              key.keyValue
            ),
          });
          // This document is not written: take back the keys it added.
          for (const [set, keyStr] of added) set.delete(keyStr);
          if (stopAtFirst) break docLoop;
          continue docLoop;
        }
        keys.add(key.keyStr);
        added.push([keys, key.keyStr]);
      }
    }
    return errors;
  }

  /** "Index build failed: <uuid>: Collection <ns> ( <uuid> ) :: caused by :: " */
  private buildFailedPrefix(): string {
    return `Index build failed: ${randomUUID()}: Collection ${this.dbName}.${this.collectionName} ( ${this.collectionUUID} ) :: caused by :: `;
  }

  /**
   * Build a new index over the existing documents the way the server does,
   * failing on arrays in a hashed field and on duplicates for a unique index.
   */
  private checkIndexBuild<T extends Document>(index: IndexInfo, docs: T[]): void {
    for (const [field, type] of Object.entries(index.key)) {
      if (type !== 'hashed') continue;
      for (const doc of docs) {
        const arrayPath = arrayAlongPath(doc, field);
        if (arrayPath !== null) {
          const inner = hashedArrayError(arrayPath);
          throw new MongoServerError(
            `${this.buildFailedPrefix()}collection scan stopped. totalRecords: 0; durationMillis: 0ms; phase: collection scan; collectionScanPosition: (None); readSource: kNoTimestamp :: caused by :: ${inner.message}`,
            16766
          );
        }
      }
    }
    if (!index.unique) return;
    const seen = new Set<string>();
    const indexFields = Object.keys(index.key);
    for (const doc of docs) {
      if (index.sparse && !this.shouldIncludeInSparseIndex(doc, indexFields)) continue;
      if (
        index.partialFilterExpression &&
        !this.matchesPartialFilter(doc, index.partialFilterExpression)
      ) {
        continue;
      }
      const keyValue = this.extractKeyValue(doc, index.key);
      const keyStr = JSON.stringify(transformValue(keyValue, 'serialize'));
      if (seen.has(keyStr)) {
        const error = new DuplicateKeyError(
          this.dbName,
          this.collectionName,
          index.name,
          index.key,
          keyValue
        );
        const message = this.buildFailedPrefix() + error.message;
        error.message = message;
        error.errmsg = message;
        error.errorResponse = { ...error.errorResponse, errmsg: message };
        throw error;
      }
      seen.add(keyStr);
    }
  }

  /**
   * Get all geo indexes on this collection.
   * @returns Array of geo index info objects
   */
  async getGeoIndexes(): Promise<GeoIndexInfo[]> {
    const indexes = await this.loadIndexes();
    const result: GeoIndexInfo[] = [];

    for (const idx of indexes) {
      for (const [field, direction] of Object.entries(idx.key)) {
        if (direction === '2d' || direction === '2dsphere') {
          result.push({
            field,
            type: direction,
            indexName: idx.name,
          });
        }
      }
    }

    return result;
  }

  /**
   * Check if a field has a geo index.
   * @param field - Field name to check
   * @returns The geo index type ("2d" or "2dsphere") or null if no geo index exists
   */
  async hasGeoIndex(field: string): Promise<'2d' | '2dsphere' | null> {
    const geoIndexes = await this.getGeoIndexes();
    const geoIndex = geoIndexes.find((g) => g.field === field);
    return geoIndex?.type ?? null;
  }

  /**
   * Get the first geo-indexed field in the collection.
   * Used by $geoNear when 'key' is not specified.
   * @returns The field name and type, or null if no geo index exists
   */
  async getDefaultGeoField(): Promise<GeoIndexInfo | null> {
    const geoIndexes = await this.getGeoIndexes();
    return geoIndexes.length > 0 ? geoIndexes[0] : null;
  }

  /**
   * Validate that a geo index exists for a given field.
   * Throws an error if no geo index is found.
   * @param field - Field name to validate
   * @param operator - Operator name for error message (e.g., "$near", "$geoNear")
   * @throws Error if no geo index exists on the field
   */
  async requireGeoIndex(field: string, operator: string): Promise<'2d' | '2dsphere'> {
    const indexType = await this.hasGeoIndex(field);
    if (!indexType) {
      throw new Error(
        `error processing query: ns=${this.dbName}.${this.collectionName}: ` +
          `${operator} requires a 2d or 2dsphere index on field '${field}'`
      );
    }
    return indexType;
  }
}
