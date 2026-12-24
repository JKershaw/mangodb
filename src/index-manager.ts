/**
 * Index management for MangoDB collections.
 */
import { readFile, writeFile, mkdir, rename as renameFile, unlink } from 'node:fs/promises';
import { dirname } from 'node:path';
import { randomUUID } from 'node:crypto';
import type { Document, IndexKeySpec, IndexInfo, CreateIndexOptions } from './types.ts';
import { getOwn, getValueByPath, setOwn, valueKey, valuesEqual } from './document-utils.ts';
import {
  MongoServerError,
  DuplicateKeyError,
  CannotDropIdIndexError,
  InvalidIndexOptionsError,
} from './errors.ts';
import { bsonTypeName, formatBsonDocument } from './bson-format.ts';
import { compare, isObjectIdLike, typeRank } from './bson-types.ts';
import { documentKeys } from './index-keys.ts';

import { matchesFilter } from './query-matcher.ts';
import { markPreparedDeep } from './parse-tripwire.ts';
import type { RangeBounds } from './query-analyzer.ts';
import type { KeyState } from './key-state.ts';

/**
 * Result of getGeoIndexInfo() describing a geo index.
 */
export interface GeoIndexInfo {
  field: string;
  type: '2d' | '2dsphere';
  indexName: string;
}

/**
 * One indexed document: its key values (one per index field, missing as null)
 * and its _id string.
 */
interface IndexEntry {
  key: unknown[];
  docId: string;
}

/** One key of a document in an index: a string to compare by, and the key as the server prints it. */
interface IndexKey {
  keyStr: string;
  keyValue: Record<string, unknown>;
}

/**
 * In-memory index data structure for query optimization.
 * Entries are sorted by key, field by field; a lookup is a binary search over
 * an equality prefix and an optional range on the next field.
 */
export interface IndexData {
  /** Every indexed document, sorted by `compare` on each key field in turn */
  entries: IndexEntry[];

  /**
   * Whether any document holds an array along any key path. Such an index
   * keys the array whole, so it cannot answer element matches (`{ t: 'x' }`
   * for `t: ['x', 'y']`) and the planner must not use it.
   */
  multikey: boolean;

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

/** The options a text index always has, in the order the server stores them. */
const TEXT_OPTIONS = ['weights', 'default_language', 'language_override', 'textIndexVersion'];

function isTextKey(key: IndexKeySpec): boolean {
  return Object.values(key).includes('text');
}

/**
 * A text index key as the server stores it: every text field is one
 * `{ _fts: 'text', _ftsx: 1 }` at the place of the first, and the other fields
 * stay where they are. Two text indexes with the same normalized key are the same
 * index with other names or options; any other two cannot exist together (MAN-50).
 * MangoDB keeps the key as given and normalizes only to compare and to print.
 */
function normalizeTextKey(key: IndexKeySpec): IndexKeySpec {
  const normalized: IndexKeySpec = {};
  let textSeen = false;
  for (const [field, direction] of Object.entries(key)) {
    if (field === '_ftsx') continue;
    if (direction !== 'text' && field !== '_fts') {
      setOwn(normalized, field, direction);
    } else if (!textSeen) {
      textSeen = true;
      normalized['_fts'] = 'text';
      normalized['_ftsx'] = 1;
    }
  }
  return normalized;
}

/**
 * The text options an index has once the defaults are filled in: a weight of 1
 * for each text field (the given weights replace them or come after), English,
 * `language` as the override field, version 3.
 */
function textOptions(key: IndexKeySpec, given: Record<string, unknown>): Record<string, unknown> {
  const weights: Record<string, unknown> = {};
  for (const [field, direction] of Object.entries(key)) {
    if (direction === 'text') setOwn(weights, field, 1);
  }
  for (const [field, weight] of Object.entries((given.weights ?? {}) as object)) {
    setOwn(weights, field, weight);
  }
  return {
    weights,
    default_language: given.default_language ?? 'english',
    language_override: given.language_override ?? 'language',
    textIndexVersion: given.textIndexVersion ?? 3,
  };
}

/**
 * An index specification in the server's normalized field order (as in
 * index conflict and index build messages): `v`, `unique`, `hidden`, `key`,
 * `name`, the other options, then the full collation.
 *
 * A text index prints its normalized key and all four text options; the ones
 * the user gave come first, in their order (`given`: the option names as
 * called), and the rest follow in the server's order.
 */
function normalizedSpec(index: Record<string, unknown> | IndexInfo, given?: string[]): string {
  const idx = index as Record<string, unknown>;
  const key = idx.key as IndexKeySpec;
  const isWildcard = Object.keys(key).some((k) => k.endsWith('$**'));
  const isText = isTextKey(key);
  const fields: SpecField[] = [['v', idx.v ?? 2]];
  if (idx.unique) fields.push(['unique', true]);
  if (idx.hidden) fields.push(['hidden', true]);
  fields.push(['key', isText ? normalizeTextKey(key) : key], ['name', idx.name]);
  for (const [field, value] of Object.entries(idx)) {
    if (['v', 'unique', 'hidden', 'key', 'name', 'collation', 'min', 'max'].includes(field)) {
      continue;
    }
    if (isText && TEXT_OPTIONS.includes(field)) continue;
    if (value === undefined || value === false) continue;
    // Wildcard indexes are stored sparse by MangoDB; the server does not show it.
    if (field === 'sparse' && isWildcard) continue;
    fields.push([field, value]);
  }
  if (isText) {
    const options = textOptions(key, idx);
    const first = (given ?? []).filter((f) => TEXT_OPTIONS.includes(f));
    for (const field of [...first, ...TEXT_OPTIONS.filter((f) => !first.includes(f))]) {
      fields.push([field, options[field]]);
    }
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
function sameNonIdentifying(
  existing: IndexInfo,
  keySpec: IndexKeySpec,
  options: CreateIndexOptions
): boolean {
  return (
    existing.expireAfterSeconds === options.expireAfterSeconds &&
    !!existing.hidden === !!options.hidden &&
    (!isTextKey(keySpec) || sameTextOptions(existing, keySpec, options))
  );
}

/** Whether two text indexes have the same weights (in any order) and languages. */
function sameTextOptions(
  existing: IndexInfo,
  keySpec: IndexKeySpec,
  options: CreateIndexOptions
): boolean {
  const have = textOptions(existing.key, existing as unknown as Record<string, unknown>);
  const want = textOptions(keySpec, options as Record<string, unknown>);
  const sorted = (weights: unknown) =>
    Object.entries(weights as object).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  return (
    valuesEqual(sorted(have.weights), sorted(want.weights)) &&
    have.default_language === want.default_language &&
    have.language_override === want.language_override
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
    current = getOwn(current, segments[i]);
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

  /**
   * Stamp of the on-disk state (data file + index metadata file) that
   * `indexData` was built from, or null when there is no usable index data.
   *
   * Index data is a cache of the documents on disk. Any writer can change
   * those documents: this client, another client in this process, or another
   * process sharing the data folder. A boolean "built" flag cannot see the
   * other writers, so an index built once silently missed their rows
   * (MAN-51). Tying the data to a stamp of the files means a query only uses
   * the index when it reflects exactly the documents that query read, and
   * otherwise rebuilds it from them.
   */
  private builtStamp: string | null = null;

  /** Index lookups answered so far. Test hook (proves a query took the index path); not API. */
  indexLookupCount = 0;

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
   * Whether the in-memory index data was built from the on-disk state `stamp`.
   * A null stamp (state unknown: the file changed mid-read, or an append to it was in flight) never matches.
   */
  isBuiltFor(stamp: string | null): boolean {
    return stamp !== null && this.builtStamp === stamp;
  }

  /**
   * Metadata of the indexes the in-memory data holds that can answer a query.
   * Plan queries against these, not freshly loaded metadata: another client
   * may have changed the index file since the data was built. A multikey index
   * (a document holds an array along a key path) is left out: it keys arrays
   * whole, so a lookup would miss rows a scan matches.
   */
  builtIndexInfos(): IndexInfo[] {
    return Array.from(this.indexData.values())
      .filter((data) => !data.multikey)
      .map((data) => data.indexInfo);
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
    return isObjectIdLike(id) ? id.toHexString() : String(id);
  }

  /**
   * Make the in-memory index data reflect `documents`, read from the on-disk
   * state `stamp`. Rebuilds unless the data was already built from that state.
   *
   * Callers must still check `isBuiltFor(stamp)` afterwards, synchronously
   * before the lookup: a concurrent query that read a different state may
   * rebuild in between.
   *
   * @param documents - All documents in the collection, as read at `stamp`
   * @param stamp - Stamp of the on-disk state the documents were read from
   */
  async ensureBuiltFor<T extends Document>(documents: T[], stamp: string): Promise<void> {
    // Wait for any in-progress build (it may be for a different state)
    while (this.buildInProgress) {
      await this.buildInProgress;
    }

    if (this.builtStamp === stamp) {
      return;
    }

    // Create a promise that will resolve when build completes
    let resolveBuild: () => void;
    this.buildInProgress = new Promise((resolve) => {
      resolveBuild = resolve;
    });

    try {
      this.builtStamp = null;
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
        const isSparse = indexInfo.sparse === true;
        const partialFilter = indexInfo.partialFilterExpression;

        const data: IndexData = { entries: [], multikey: false, indexInfo };

        for (const doc of documents) {
          // An array along a key path makes the index multikey, whether or not
          // the document is itself indexed (sparse/partial) - be conservative
          if (!data.multikey && indexFields.some((field) => arrayAlongPath(doc, field) !== null)) {
            data.multikey = true;
          }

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

          const keyValues = this.extractKeyValue(doc, indexInfo.key);
          data.entries.push({ key: indexFields.map((field) => keyValues[field]), docId });
        }

        data.entries.sort((x, y) => this.compareKeys(x.key, y.key));

        this.indexData.set(indexInfo.name, data);
      }

      this.builtStamp = stamp;
    } finally {
      this.buildInProgress = null;
      resolveBuild!();
    }
  }

  /**
   * Clear all index data structures, so the next query rebuilds them.
   * Called when index metadata changes and when the collection is dropped.
   */
  clearIndexData(): void {
    this.indexData.clear();
    this.builtStamp = null;
  }

  /** Compare two keys field by field. */
  private compareKeys(a: unknown[], b: unknown[]): number {
    for (let i = 0; i < a.length && i < b.length; i++) {
      const cmp = compare(a[i], b[i]);
      if (cmp !== 0) return cmp;
    }
    return 0;
  }

  /**
   * Look up candidate documents for equality on a leading prefix of the index
   * fields, and optionally a range on the next field.
   *
   * The result is a superset of the documents that satisfy those conditions:
   * every one is returned, and some others may be (for example a range with
   * two bounds of different types returns the plain key range between them).
   * A single bound returns only keys of its own type. The caller applies the
   * full filter. The order is the index's, not the collection's.
   *
   * @param indexName - Name of the index to use
   * @param equalityValues - Values for the first N index fields
   * @param range - Optional bounds for index field N (the next one)
   * @returns Set of candidate document IDs, or null if index data is not available
   */
  lookup(indexName: string, equalityValues: unknown[], range?: RangeBounds): Set<string> | null {
    const data = this.indexData.get(indexName);
    if (!data || data.multikey) return null;
    this.indexLookupCount++;

    const entries = data.entries;
    const prefixLength = equalityValues.length;

    // Compare an entry with the equality prefix, then with the range bounds
    const comparePrefix = (entry: IndexEntry): number => {
      for (let i = 0; i < prefixLength; i++) {
        const cmp = compare(entry.key[i], equalityValues[i]);
        if (cmp !== 0) return cmp;
      }
      return 0;
    };
    // First entry that is not below the lower limit (prefix, then lower bound)
    const belowStart = (entry: IndexEntry): boolean => {
      const cmp = comparePrefix(entry);
      if (cmp !== 0) return cmp < 0;
      if (!range?.lower) return false;
      const bound = compare(entry.key[prefixLength], range.lower.value);
      return range.lower.inclusive ? bound < 0 : bound <= 0;
    };

    let low = 0;
    let high = entries.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (belowStart(entries[mid])) low = mid + 1;
      else high = mid;
    }

    const result = new Set<string>();
    const lowerRank = range?.lower ? typeRank(range.lower.value) : null;
    const upperRank = range?.upper ? typeRank(range.upper.value) : null;
    for (let i = low; i < entries.length; i++) {
      const entry = entries[i];
      if (comparePrefix(entry) !== 0) break;
      if (range) {
        const value = entry.key[prefixLength];
        if (range.upper) {
          const bound = compare(value, range.upper.value);
          if (range.upper.inclusive ? bound > 0 : bound >= 0) break;
        }
        // A single bound only matches its own type: stop where the type changes.
        // With both bounds of different types, take the plain key range.
        const rank = typeRank(value);
        if (range.lower && !range.upper && rank !== lowerRank) break;
        if (range.upper && !range.lower && rank !== upperRank) continue;
      }
      result.add(entry.docId);
    }
    return result;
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
    const requested = normalizedSpec(
      { ...requestedIndex(keySpec, options, indexName) },
      Object.keys(options)
    );
    // Text indexes are the same index when their normalized keys are.
    const sameKey = (existing: IndexKeySpec): boolean =>
      isTextKey(existing) && isTextKey(keySpec)
        ? this.keySpecsEqual(normalizeTextKey(existing), normalizeTextKey(keySpec))
        : this.keySpecsEqual(existing, keySpec);
    const sameName = indexes.find((idx) => idx.name === indexName);
    if (sameName) {
      const existing = normalizedSpec(sameName);
      const keysMatch = sameKey(sameName.key);
      if (!keysMatch || !sameIdentity(sameName, options)) {
        throw new MongoServerError(
          `An existing index has the same name as the requested index. When index names are not specified, they are auto generated and can cause conflicts. Please refer to our documentation. Requested index: ${requested}, existing index: ${existing}`,
          86
        );
      }
      if (!sameNonIdentifying(sameName, keySpec, options)) {
        throw new MongoServerError(
          `An equivalent index already exists with the same name but different options. Requested index: ${requested}, existing index: ${existing}`,
          85
        );
      }
      return indexName;
    }
    for (const idx of indexes) {
      if (sameKey(idx.key) && sameIdentity(idx, options)) {
        if (sameNonIdentifying(idx, keySpec, options)) {
          throw new MongoServerError(`Index already exists with a different name: ${idx.name}`, 85);
        }
        throw new MongoServerError(
          `An equivalent index already exists with a different name and options. Requested index: ${requested}, existing index: ${normalizedSpec(idx)}`,
          85
        );
      }
    }
    // A collection has one text index.
    const otherText = isTextKey(keySpec) ? indexes.find((idx) => isTextKey(idx.key)) : undefined;
    if (otherText) {
      throw new MongoServerError(
        `only one text index per collection allowed, found existing text index "${otherText.name}"`,
        67
      );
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
   * The _id index cannot be dropped. Dropping an index that does not exist does nothing
   * (MongoDB 8.3; earlier servers raised IndexNotFound, code 27).
   * @param indexNameOrSpec - Index name or key specification to drop
   * @throws CannotDropIdIndexError if attempting to drop the _id index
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
      return;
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
    return `hashed:${valueKey(normalizedValue)}`;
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
        setOwn(result, field, this.hashValue(normalizedValue, field));
      } else {
        setOwn(result, field, normalizedValue);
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
    // A stored `partialFilterExpression` is not parsed when the index is created, which the
    // server does (finding-cc7a0aa7, a follow-up outside MAN-47): it is evaluated as stored, so
    // the parse tripwire is told it is out of scope rather than left to refuse it.
    markPreparedDeep(filter);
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
   * The keys a document has in an index, for uniqueness: sorted in index order,
   * without repeats, and none when a sparse or partial index skips the document.
   *
   * Each element of an array along a key path is a key of its own, as on the
   * server (MAN-50, see `index-keys.ts`). The exceptions are the `_id` index
   * and any index with a hashed, geo, text or wildcard field, which keep one key:
   * `_id` cannot be an array, and the others have their own key rules.
   * `extractKeyValue`, which the planner uses, is not changed.
   * @throws MongoServerError (171) when two fields hold arrays that cannot share a key
   */
  indexKeysFor<T extends Document>(doc: T, idx: IndexInfo): IndexKey[] {
    const fields = Object.keys(idx.key);
    if (
      idx.partialFilterExpression &&
      !this.matchesPartialFilter(doc, idx.partialFilterExpression)
    ) {
      return [];
    }
    const regular =
      idx.name !== '_id_' && Object.values(idx.key).every((dir) => dir === 1 || dir === -1);
    if (!regular) {
      if (idx.sparse === true && !this.shouldIncludeInSparseIndex(doc, fields)) return [];
      const keyValue = this.extractKeyValue(doc, idx.key);
      return [{ keyStr: valueKey(keyValue), keyValue }];
    }

    const tuples = documentKeys(doc, fields).filter(
      // A sparse index leaves out a key whose every field is absent.
      (key) => !(idx.sparse === true && key.missing.every(Boolean))
    );
    const keyed = new Map<string, { key: IndexKey; values: unknown[] }>();
    for (const { values } of tuples) {
      // `undefined` (the key of an empty array) is not `null`: tag it for the string.
      const keyStr = valueKey(values.map((v) => (v === undefined ? { $undefined: true } : v)));
      if (keyed.has(keyStr)) continue;
      const keyValue: Record<string, unknown> = {};
      fields.forEach((field, i) => setOwn(keyValue, field, values[i]));
      keyed.set(keyStr, { key: { keyStr, keyValue }, values });
    }
    const directions = fields.map((field) => (idx.key[field] === -1 ? -1 : 1));
    return [...keyed.values()]
      .sort((a, b) => {
        for (let i = 0; i < fields.length; i++) {
          const order = compare(a.values[i] ?? null, b.values[i] ?? null) * directions[i];
          if (order !== 0) return order;
        }
        return 0;
      })
      .map((entry) => entry.key);
  }

  /**
   * Add the unique keys of stored documents to `sets` (one set per unique
   * index, already present), skipping the documents named in `excludeIds`.
   * The one place a stored document becomes keys, whether the documents are an
   * array a write already holds or what a streaming read yields.
   */
  private addStoredKeys<T extends Document>(
    sets: Map<string, Set<string>>,
    uniqueIndexes: IndexInfo[],
    docs: Iterable<T>,
    excludeIds: Set<string> = new Set()
  ): void {
    for (const doc of docs) {
      const docId = (doc as { _id?: unknown })._id;
      if (docId !== undefined && excludeIds.size > 0) {
        const idStr = isObjectIdLike(docId) ? docId.toHexString() : String(docId);
        if (excludeIds.has(idStr)) {
          continue;
        }
      }
      for (const idx of uniqueIndexes) {
        let docKeys: IndexKey[];
        try {
          docKeys = this.indexKeysFor(doc, idx);
        } catch (error) {
          // A document already stored with parallel arrays (an older data file)
          // has no keys to clash with; it is not the write's failure.
          if (error instanceof MongoServerError && error.code === 171) continue;
          throw error;
        }
        const keys = sets.get(idx.name)!;
        for (const key of docKeys) keys.add(key.keyStr);
      }
    }
  }

  /**
   * The key state of a collection's stored documents: for each unique index
   * (the _id index included), the keys they hold. `docs` is the collection as
   * one read gave it.
   */
  async buildKeySets<T extends Document>(docs: Iterable<T>): Promise<Map<string, Set<string>>> {
    const indexes = await this.loadIndexes();
    const uniqueIndexes = indexes.filter((idx) => idx.unique || idx.name === '_id_');
    const sets = new Map<string, Set<string>>();
    for (const idx of uniqueIndexes) sets.set(idx.name, new Set());
    this.addStoredKeys(sets, uniqueIndexes, docs);
    return sets;
  }

  /**
   * Like {@link checkUniqueConstraints}, but reports which documents fail:
   * each document is checked against the existing ones and the documents
   * before it that passed (as a bulk insert would apply them).
   *
   * The existing keys come from `existing`: the stored documents (updates,
   * deletes, `$out`), or a {@link KeyState} when the caller holds one (inserts),
   * in which case the keys of the documents accepted here are added to it.
   * Everything after that is one body, so both sources give the same errors.
   * @param stopAtFirst - Stop at the first failure (an ordered write)
   * @returns The failures, by position in `docs`
   */
  async collectWriteErrors<T extends Document>(
    docs: T[],
    existing: T[] | KeyState,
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

    let existingValues: Map<string, Set<string>>;
    if (Array.isArray(existing)) {
      existingValues = new Map();
      if (docs.length > 0) {
        for (const idx of uniqueIndexes) existingValues.set(idx.name, new Set());
        this.addStoredKeys(existingValues, uniqueIndexes, existing, excludeIds);
      }
    } else {
      // Key state: the sets are the stored keys already. The loop below adds
      // the keys of the documents it accepts, so the state ends up as the
      // array source would have after the same write.
      existingValues = existing.sets;
      for (const idx of uniqueIndexes) {
        if (!existingValues.has(idx.name)) {
          throw new Error(`Key state does not cover unique index ${idx.name}`);
        }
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
        let docKeys: IndexKey[];
        try {
          docKeys = this.indexKeysFor(doc, idx);
        } catch (error) {
          if (!(error instanceof MongoServerError)) throw error;
          errors.push({ index: i, error });
          for (const [set, keyStr] of added) set.delete(keyStr);
          if (stopAtFirst) break docLoop;
          continue docLoop;
        }
        const keys = existingValues.get(idx.name)!;
        // The first key (in index order) another document holds is the one reported.
        const clash = docKeys.find((key) => keys.has(key.keyStr));
        if (clash) {
          errors.push({
            index: i,
            error: new DuplicateKeyError(
              this.dbName,
              this.collectionName,
              idx.name,
              idx.key,
              clash.keyValue
            ),
          });
          // This document is not written: take back the keys it added.
          for (const [set, keyStr] of added) set.delete(keyStr);
          if (stopAtFirst) break docLoop;
          continue docLoop;
        }
        for (const key of docKeys) {
          keys.add(key.keyStr);
          added.push([keys, key.keyStr]);
        }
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
    for (const doc of docs) {
      let docKeys: IndexKey[];
      try {
        docKeys = this.indexKeysFor(doc, index);
      } catch (error) {
        if (!(error instanceof MongoServerError)) throw error;
        // As for hashed fields: the scan that feeds the build stopped on it.
        const message = `${this.buildFailedPrefix()}collection scan stopped. totalRecords: 0; durationMillis: 0ms; phase: collection scan; collectionScanPosition: (None); readSource: kNoTimestamp :: caused by :: ${error.message}`;
        throw new MongoServerError(message, error.code as number);
      }
      for (const key of docKeys) {
        if (seen.has(key.keyStr)) {
          const error = new DuplicateKeyError(
            this.dbName,
            this.collectionName,
            index.name,
            index.key,
            key.keyValue
          );
          const message = this.buildFailedPrefix() + error.message;
          error.message = message;
          error.errmsg = message;
          error.errorResponse = { ...error.errorResponse, errmsg: message };
          throw error;
        }
        seen.add(key.keyStr);
      }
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
}
