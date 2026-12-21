import {
  applyProjection,
  getValueByPath,
  compareValuesForSort,
  plannerErrorMessage,
  projectionMode,
  type ProjectionSpec,
} from './utils.ts';
import { Readable } from 'node:stream';
import { MongoServerError, MongoCursorInUseError, MongoInvalidArgumentError } from './errors.ts';
import { GeoIndexRequiredError } from './geo/errors.ts';
import type { IndexInfo } from './types.ts';

type Document = Record<string, unknown>;
type MetaSort = { $meta: 'textScore' };
type SortSpec = Record<string, 1 | -1 | MetaSort>;
type HintSpec = string | Record<string, unknown>;

/**
 * Symbol key for storing text search scores on documents.
 * This is shared with MangoCollection.
 */
const TEXT_SCORE_KEY = Symbol.for('mangodb.textScore');

/**
 * Get text score from a document.
 * @param doc - Document that may have a text score attached
 * @returns The text score, or undefined if not set
 */
export function getTextScore<D extends Document>(doc: D): number | undefined {
  return (doc as Record<symbol, number>)[TEXT_SCORE_KEY];
}

/**
 * Check if a sort value is a $meta operator.
 */
function isMetaSort(value: unknown): value is MetaSort {
  return (
    typeof value === 'object' &&
    value !== null &&
    '$meta' in value &&
    (value as MetaSort).$meta === 'textScore'
  );
}

/**
 * Function to validate an index hint.
 * Returns true if the hint is valid, false otherwise.
 */
export type HintValidator = (hint: HintSpec) => Promise<boolean>;

/**
 * IndexCursor represents a cursor over index information.
 * Provides a minimal cursor API for listIndexes() compatibility with the MongoDB driver.
 * Used to iterate over database indexes returned by collection.listIndexes().
 *
 * @example
 * ```typescript
 * const indexCursor = collection.listIndexes();
 * const indexes = await indexCursor.toArray();
 * console.log(indexes); // [{ v: 2, key: { _id: 1 }, name: '_id_' }, ...]
 * ```
 */
export class IndexCursor {
  private readonly fetchIndexes: () => Promise<IndexInfo[]>;

  /**
   * Creates a new IndexCursor instance.
   *
   * @param fetchIndexes - Function that returns a promise resolving to an array of index information
   */
  constructor(fetchIndexes: () => Promise<IndexInfo[]>) {
    this.fetchIndexes = fetchIndexes;
  }

  /**
   * Returns all indexes as an array.
   * Executes the fetch operation and returns the complete list of indexes.
   *
   * @returns Promise resolving to an array of index information objects
   *
   * @example
   * ```typescript
   * const indexes = await indexCursor.toArray();
   * indexes.forEach(index => {
   *   console.log(`Index: ${index.name}, Keys: ${JSON.stringify(index.key)}`);
   * });
   * ```
   */
  async toArray(): Promise<IndexInfo[]> {
    return this.fetchIndexes();
  }
}

/**
 * MangoCursor represents a cursor over query results.
 * It mirrors the Cursor API from the official MongoDB driver, providing chainable methods
 * for sorting, limiting, skipping, and projecting query results.
 *
 * @template T - The document type (defaults to generic Document)
 *
 * @example
 * ```typescript
 * const cursor = collection.find({ status: 'active' });
 * const results = await cursor
 *   .sort({ createdAt: -1 })
 *   .skip(10)
 *   .limit(5)
 *   .toArray();
 * ```
 */
/**
 * Options for MangoCursor constructor.
 */
export interface CursorOptions {
  /** If true, documents are pre-sorted by geo distance and should not be re-sorted */
  geoSorted?: boolean;
  /** `<db>.<collection>`, used in planner error messages */
  namespace?: string;
  /** The find filter, used in planner error messages */
  filter?: Record<string, unknown>;
  /**
   * Where iteration reads the filtered documents from without materializing
   * the collection. Yields the documents matching the filter, unsorted and in
   * file order, as the cursor is pulled. Resolves null when this query cannot
   * be streamed (an index plan applies, `$text`): the cursor then runs the
   * ordinary materialized pipeline once and iterates the result.
   */
  streamSource?: () => Promise<AsyncGenerator<unknown> | null>;
}

export class MangoCursor<T extends Document = Document> {
  private readonly fetchDocuments: () => Promise<T[]>;
  private sortSpec: SortSpec | null = null;
  private limitValue: number | null = null;
  private skipValue: number | null = null;
  private projectionSpec: ProjectionSpec | null = null;
  private hintSpec: HintSpec | null = null;
  private readonly hintValidator: HintValidator | null = null;
  private readonly geoSorted: boolean = false;
  private readonly namespace?: string;
  private readonly filter?: Record<string, unknown>;
  private readonly streamSource?: () => Promise<AsyncGenerator<unknown> | null>;

  // ---- Iteration state. Nothing here is touched by a plain toArray(). ----
  /** True from the first next()/hasNext()/iteration; modifiers are refused after. */
  private started = false;
  private closedFlag = false;
  private opening: Promise<void> | null = null;
  /** The open stream of matching documents, when this query streams. */
  private source: AsyncGenerator<unknown> | null = null;
  /** The materialized result, when it does not stream, and the read position in it. */
  private buffered: T[] | null = null;
  private bufferedPos = 0;
  /** A document read by hasNext() and not yet handed out by next(). */
  private peeked: T | null = null;
  private skipLeft = 0;
  private emitted = 0;

  /**
   * Creates a new MangoCursor instance.
   *
   * @param fetchDocuments - Function that returns a promise resolving to an array of documents
   * @param projection - Optional projection specification to apply to all results
   * @param hintValidator - Optional function to validate index hints
   * @param options - Optional cursor options
   */
  constructor(
    fetchDocuments: () => Promise<T[]>,
    projection?: ProjectionSpec | null,
    hintValidator?: HintValidator | null,
    options?: CursorOptions
  ) {
    this.fetchDocuments = fetchDocuments;
    this.projectionSpec = projection || null;
    this.hintValidator = hintValidator || null;
    this.geoSorted = options?.geoSorted ?? false;
    this.namespace = options?.namespace;
    this.filter = options?.filter;
    this.streamSource = options?.streamSource;
  }

  /** Sort, limit, skip and hint cannot change a cursor that has begun to be read. */
  private assertNotStarted(): void {
    if (this.started) {
      throw new MongoCursorInUseError();
    }
  }

  /**
   * Sorts the query results by the specified fields.
   * Multiple fields can be specified for multi-level sorting.
   * Returns this cursor for chaining.
   *
   * @param spec - Sort specification where keys are field names and values are 1 (ascending) or -1 (descending)
   * @returns This cursor instance for method chaining
   *
   * @example
   * ```typescript
   * // Sort by age descending, then name ascending
   * cursor.sort({ age: -1, name: 1 });
   *
   * // Sort by single field
   * cursor.sort({ createdAt: -1 });
   *
   * // Sort by text search score (for $text queries)
   * cursor.sort({ score: { $meta: "textScore" } });
   * ```
   */
  sort(spec: SortSpec): MangoCursor<T> {
    this.assertNotStarted();
    this.sortSpec = spec;
    return this;
  }

  /**
   * Limits the number of documents returned by the query.
   * Negative values are treated as positive (MongoDB 3.2+ behavior).
   * A limit of 0 means no limit and returns all documents.
   * Returns this cursor for chaining.
   *
   * @param n - Maximum number of documents to return (0 for no limit)
   * @returns This cursor instance for method chaining
   *
   * @example
   * ```typescript
   * // Return at most 10 documents
   * cursor.limit(10);
   *
   * // Remove any previous limit (return all)
   * cursor.limit(0);
   *
   * // Negative values are treated as positive
   * cursor.limit(-5); // Same as limit(5)
   * ```
   */
  limit(n: number): MangoCursor<T> {
    this.assertNotStarted();
    const absN = Math.abs(n);
    // limit(0) means no limit in MongoDB
    this.limitValue = absN === 0 ? null : absN;
    return this;
  }

  /**
   * Skips the first n documents in the query results.
   * Useful for pagination when combined with limit().
   * Returns this cursor for chaining.
   *
   * A negative value fails when the cursor is executed (as on the server).
   *
   * @param n - Number of documents to skip (must be non-negative)
   * @returns This cursor instance for method chaining
   *
   * @example
   * ```typescript
   * // Skip the first 20 documents (e.g., for pagination)
   * cursor.skip(20).limit(10);
   *
   * // Page 3 with 10 items per page
   * const page = 3;
   * const pageSize = 10;
   * cursor.skip((page - 1) * pageSize).limit(pageSize);
   * ```
   */
  skip(n: number): MangoCursor<T> {
    this.assertNotStarted();
    this.skipValue = n;
    return this;
  }

  /**
   * Forces the query to use a specific index.
   * The hint can be an index name (string) or a key pattern (object).
   * Returns this cursor for chaining.
   *
   * @param indexHint - Index name or key pattern to use
   * @returns This cursor instance for method chaining
   *
   * @example
   * ```typescript
   * // Hint by index name
   * cursor.hint("email_1");
   *
   * // Hint by key pattern
   * cursor.hint({ email: 1 });
   *
   * // $natural hint for collection scan order
   * cursor.hint({ $natural: 1 });  // Forward scan
   * cursor.hint({ $natural: -1 }); // Reverse scan
   * ```
   */
  hint(indexHint: string | Record<string, unknown>): MangoCursor<T> {
    this.assertNotStarted();
    this.hintSpec = indexHint;
    return this;
  }

  /**
   * Executes the query and returns all matching documents as an array.
   * Applies all cursor modifiers in the following order:
   * 1. Hint validation - Validates the specified index exists
   * 2. $natural hint - Applies reverse scan if $natural: -1
   * 3. Sort - Orders documents by specified fields
   * 4. Skip - Skips the first n documents
   * 5. Limit - Restricts the number of documents returned
   * 6. Projection - Shapes the documents by including/excluding fields
   *
   * @returns Promise resolving to an array of documents matching the query and cursor options
   * @throws MongoServerError if skip is negative, the projection mixes inclusion and
   *   exclusion, or the hint specifies a non-existent index
   *
   * @example
   * ```typescript
   * // Simple query
   * const users = await collection.find({ active: true }).toArray();
   *
   * // With cursor modifiers
   * const recentPosts = await collection
   *   .find({ published: true })
   *   .sort({ createdAt: -1 })
   *   .limit(10)
   *   .toArray();
   *
   * // Pagination example
   * const page2 = await collection
   *   .find({})
   *   .sort({ _id: 1 })
   *   .skip(20)
   *   .limit(20)
   *   .toArray();
   * ```
   */
  async toArray(): Promise<T[]> {
    // Once iteration has begun (or the cursor was closed) this is the rest of
    // the iteration, as on the driver; a cursor never iterated just runs.
    if (this.started || this.closedFlag) {
      return this.drain();
    }
    await this.validate();
    return this.materialize();
  }

  /**
   * Checks that can fail a query before it reads anything: negative skip, a
   * mixed projection, an unknown hint. Run at the first read, as on the server.
   */
  private async validate(): Promise<void> {
    if (this.skipValue !== null && this.skipValue < 0) {
      throw new MongoServerError(
        `BSON field 'skip' value must be >= 0, actual value '${this.skipValue}'`,
        2
      );
    }
    if (this.projectionSpec) {
      projectionMode(this.projectionSpec);
    }

    // Validate hint if specified (but not for $natural which is always valid)
    if (this.hintSpec) {
      const isNaturalHint = typeof this.hintSpec === 'object' && '$natural' in this.hintSpec;

      if (!isNaturalHint && this.hintValidator) {
        const isValid = await this.hintValidator(this.hintSpec);
        if (!isValid) {
          throw new MongoServerError(
            plannerErrorMessage(
              this.describeQuery(),
              'hint provided does not correspond to an existing index'
            ),
            2
          );
        }
      }
    }
  }

  /**
   * The materialized pipeline: fetch every candidate document, then hint,
   * sort, skip, limit and project them. Always correct; the streaming path
   * must produce exactly what this does.
   */
  private async materialize(): Promise<T[]> {
    let docs: T[];
    try {
      docs = await this.fetchDocuments();
    } catch (err) {
      if (err instanceof GeoIndexRequiredError) {
        throw new GeoIndexRequiredError(
          err.operator,
          plannerErrorMessage(this.describeQuery(), 'unable to find index for $geoNear query')
        );
      }
      throw err;
    }

    // Handle $natural hint for scan direction
    if (this.hintSpec && typeof this.hintSpec === 'object' && '$natural' in this.hintSpec) {
      const direction = this.hintSpec.$natural;
      if (direction === -1) {
        docs = [...docs].reverse();
      }
    }

    // Apply sort (skip if geoSorted and no explicit sort was requested)
    // For geo queries, documents are pre-sorted by distance
    if (this.sortSpec) {
      const sortFields = Object.entries(this.sortSpec) as [string, 1 | -1 | MetaSort][];
      docs = [...docs].sort((a, b) => {
        for (const [field, directionOrMeta] of sortFields) {
          // Handle $meta: "textScore" sort - sort by text score descending
          if (isMetaSort(directionOrMeta)) {
            const aScore = getTextScore(a) ?? 0;
            const bScore = getTextScore(b) ?? 0;
            // Text score sort is descending (higher score = better match = comes first)
            if (bScore !== aScore) {
              return bScore - aScore;
            }
          } else {
            const direction = directionOrMeta;
            const aValue = getValueByPath(a, field);
            const bValue = getValueByPath(b, field);
            // Use direction-aware comparison for proper array handling
            const comparison = compareValuesForSort(aValue, bValue, direction);
            if (comparison !== 0) {
              return direction === 1 ? comparison : -comparison;
            }
          }
        }
        return 0;
      });
    }
    // Note: if geoSorted is true and no sortSpec, docs are already sorted by distance

    // Apply skip
    if (this.skipValue !== null && this.skipValue > 0) {
      docs = docs.slice(this.skipValue);
    }

    // Apply limit
    if (this.limitValue !== null) {
      docs = docs.slice(0, this.limitValue);
    }

    return docs.map((doc) => this.project(doc));
  }

  /** Apply the projection, passing the text score as metadata. */
  private project(doc: T): T {
    if (!this.projectionSpec) return doc;
    const textScore = getTextScore(doc);
    return applyProjection(
      doc,
      this.projectionSpec,
      textScore !== undefined ? { textScore } : undefined
    );
  }

  // ==================== Iteration ====================

  /** Whether this cursor's query may read from the stream rather than the array. */
  private canStream(): boolean {
    if (!this.streamSource || this.sortSpec || this.geoSorted) return false;
    const natural =
      this.hintSpec && typeof this.hintSpec === 'object' && '$natural' in this.hintSpec
        ? this.hintSpec.$natural
        : null;
    return natural !== -1;
  }

  /**
   * First read: validate, then either open the stream or materialize. Runs once.
   * Validation errors surface here, at the first next(), as they do at toArray().
   */
  private ensureOpen(): Promise<void> {
    if (!this.opening) {
      this.opening = this.open().catch((err: unknown) => {
        this.opening = null;
        throw err;
      });
    }
    return this.opening;
  }

  private async open(): Promise<void> {
    await this.validate();
    if (this.canStream()) {
      const source = await this.streamSource!();
      if (source) {
        this.source = source;
        this.skipLeft = this.skipValue ?? 0;
        return;
      }
    }
    this.buffered = await this.materialize();
    this.bufferedPos = 0;
  }

  /** Release the stream (and with it the file handle) and end the cursor. */
  private async finish(): Promise<void> {
    this.closedFlag = true;
    this.peeked = null;
    this.buffered = null;
    const source = this.source;
    this.source = null;
    if (source) {
      await source.return(undefined);
    }
  }

  private async pull(): Promise<T | null> {
    if (this.closedFlag) return null;
    this.started = true;
    await this.ensureOpen();
    if (this.closedFlag) return null; // closed while opening

    if (this.buffered) {
      if (this.bufferedPos < this.buffered.length) {
        return this.buffered[this.bufferedPos++]!;
      }
      await this.finish();
      return null;
    }

    const source = this.source!;
    try {
      for (;;) {
        const result = await source.next();
        if (result.done) {
          await this.finish();
          return null;
        }
        if (this.skipLeft > 0) {
          this.skipLeft--;
          continue;
        }
        this.emitted++;
        const doc = this.project(result.value as T);
        // Stop reading the file the moment the limit is met, not on the next pull.
        if (this.limitValue !== null && this.emitted >= this.limitValue) {
          await this.finish();
        }
        return doc;
      }
    } catch (err) {
      await this.finish().catch(() => undefined);
      throw err;
    }
  }

  private async drain(): Promise<T[]> {
    const out: T[] = [];
    for (let doc = await this.next(); doc !== null; doc = await this.next()) {
      out.push(doc);
    }
    return out;
  }

  /**
   * The next document, or null when there are no more.
   *
   * Unlike toArray(), this reads the file as it goes. A plain scan (no sort,
   * no index plan, no `$text`, not geo) holds one document at a time and stops
   * reading once `skip + limit` matches are found. Everything else is
   * materialized by the first call and handed out from the array.
   *
   * No lock is held between calls. The cursor reads the collection as it was
   * when the first document was read; later writes are not seen.
   */
  async next(): Promise<T | null> {
    if (this.peeked !== null) {
      const doc = this.peeked;
      this.peeked = null;
      return doc;
    }
    return this.pull();
  }

  /** Whether another document is available. Reads one ahead; does not consume it. */
  async hasNext(): Promise<boolean> {
    if (this.peeked !== null) return true;
    const doc = await this.pull();
    if (doc === null) return false;
    this.peeked = doc;
    return true;
  }

  /** True once the cursor is exhausted, has met its limit, or was closed. */
  get closed(): boolean {
    return this.closedFlag;
  }

  /**
   * Stop reading and release the file handle. Safe to call more than once, or
   * before the first read; after it next() returns null and iteration yields
   * nothing. Breaking out of `for await`, reaching the end, reaching the
   * limit and destroying stream() all close the cursor; a cursor abandoned
   * part-way without any of these keeps its file handle open until the
   * process exits.
   */
  async close(): Promise<void> {
    if (this.opening) {
      await this.opening.catch(() => undefined);
    }
    await this.finish();
  }

  /**
   * Call `iterator` for each remaining document. Returning `false` from it
   * stops the loop (and closes the cursor).
   */
  async forEach(iterator: (doc: T) => boolean | void | Promise<boolean | void>): Promise<void> {
    if (typeof iterator !== 'function') {
      throw new MongoInvalidArgumentError('Argument "iterator" must be a function');
    }
    for await (const doc of this) {
      if ((await iterator(doc)) === false) break;
    }
  }

  /**
   * The remaining documents as an object-mode Readable. The consumer's pace
   * sets the read pace (the stream's high-water mark is one document), and
   * destroying the stream closes the cursor.
   */
  stream(): Readable {
    const readable = Readable.from(this);
    readable.once('close', () => {
      void this.close();
    });
    return readable;
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<T, void, undefined> {
    if (this.closedFlag) return;
    try {
      for (let doc = await this.next(); doc !== null; doc = await this.next()) {
        yield doc;
      }
    } finally {
      if (!this.closedFlag) await this.close();
    }
  }

  /**
   * Describe this query the way the server prints it in planner errors.
   */
  private describeQuery() {
    return {
      namespace: this.namespace,
      filter: this.filter,
      sort: this.sortSpec,
      projection: this.projectionSpec,
      limit: this.limitValue,
      skip: this.skipValue,
    };
  }
}
