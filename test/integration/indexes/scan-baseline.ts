/**
 * A full-scan baseline for index tests that does not depend on the query analyzer (MAN-62,
 * finding-e537507b).
 *
 * The index tests used to get their scan by wrapping the filter in `$and: [filter]`, which only
 * scans while `src/query-analyzer.ts` skips `$`-prefixed keys. Teach the analyzer `$and` and both
 * sides would use the index and the tests would compare an index with itself.
 *
 * Here the baseline is a twin collection: a copy of the documents (natural order kept) that never
 * gets a `createIndex`. With no index to plan, there is nothing for any analyzer to use, so the
 * same filter and options run on the twin are a scan whatever the analyzer learns. It also works
 * on real MongoDB (an unindexed collection scans), so the tests stay dual-target.
 *
 * Limit: every collection has the mandatory `_id_` index, the twin included, so a filter on a
 * top-level `_id` is planned on the twin too and is not an independent scan. Those filters are
 * exempt from the canary below; they compare the `_id_` index with itself.
 */
import type { TestCollection, TestDb } from '../../test-harness.ts';

type Doc = { _id: unknown; [field: string]: unknown };

export class ScanBaseline {
  private readonly db: TestDb;
  private readonly pinned = new Set<string>();

  constructor(db: TestDb) {
    this.db = db;
  }

  /**
   * The unindexed twin of `source`, refreshed to hold exactly the documents `source` holds now,
   * so a write between two calls is seen. A sweep that runs many queries on data it does not
   * change in between can `pin` the collection to refresh once.
   */
  async scanOf<T extends Doc>(source: TestCollection<T>): Promise<TestCollection<T>> {
    const name = nameOf(source);
    const twin = this.db.collection<T>(`${name}__scan`);
    if (this.pinned.has(name)) return twin;
    const docs = await source.find({}).toArray();
    await twin.deleteMany({});
    if (docs.length > 0) await twin.insertMany(docs);
    return twin;
  }

  /** Refresh the twin now and keep it as is until `unpin`: the data must not change meanwhile. */
  async pin<T extends Doc>(source: TestCollection<T>): Promise<void> {
    this.pinned.delete(nameOf(source));
    await this.scanOf(source);
    this.pinned.add(nameOf(source));
  }

  unpin(source: TestCollection<Doc>): void {
    this.pinned.delete(nameOf(source));
  }
}

function nameOf(collection: object): string {
  return (collection as { collectionName: string }).collectionName;
}

/**
 * Index lookups a MangoDB collection has made (a test hook on its IndexManager, not API); null
 * on MongoDB, where there is no such counter.
 */
export function indexLookups(collection: TestCollection<Doc> | object): number | null {
  const manager = (collection as { indexManager?: { indexLookupCount: number } }).indexManager;
  return manager ? manager.indexLookupCount : null;
}

/**
 * Run `fn` (a query with `filter`) on the twin and, on MangoDB, assert it did no index lookup:
 * the canary that the baseline really is a scan, true with any analyzer because the twin has no
 * index to look up. A filter on a top-level `_id` is exempt (see the limit above).
 */
export async function scanOnTwin<R>(
  twin: TestCollection<Doc> | object,
  filter: Record<string, unknown>,
  label: string,
  fn: () => Promise<R>
): Promise<R> {
  const before = indexLookups(twin);
  const result = await fn();
  const after = indexLookups(twin);
  const usesIdIndex = Object.prototype.hasOwnProperty.call(filter, '_id');
  if (before !== null && after !== before && !usesIdIndex) {
    throw new Error(`the scan baseline used an index (${before} -> ${after} lookups): ${label}`);
  }
  return result;
}
