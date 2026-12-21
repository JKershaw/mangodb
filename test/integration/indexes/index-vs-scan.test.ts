/**
 * An indexed query returns exactly what a full collection scan returns (MAN-54).
 *
 * The index path may only narrow the candidates; the rows (and their order)
 * must equal a scan's for every index shape and query. Each check runs the
 * filter on the collection and on an unindexed twin of it (`scan-baseline.ts`),
 * which is a full scan whatever the query analyzer plans (it used to be the
 * filter wrapped in `$and`, which only scanned while the analyzer skipped
 * `$`-keys). On MongoDB the twin is an unindexed collection, which scans too.
 *
 * Two parts:
 * 1. Named regressions: the bugs the generator found or the ticket reported,
 *    each also asserting that the index path was really taken, so a test that
 *    scans on both sides cannot pass for the wrong reason.
 * 2. A generated sweep over documents, index shapes and queries, with a seeded
 *    PRNG so a failure is reproducible: `INDEX_SCAN_SEED=<seed> npm test`.
 *
 * Against MongoDB both sides are the server's answer, so the sweep passes
 * trivially there and only proves the generated filters are legal. Row order
 * without a sort is the server's choice, so on MongoDB only sorted queries
 * compare order and the natural-order checks are skipped.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { ObjectId } from 'bson';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { ScanBaseline, scanOnTwin } from './scan-baseline.ts';

type Doc = { _id: unknown; [field: string]: unknown };
type Filter = Record<string, unknown>;
type Options = { sort?: Record<string, number>; skip?: number; limit?: number };

const SEED = Number(process.env.INDEX_SCAN_SEED ?? 54);
const SCENARIOS = 60;
const QUERIES_PER_SCENARIO = 40;

// ==================== helpers ====================

function idKey(id: unknown): string {
  return `${id instanceof Date ? 'date' : typeof id}:${String(id)}`;
}

async function run(
  collection: TestCollection<Doc>,
  filter: Filter,
  options: Options = {}
): Promise<string[]> {
  const docs = await collection.find(filter as Partial<Doc>, options).toArray();
  return docs.map((d) => idKey(d._id));
}

/**
 * Index lookups this client has made on a collection. MangoDB only (the hook
 * is a counter on the collection's IndexManager, not public API); null on
 * MongoDB, where the assertions on it are skipped.
 */
function lookupCount(collection: TestCollection<Doc>): number | null {
  if (isMongoDBMode()) return null;
  return (collection as unknown as { indexManager: { indexLookupCount: number } }).indexManager
    .indexLookupCount;
}

/** Set in `before`: the twin factory for this run's database. */
let baseline: ScanBaseline;

type Expect = 'index' | 'scan' | 'either';

/**
 * Assert the indexed form returns what the scan form does: the same rows in
 * the same order (MangoDB), or the same rows (MongoDB, which picks its own
 * order without a sort). `expect` says whether the index path must be taken.
 */
async function assertSameAsScan(
  collection: TestCollection<Doc>,
  filter: Filter,
  options: Options = {},
  expect: Expect = 'either',
  label = JSON.stringify(filter)
): Promise<string[]> {
  const before = lookupCount(collection);
  const indexed = await run(collection, filter, options);
  const after = lookupCount(collection);
  const twin = await baseline.scanOf(collection);
  const scanned = await scanOnTwin(twin, filter, label, () => run(twin, filter, options));
  if (isMongoDBMode()) {
    assert.deepStrictEqual(
      options.sort ? indexed : [...indexed].sort(),
      options.sort ? scanned : [...scanned].sort(),
      `indexed result must match the scan: ${label}`
    );
  } else {
    assert.deepStrictEqual(indexed, scanned, `indexed result must match the scan: ${label}`);
    if (expect === 'index') {
      assert.strictEqual(after, before! + 1, `expected the index path to be taken: ${label}`);
    } else if (expect === 'scan') {
      assert.strictEqual(after, before, `expected a scan, not an index lookup: ${label}`);
    }
  }
  return indexed;
}

// ==================== seeded generator ====================

/** mulberry32: small deterministic PRNG. */
function makeRandom(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

class Gen {
  private readonly next: () => number;
  constructor(seed: number) {
    this.next = makeRandom(seed);
  }
  float(): number {
    return this.next();
  }
  int(n: number): number {
    return Math.floor(this.next() * n);
  }
  chance(p: number): boolean {
    return this.next() < p;
  }
  pick<T>(items: readonly T[]): T {
    return items[this.int(items.length)];
  }

  /** A value of any type the index must keep apart from the others. */
  scalar(): unknown {
    const r = this.int(100);
    if (r < 30) return this.pick([-3, -1, 0, -0, 1, 2, 3, 5, 10, 100, 1e9, -2.5, 0.5]);
    if (r < 45) return this.pick(['', 'a', 'b', 'email', 'x', 'zz', '10', 'A']);
    if (r < 52) return this.pick([true, false]);
    if (r < 62) return new Date(this.pick([0, 1000, 86400000, 1.7e12, 1.8e12]));
    if (r < 70) return new ObjectId(this.pick(['1', '2', '3']).padStart(24, '0'));
    if (r < 78) return null;
    if (r < 80) return NaN;
    return this.pick([0, 1, 2, 'a', 'b']);
  }

  /** A stored field value: mostly scalars, sometimes an array or document. */
  stored(): unknown {
    const r = this.int(100);
    if (r < 84) return this.scalar();
    if (r < 90) {
      return this.pick<unknown[]>([[], [1], [1, 10], ['a', 'b'], [[1]], [null], [1, 'a'], [0, 2]]);
    }
    return this.pick<unknown>([{ x: 1, y: 2 }, { y: 2, x: 1 }, { x: 1 }, {}]);
  }

  id(n: number): unknown {
    switch (n % 4) {
      case 0:
        return `s${n}`;
      case 1:
        return n;
      case 2:
        return new ObjectId(String(n).padStart(24, '0'));
      default:
        return new Date(1.6e12 + n * 1000);
    }
  }

  doc(n: number): Doc {
    const doc: Doc = { _id: this.id(n) };
    for (const field of ['a', 'b', 'c']) {
      if (this.chance(0.88)) doc[field] = this.stored();
    }
    const r = this.int(100);
    if (r < 65) {
      const nested: Record<string, unknown> = {};
      if (this.chance(0.85)) nested.x = this.stored();
      if (this.chance(0.5)) nested.y = this.stored();
      doc.n = nested;
    } else if (r < 75) {
      doc.n = this.scalar();
    } else if (r < 85) {
      doc.n = [{ x: this.scalar() }, { x: this.scalar() }];
    }
    // MongoDB refuses to index a document with arrays in two fields of one
    // compound index ("cannot index parallel arrays"), so keep at most one
    // array-bearing field per document; the rest become null.
    let arrays = 0;
    for (const field of ['a', 'b', 'c', 'n']) {
      const value = doc[field];
      const holdsArray =
        Array.isArray(value) ||
        (typeof value === 'object' &&
          value !== null &&
          Object.values(value).some((v) => Array.isArray(v)));
      if (holdsArray && ++arrays > 1) doc[field] = null;
    }
    return doc;
  }
}

const INDEX_SHAPES: Array<{ key: Record<string, 1 | -1>; options?: Record<string, unknown> }> = [
  { key: { a: 1 } },
  { key: { a: -1 } },
  { key: { a: 1, b: 1 } },
  { key: { b: 1, a: -1 } },
  { key: { a: 1, b: 1, c: 1 } },
  { key: { a: -1, b: 1, c: -1 } },
  { key: { 'n.x': 1 } },
  { key: { 'n.x': 1, a: 1 } },
  { key: { b: 1 }, options: { sparse: true } },
  { key: { a: 1, _id: 1 }, options: { unique: true } },
  { key: { c: 1 }, options: { partialFilterExpression: { b: { $exists: true } } } },
  { key: { _id: -1, a: 1 } },
];

const FIELDS = ['a', 'b', 'c', 'n.x', '_id'] as const;

function docValue(doc: Doc, path: string): unknown {
  let current: unknown = doc;
  for (const segment of path.split('.')) {
    if (current === null || typeof current !== 'object' || Array.isArray(current)) return null;
    current = (current as Record<string, unknown>)[segment];
  }
  return current === undefined ? null : current;
}

function fieldCondition(gen: Gen, docs: Doc[], field: string): unknown {
  // Half the operands come from real documents so queries actually hit rows
  const operand = (): unknown =>
    gen.chance(0.5) && docs.length > 0 ? docValue(gen.pick(docs), field) : gen.scalar();
  const range = (): Record<string, unknown> => {
    const ops = ['$gt', '$gte', '$lt', '$lte'];
    const cond: Record<string, unknown> = {};
    const count = gen.chance(0.6) ? 1 : 2;
    while (Object.keys(cond).length < count) cond[gen.pick(ops)] = operand();
    // Both bounds of one side together: `$gt` with `$gte`, `$lt` with `$lte`
    if (gen.chance(0.15))
      return gen.chance(0.5)
        ? { $gt: operand(), $gte: operand() }
        : { $lt: operand(), $lte: operand() };
    return cond;
  };
  const r = gen.int(100);
  if (r < 28) return operand();
  if (r < 33) return { $eq: operand() };
  if (r < 38) return { $in: [operand()] };
  if (r < 46) return { $in: [operand(), operand(), operand()] };
  if (r < 78) return range();
  if (r < 83) return { $ne: operand() };
  if (r < 86) return { $nin: [operand(), operand()] };
  if (r < 90) return { $regex: gen.pick(['^a', 'e', '^$', 'z+']) };
  if (r < 93) return gen.pick([/^a/, /m/]);
  if (r < 96) return { $exists: gen.chance(0.5) };
  if (r < 98) return { $gt: operand(), $lt: operand() };
  return { $in: [/^a/, operand()] };
}

function generateFilter(gen: Gen, docs: Doc[], index: { key: Record<string, number> }): Filter {
  const filter: Filter = {};
  if (gen.chance(0.55)) {
    // Aim at the index: equality on a prefix of its fields, then a range or equality
    const fields = Object.keys(index.key);
    const prefix = gen.int(fields.length + 1);
    const anchor = docs.length > 0 ? gen.pick(docs) : null;
    for (let i = 0; i < prefix; i++) {
      filter[fields[i]] = anchor && gen.chance(0.8) ? docValue(anchor, fields[i]) : gen.scalar();
    }
    if (prefix < fields.length && gen.chance(0.8)) {
      filter[fields[prefix]] = fieldCondition(gen, docs, fields[prefix]);
    }
    // Sometimes skip a leading field: a range on a non-leading field alone
    if (gen.chance(0.2) && fields.length > 1) {
      delete filter[fields[0]];
      filter[fields[1]] = fieldCondition(gen, docs, fields[1]);
    }
  }
  const extra = gen.int(3);
  for (let i = 0; i < extra; i++) {
    const field = gen.pick(FIELDS);
    if (!(field in filter)) filter[field] = fieldCondition(gen, docs, field);
  }
  if (Object.keys(filter).length === 0) filter[gen.pick(FIELDS)] = fieldCondition(gen, docs, 'a');

  const wrap = gen.int(100);
  if (wrap < 8) {
    // A top-level $and next to indexed fields must still apply
    const field = gen.pick(FIELDS);
    filter.$and = [{ [field]: fieldCondition(gen, docs, field) }];
  } else if (wrap < 12) {
    const field = gen.pick(FIELDS);
    filter.$or = [{ [field]: fieldCondition(gen, docs, field) }, { b: gen.scalar() }];
  } else if (wrap < 15) {
    const field = gen.pick(FIELDS);
    filter.$nor = [{ [field]: fieldCondition(gen, docs, field) }];
  }
  return filter;
}

// ==================== tests ====================

describe(`Index results match a scan (${getTestModeName()})`, () => {
  let client: TestClient;
  let peer: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    baseline = new ScanBaseline(client.db(dbName));
    peer = result.openPeerClient();
    await peer.connect();
  });

  after(async () => {
    await cleanup();
  });

  describe('named regressions', () => {
    const t0 = new Date('2026-01-01T00:00:00Z');
    const later = new Date('2026-01-02T00:00:00Z');
    const earlier = new Date('2025-12-31T00:00:00Z');

    it('finds a range on the field after an equality prefix (rate-limit shape)', async () => {
      const c = client.db(dbName).collection<Doc>('rate_limit');
      await c.createIndex({ prefix: 1, key: 1, at: 1 });
      await c.insertMany([
        { _id: 'old', prefix: 'email', key: 'x', at: earlier },
        { _id: 'new', prefix: 'email', key: 'x', at: later },
        { _id: 'other-key', prefix: 'email', key: 'y', at: later },
        { _id: 'other-prefix', prefix: 'sms', key: 'x', at: later },
      ]);
      const filter = { prefix: 'email', key: 'x', at: { $gt: t0 } };
      assert.deepStrictEqual(await assertSameAsScan(c, filter, {}, 'index'), ['string:new']);
      await assertSameAsScan(c, { prefix: 'email', key: 'x', at: { $lte: t0 } }, {}, 'index');
      await assertSameAsScan(
        c,
        { prefix: 'email', key: 'x', at: { $gt: t0, $lt: later } },
        {},
        'index'
      );
      await assertSameAsScan(c, { prefix: 'email', key: 'x' }, {}, 'index');
      await assertSameAsScan(c, { prefix: 'email' }, {}, 'index');
      const one = await c.findOne(filter as Partial<Doc>);
      assert.strictEqual(one?._id, 'new');
    });

    it('applies a range on a non-leading field only through its prefix', async () => {
      const c = client.db(dbName).collection<Doc>('non_leading');
      await c.createIndex({ a: 1, b: 1 });
      await c.insertMany([
        { _id: 1, a: 1, b: 5 },
        { _id: 2, a: 2, b: 5 },
        { _id: 3, a: 1, b: 1 },
      ]);
      // No equality on `a`: the index cannot answer this, a scan does
      assert.deepStrictEqual(await assertSameAsScan(c, { b: { $gt: 2 } }, {}, 'scan'), [
        'number:1',
        'number:2',
      ]);
      await assertSameAsScan(c, { a: 1, b: { $gt: 2 } }, {}, 'index');
    });

    it('keeps a top-level $and that sits next to an indexed field', async () => {
      const c = client.db(dbName).collection<Doc>('and_sibling');
      await c.createIndex({ k: 1 });
      await c.insertMany([
        { _id: 1, k: 1 },
        { _id: 2, k: 5 },
      ]);
      assert.deepStrictEqual(
        await assertSameAsScan(c, { k: 1, $and: [{ k: 5 }] }, {}, 'index'),
        []
      );
      await assertSameAsScan(c, { k: { $gte: 1 }, $and: [{ k: { $lt: 5 } }] }, {}, 'index');
    });

    it('applies both bounds when $gt and $gte (or $lt and $lte) are given together', async () => {
      const c = client.db(dbName).collection<Doc>('overlapping_bounds');
      await c.createIndex({ k: 1 });
      await c.insertMany([1, 2, 3, 4, 5, 6].map((k) => ({ _id: k, k })));
      assert.deepStrictEqual(await assertSameAsScan(c, { k: { $gt: 1, $gte: 5 } }, {}, 'index'), [
        'number:5',
        'number:6',
      ]);
      assert.deepStrictEqual(await assertSameAsScan(c, { k: { $gte: 5, $gt: 1 } }, {}, 'index'), [
        'number:5',
        'number:6',
      ]);
      assert.deepStrictEqual(await assertSameAsScan(c, { k: { $lt: 5, $lte: 1 } }, {}, 'index'), [
        'number:1',
      ]);
    });

    it('does not return rows of another type for a range', async () => {
      const c = client.db(dbName).collection<Doc>('cross_type');
      await c.createIndex({ k: 1 });
      await c.insertMany([
        { _id: 1, k: 5 },
        { _id: 2, k: 'abc' },
        { _id: 3, k: null },
        { _id: 4, k: true },
        { _id: 5, k: new Date(1e12) },
        { _id: 6 },
        { _id: 7, k: 50 },
      ]);
      assert.deepStrictEqual(await assertSameAsScan(c, { k: { $gt: 1 } }, {}, 'index'), [
        'number:1',
        'number:7',
      ]);
      await assertSameAsScan(c, { k: { $lt: 10 } }, {}, 'index');
      await assertSameAsScan(c, { k: { $gte: false } }, {}, 'index');
      await assertSameAsScan(c, { k: { $gt: new Date(0) } }, {}, 'index');
      await assertSameAsScan(c, { k: { $gt: 'a' } }, {}, 'index');
      await assertSameAsScan(c, { k: { $gt: 1, $lt: 'z' } }, {}, 'index');
      // A null or array bound is not planned
      await assertSameAsScan(c, { k: { $gte: null } }, {}, 'scan');
      await assertSameAsScan(c, { k: { $lt: [10] } }, {}, 'scan');
    });

    it('matches rows that hold an array on the indexed field', async () => {
      const c = client.db(dbName).collection<Doc>('multikey');
      await c.createIndex({ tags: 1 });
      await c.insertMany([
        { _id: 1, tags: ['x', 'y'] },
        { _id: 2, tags: 'x' },
        { _id: 3, tags: ['z'] },
        { _id: 4, tags: [] },
      ]);
      assert.deepStrictEqual(await assertSameAsScan(c, { tags: 'x' }), ['number:1', 'number:2']);
      await assertSameAsScan(c, { tags: { $gt: 'a' } });
      await assertSameAsScan(c, { tags: { $in: ['y', 'z'] } });
      await assertSameAsScan(c, { tags: null });
      // A multikey index is not used (it would miss array members)
      await assertSameAsScan(c, { tags: 'x' }, {}, 'scan');
    });

    it('matches rows with an array along a dotted index path', async () => {
      const c = client.db(dbName).collection<Doc>('multikey_dotted');
      await c.createIndex({ 'items.sku': 1 });
      await c.insertMany([
        { _id: 1, items: [{ sku: 'a' }, { sku: 'b' }] },
        { _id: 2, items: { sku: 'b' } },
        { _id: 3 },
      ]);
      assert.deepStrictEqual(await assertSameAsScan(c, { 'items.sku': 'b' }), [
        'number:1',
        'number:2',
      ]);
      await assertSameAsScan(c, { 'items.sku': { $gte: 'b' } });
    });

    it('uses an index again once the array is gone', async () => {
      const c = client.db(dbName).collection<Doc>('multikey_gone');
      await c.createIndex({ tags: 1 });
      await c.insertMany([
        { _id: 1, tags: ['x'] },
        { _id: 2, tags: 'y' },
      ]);
      await assertSameAsScan(c, { tags: 'y' }, {}, 'scan');
      await c.updateOne({ _id: 1 } as Partial<Doc>, { $set: { tags: 'x' } });
      await assertSameAsScan(c, { tags: 'x' }, {}, 'index');
      await assertSameAsScan(c, { tags: { $gte: 'x' } }, {}, 'index');
    });

    it('returns the same rows for limit, skip and findOne without a sort', async () => {
      const c = client.db(dbName).collection<Doc>('natural_order');
      await c.createIndex({ k: 1 });
      // Inserted out of key order: the index order differs from natural order
      await c.insertMany([
        { _id: 'a', k: 3 },
        { _id: 'b', k: 1 },
        { _id: 'c', k: 2 },
        { _id: 'd', k: 1 },
        { _id: 'e', k: 3 },
      ]);
      const filter = { k: { $gte: 1 } };
      if (!isMongoDBMode()) {
        assert.deepStrictEqual(await assertSameAsScan(c, filter, {}, 'index'), [
          'string:a',
          'string:b',
          'string:c',
          'string:d',
          'string:e',
        ]);
        await assertSameAsScan(c, filter, { limit: 2 }, 'index');
        await assertSameAsScan(c, filter, { skip: 2, limit: 2 }, 'index');
        const indexed = await c.findOne(filter as Partial<Doc>);
        const twin = await baseline.scanOf(c);
        const scanned = await twin.findOne(filter as Partial<Doc>);
        assert.strictEqual(indexed?._id, scanned?._id);
        assert.strictEqual(indexed?._id, 'a');
      }
      await assertSameAsScan(c, filter, { sort: { k: 1, _id: 1 }, skip: 1, limit: 3 }, 'index');
    });

    it('uses a compound prefix and a descending or mixed-direction index', async () => {
      const c = client.db(dbName).collection<Doc>('compound_prefix');
      await c.createIndex({ a: -1, b: 1, c: -1 });
      await c.insertMany(
        [1, 2, 3].flatMap((a) =>
          [1, 2, 3].flatMap((b) => [1, 2].map((cc) => ({ _id: `${a}${b}${cc}`, a, b, c: cc })))
        )
      );
      await assertSameAsScan(c, { a: 2 }, {}, 'index');
      await assertSameAsScan(c, { a: 2, b: 3 }, {}, 'index');
      await assertSameAsScan(c, { a: 2, b: 3, c: 1 }, {}, 'index');
      await assertSameAsScan(c, { a: { $gt: 1 } }, {}, 'index');
      await assertSameAsScan(c, { a: 3, b: { $lte: 2 } }, {}, 'index');
      await assertSameAsScan(c, { a: 3, b: 2, c: { $gt: 1 } }, {}, 'index');
      // Equality after a gap uses only the prefix and the matcher does the rest
      await assertSameAsScan(c, { a: 3, c: 1 }, {}, 'index');
      await assertSameAsScan(c, { b: 3, c: 1 }, {}, 'scan');
    });

    it('treats NaN stored in a document as a key that orders before every number', async () => {
      const c = client.db(dbName).collection<Doc>('nan_keys');
      await c.createIndex({ k: 1 });
      await c.insertMany([
        { _id: 1, k: 4 },
        { _id: 2, k: NaN },
        { _id: 3, k: -1 },
        { _id: 4, k: 9 },
        { _id: 5, k: NaN },
        { _id: 6, k: 0 },
      ]);
      await assertSameAsScan(c, { k: { $gt: 0 } });
      await assertSameAsScan(c, { k: { $lt: 5 } });
      await assertSameAsScan(c, { k: { $gte: -1, $lte: 4 } });
      await assertSameAsScan(c, { k: 4 });
    });

    it('does not equate an empty embedded document with a Date or an ObjectId', async () => {
      const c = client.db(dbName).collection<Doc>('empty_doc_equality');
      await c.createIndex({ k: 1 });
      const oid = new ObjectId('000000000000000000000007');
      await c.insertMany([
        { _id: 1, k: {} },
        { _id: 2, k: new Date(1e12) },
        { _id: 3, k: oid },
      ]);
      assert.deepStrictEqual(await assertSameAsScan(c, { k: new Date(1e12) }, {}, 'index'), [
        'number:2',
      ]);
      assert.deepStrictEqual(await assertSameAsScan(c, { k: oid }, {}, 'index'), ['number:3']);
      await assertSameAsScan(c, { k: {} }, {}, 'scan');
    });

    it('sees a peer client writing to a compound range', async () => {
      const mine = client.db(dbName).collection<Doc>('peer_compound');
      const theirs = peer.db(dbName).collection<Doc>('peer_compound');
      await mine.createIndex({ prefix: 1, key: 1, at: 1 });
      await mine.insertOne({ _id: 'a', prefix: 'p', key: 'k', at: 1 });
      const filter = { prefix: 'p', key: 'k', at: { $gt: 0 } };
      assert.deepStrictEqual(await assertSameAsScan(mine, filter, {}, 'index'), ['string:a']);

      await theirs.insertOne({ _id: 'b', prefix: 'p', key: 'k', at: 2 });
      assert.deepStrictEqual(await assertSameAsScan(mine, filter, {}, 'index'), [
        'string:a',
        'string:b',
      ]);
      await theirs.updateOne({ _id: 'a' } as Partial<Doc>, { $set: { at: -5 } });
      assert.deepStrictEqual(await assertSameAsScan(mine, filter, {}, 'index'), ['string:b']);
    });
  });

  describe('generated index shapes and queries', () => {
    it(`finds the same rows as a scan (seed ${SEED}, ${SCENARIOS} scenarios)`, async () => {
      const gen = new Gen(SEED);
      let planned = 0;
      let total = 0;

      for (let scenario = 0; scenario < SCENARIOS; scenario++) {
        const name = `scenario_${scenario}`;
        const c = client.db(dbName).collection<Doc>(name);
        const docs = Array.from({ length: 6 + gen.int(15) }, (_, i) => gen.doc(i));

        const shapes = new Set<(typeof INDEX_SHAPES)[number]>();
        const wanted = 1 + gen.int(3);
        while (shapes.size < wanted) shapes.add(gen.pick(INDEX_SHAPES));
        const picked = [...shapes];
        const before = gen.chance(0.5);
        const create = async (): Promise<void> => {
          for (const shape of picked) await c.createIndex(shape.key, shape.options);
        };

        if (before) await create();
        await c.insertMany(docs);
        if (!before) await create();
        // The data does not change during a scenario: copy it to the scan twin once
        await baseline.pin(c);

        const docsLabel = JSON.stringify(docs, (_k, v) =>
          typeof v === 'number' && Number.isNaN(v) ? 'NaN' : v
        );
        for (let q = 0; q < QUERIES_PER_SCENARIO; q++) {
          const filter = generateFilter(gen, docs, gen.pick(picked));
          const label = `seed ${SEED} scenario ${scenario} (indexes ${JSON.stringify(
            picked.map((s) => [s.key, s.options])
          )}) query ${q}: ${JSON.stringify(filter, (_k, v) => (typeof v === 'number' && Number.isNaN(v) ? 'NaN' : v))}\ndocuments: ${docsLabel}`;

          const lookups = lookupCount(c);
          await assertSameAsScan(c, filter, {}, 'either', label);
          if (lookups !== null && lookupCount(c)! > lookups) planned++;
          total++;

          await assertSameAsScan(
            c,
            filter,
            { sort: { a: -1, _id: 1 }, skip: gen.int(3), limit: 1 + gen.int(5) },
            'either',
            `${label} (sorted, skip, limit)`
          );
          if (!isMongoDBMode()) {
            await assertSameAsScan(
              c,
              filter,
              { limit: 1 + gen.int(4) },
              'either',
              `${label} (limit)`
            );
            await assertSameAsScan(c, filter, { skip: gen.int(4) }, 'either', `${label} (skip)`);
            const indexedOne = await c.findOne(filter as Partial<Doc>);
            const twin = await baseline.scanOf(c);
            const scannedOne = await twin.findOne(filter as Partial<Doc>);
            assert.deepStrictEqual(
              indexedOne === null ? null : idKey(indexedOne._id),
              scannedOne === null ? null : idKey(scannedOne._id),
              `findOne must match the scan: ${label}`
            );
          }
        }
      }

      // The sweep must exercise the index path, not scan on both sides
      if (!isMongoDBMode()) {
        assert.ok(
          planned >= total * 0.2,
          `only ${planned} of ${total} generated queries used an index`
        );
      }
    });
  });
});
