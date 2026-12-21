/**
 * An indexed query returns what a scan returns, and what MongoDB returns, for every BSON kind
 * (MAN-69, finding-27b56e0a, finding-225d68dd). Dual-target.
 *
 * One document per kind (`order-fixtures.ts`) x `$eq $gt $gte $lt $lte $ne $in`, one operand
 * per kind. The expected id lists in `bson/order-tables.json` are what mongod 8.2.4 answered
 * (script: `bson/generate-order-tables.ts`). On mongod this test asserts the table live; on
 * MangoDB it asserts the same table on the indexed collection and on its unindexed twin
 * (`scan-baseline.ts`), and that the index was really used where the planner plans the operand.
 *
 * Null, missing and array documents are bystanders: they are in the `$eq`/`$ne`/`$in` rows and
 * left out of the range rows here; `query/matcher-vs-server.test.ts` covers them (MAN-64).
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { ScanBaseline, indexLookups, scanOnTwin } from './scan-baseline.ts';
import { ARRAY_ID, fixtureDocs, tableFilters } from '../bson/order-fixtures.ts';
import { ORDER_TABLES } from '../bson/order-tables.ts';
import { isObjectIdLike } from '../../../src/bson-types.ts';
import { foreignBson as F } from '../bson/bson-helpers.ts';

type Doc = { _id: number; v?: unknown };

/** An operand the planner plans: a plain scalar (see `isIndexableOperand`). */
function isPlanned(value: unknown): boolean {
  return (
    (typeof value === 'number' && !Number.isNaN(value)) ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (value instanceof Date && !Number.isNaN(value.getTime())) ||
    isObjectIdLike(value)
  );
}

describe(`BSON kinds: index vs scan vs the server (${getTestModeName()})`, () => {
  let client: TestClient;
  let dbName: string;
  let cleanup: () => Promise<void>;
  let full: TestCollection<Doc>;
  let single: TestCollection<Doc>;
  let ranged: TestCollection<Doc>;
  let baseline: ScanBaseline;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    const db = client.db(dbName);
    full = db.collection<Doc>('full');
    single = db.collection<Doc>('single');
    ranged = db.collection<Doc>('ranged');
    await full.insertMany(fixtureDocs() as Doc[]);
    await single.insertMany(fixtureDocs({ withoutArray: true }) as Doc[]);
    await ranged.insertMany(fixtureDocs({ withoutBystanders: true }) as Doc[]);
    await full.createIndex({ v: 1 });
    await single.createIndex({ v: 1 });
    await ranged.createIndex({ v: 1 });
    baseline = new ScanBaseline(db);
    await baseline.pin(full);
    await baseline.pin(single);
    await baseline.pin(ranged);
  });

  after(async () => {
    await cleanup();
  });

  const ids = (docs: Doc[]) => docs.map((d) => d._id).sort((a, b) => a - b);

  it('is the table of a real MongoDB 8.2 (the file is the server answer)', () => {
    assert.match(ORDER_TABLES.server, /^8\.2\./);
    assert.ok(Object.keys(ORDER_TABLES.filters).length > 100);
  });

  for (const { key, ranged: isRanged, filter } of tableFilters()) {
    it(`${key}`, async () => {
      const table = ORDER_TABLES.filters[key];
      assert.ok(table, `no expected row for ${key}: regenerate the table`);
      // The array document makes an index multikey, which no query uses: `full` (with it) must
      // still answer the table by scanning; `single` and `ranged` have no array and use the index.
      const indexed = isRanged ? ranged : single;
      const expected = isRanged ? table : table.filter((id) => id !== ARRAY_ID);
      const twin = await baseline.scanOf(indexed);

      const before = indexLookups(indexed);
      const viaIndex = ids(await indexed.find(filter as Partial<Doc>).toArray());
      const after = indexLookups(indexed);
      assert.deepStrictEqual(viaIndex, expected, `indexed ${key}`);

      const viaScan = ids(
        await scanOnTwin(twin, filter, key, () => twin.find(filter as Partial<Doc>).toArray())
      );
      assert.deepStrictEqual(viaScan, expected, `scan ${key}`);

      if (!isRanged) {
        const withArray = ids(await full.find(filter as Partial<Doc>).toArray());
        assert.deepStrictEqual(withArray, table, `multikey ${key}`);
      }

      // The indexed side must really have used the index where the planner plans the operand
      const [op] = key.split(':');
      const value = (filter.v as Record<string, unknown>)[op];
      if (before !== null && op !== '$ne' && op !== '$in' && isPlanned(value)) {
        assert.ok(after! > before, `${key} did not use the index`);
      }
    });
  }

  it('the numeric bracket across Decimal128, Long and double (finding-5b4b9d9c)', async () => {
    const c = client.db(dbName).collection<Doc>('bracket');
    await c.insertMany([
      { _id: 1, v: F.Decimal128.fromString('1.50') },
      { _id: 2, v: F.Long.fromString('9007199254740993') },
      { _id: 3, v: 1.5 },
    ]);
    for (const withIndex of [false, true]) {
      if (withIndex) await c.createIndex({ v: 1 });
      const run = async (filter: object) => ids(await c.find(filter as Partial<Doc>).toArray());
      // the answers of mongod 8.2.4
      assert.deepStrictEqual(await run({ v: F.Decimal128.fromString('1.5') }), [1, 3]);
      assert.deepStrictEqual(await run({ v: 1.5 }), [1, 3]);
      assert.deepStrictEqual(await run({ v: { $gt: 1 } }), [1, 2, 3]);
      assert.deepStrictEqual(
        await run({ v: { $gte: F.Decimal128.fromString('1.50') } }),
        [1, 2, 3]
      );
    }
  });
});
