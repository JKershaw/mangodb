/**
 * Sorting across every BSON kind gives the server's order (MAN-69, finding-4802bfc0).
 * Dual-target: the expected order is in `order-tables.json`, taken from mongod 8.2.4
 * (`generate-order-tables.ts`), and asserted live on mongod.
 *
 * One value per kind: minKey, null/missing, numbers of every class (a Long above 2^53 sorts
 * above the double 2^53, Decimal128 1.50 sorts with 1.5), NaN first among the numbers, strings,
 * embedded documents ({a: 9} before {a: 10}), arrays by their smallest (or largest) element,
 * BinData by length, ObjectId, booleans, Date, Timestamp, regex, maxKey.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { fixtureDocs } from './order-fixtures.ts';
import { ORDER_TABLES } from './order-tables.ts';

type Doc = { _id: number; v?: unknown };

describe(`mixed-type sort (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let c: TestCollection<Doc>;
  let indexed: TestCollection<Doc>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    const db = client.db(result.dbName);
    c = db.collection<Doc>('plain');
    indexed = db.collection<Doc>('indexed');
    await c.insertMany(fixtureDocs() as Doc[]);
    await indexed.insertMany(fixtureDocs() as Doc[]);
    await indexed.createIndex({ v: 1 });
  });

  after(async () => {
    await cleanup();
  });

  for (const dir of [1, -1] as const) {
    for (const [label, getCollection] of [
      ['unindexed', () => c],
      ['indexed', () => indexed],
    ] as const) {
      it(`sort {v: ${dir}} (${label}) is the server's order`, async () => {
        const docs = await getCollection()
          .find({}, { sort: { v: dir, _id: 1 } })
          .toArray();
        assert.deepStrictEqual(
          docs.map((d) => d._id),
          ORDER_TABLES.sort[String(dir)]
        );
      });
    }
  }

  it('the ticket repro: Binary sorts as binData, after objects and before ObjectIds', async () => {
    const t = client.db(dbName).collection<Doc>('ticket');
    await t.insertMany([
      { _id: 1, v: Buffer.from([1]) },
      { _id: 2, v: { a: 1 } },
      { _id: 3, v: [9] },
      { _id: 4, v: Buffer.from([0, 0]) },
    ]);
    const docs = await t.find({}, { sort: { v: 1 } }).toArray();
    assert.deepStrictEqual(
      docs.map((d) => d._id),
      [3, 2, 1, 4]
    );
  });
});
