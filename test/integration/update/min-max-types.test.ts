/**
 * `$min` / `$max` across BSON kinds write what the server writes (MAN-69, finding-bd717f3e).
 * Dual-target: `order-tables.json` holds, for every (current kind, operand kind) pair, whether
 * mongod 8.2.4 wrote the operand or kept the current value (`generate-order-tables.ts`); the
 * same pairs are asserted live on mongod.
 *
 * `$max: {v: ObjectId}` over a Binary writes the ObjectId (an ObjectId is above BinData);
 * `$max: {v: 5}` over a string writes nothing (a number is below a string); a missing field is
 * set by both. Before this change MangoDB compared with the query comparator, which is NaN
 * across types, so a cross-type `$min`/`$max` never wrote.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import {
  KINDS,
  OPERAND_KINDS,
  minMaxOutcome,
  readBackKinds,
  type PairCollection,
} from '../bson/order-fixtures.ts';
import { ORDER_TABLES } from '../bson/order-tables.ts';
import { foreignBson as F } from '../bson/bson-helpers.ts';

describe(`$min/$max across BSON kinds (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let c: TestCollection<{ _id: number; v?: unknown }>;
  let readBack: Record<string, string>;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    await client.connect();
    c = client.db(result.dbName).collection('pairs');
    readBack = await readBackKinds(c as unknown as PairCollection);
  });

  after(async () => {
    await cleanup();
  });

  it('the ticket repro: $max of an ObjectId over a Binary writes the ObjectId', async () => {
    await c.deleteMany({});
    await c.insertOne({ _id: 1, v: Buffer.from([1]) });
    await c.updateOne({ _id: 1 }, { $max: { v: new F.ObjectId('507f1f77bcf86cd799439011') } });
    const doc = await c.findOne({ _id: 1 });
    assert.strictEqual((doc!.v as { _bsontype?: string })._bsontype, 'ObjectId');
  });

  it('$max of a number over a string writes nothing, $min of a number over a string writes it', async () => {
    await c.deleteMany({});
    await c.insertMany([
      { _id: 1, v: 'text' },
      { _id: 2, v: 'text' },
    ]);
    await c.updateOne({ _id: 1 }, { $max: { v: 5 } });
    await c.updateOne({ _id: 2 }, { $min: { v: 5 } });
    assert.strictEqual((await c.findOne({ _id: 1 }))!.v, 'text');
    assert.strictEqual((await c.findOne({ _id: 2 }))!.v, 5);
  });

  for (const op of ['$min', '$max'] as const) {
    for (const current of KINDS) {
      it(`${op} of each kind over ${current.name}`, async () => {
        for (const operand of OPERAND_KINDS) {
          const key = `${op}:${current.name}:${operand.name}`;
          const got = await minMaxOutcome(
            c as unknown as PairCollection,
            op,
            current,
            operand,
            readBack
          );
          assert.strictEqual(got, ORDER_TABLES.minMax[key], key);
        }
      });
    }
  }
});
