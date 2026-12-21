/**
 * Typed values as group keys, set members and distinct values (MAN-68). Dual-target.
 *
 * Code that keys a Map or Set on `JSON.stringify(value)` gives an ObjectId and its hex
 * string, or a Date and its ISO string, the same key, and any Decimal128 or Long a key made
 * of their internals. Each case here puts values that must stay apart (or be merged) in one
 * collection and asserts what mongod does.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { describeValue, foreignBson as F, ownBson as B } from './bson-helpers.ts';

describe(`typed values as keys (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let n = 0;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
  });

  after(async () => {
    await cleanup();
  });

  const collection = async (docs: Record<string, unknown>[]) => {
    const c = client.db(dbName).collection(`keys_${n++}`);
    await c.insertMany(docs);
    return c;
  };

  const HEX = '507f1f77bcf86cd799439011';
  const ISO = '2024-01-02T03:04:05.678Z';

  it('$group keeps an ObjectId and its hex string apart, from either bson copy', async () => {
    const c = await collection([
      { _id: 1, v: new B.ObjectId(HEX) },
      { _id: 2, v: HEX },
      { _id: 3, v: new F.ObjectId(HEX) },
    ]);
    const rows = await c
      .aggregate([{ $group: { _id: '$v', n: { $sum: 1 } } }, { $sort: { n: 1 } }])
      .toArray();
    assert.strictEqual(
      describeValue(rows),
      `[{_id: string:${HEX}, n: number:1}, {_id: ObjectId(${HEX}), n: number:2}]`
    );
  });

  it('$group keeps a Date and its ISO string apart', async () => {
    const c = await collection([
      { _id: 1, v: new Date(ISO) },
      { _id: 2, v: ISO },
    ]);
    const rows = await c.aggregate([{ $group: { _id: '$v', n: { $sum: 1 } } }]).toArray();
    assert.strictEqual(rows.length, 2);
  });

  it('$group merges equal Decimal128 and Long keys and splits different ones', async () => {
    const c = await collection([
      { _id: 1, v: B.Decimal128.fromString('1.5') },
      { _id: 2, v: F.Decimal128.fromString('1.5') },
      { _id: 3, v: B.Decimal128.fromString('2.5') },
      { _id: 4, v: B.Long.fromString('9007199254740993') },
      { _id: 5, v: F.Long.fromString('9007199254740993') },
      { _id: 6, v: B.Long.fromString('9007199254740995') },
    ]);
    const rows = await c.aggregate([{ $group: { _id: '$v', n: { $sum: 1 } } }]).toArray();
    const seen = rows.map((r) => `${describeValue(r._id)}=${r.n}`).sort();
    assert.deepStrictEqual(seen, [
      'Decimal128(1.5)=2',
      'Decimal128(2.5)=1',
      'Long(9007199254740993)=2',
      'Long(9007199254740995)=1',
    ]);
  });

  it('$addToSet and $setUnion drop a repeated typed value, from either bson copy', async () => {
    const c = await collection([
      { _id: 1, v: B.Decimal128.fromString('1.5'), arr: [B.Timestamp.fromBits(1, 2)] },
      { _id: 2, v: F.Decimal128.fromString('1.5'), arr: [F.Timestamp.fromBits(1, 2)] },
    ]);
    const [added] = await c
      .aggregate([{ $group: { _id: null, s: { $addToSet: '$v' } } }])
      .toArray();
    assert.strictEqual(describeValue(added.s), '[Decimal128(1.5)]');
    const rows = await c
      .aggregate([
        { $sort: { _id: 1 } },
        // fromBits(1, 2) is Timestamp(t: 2, i: 1): the first member repeats it, the second is new.
        {
          $project: {
            u: {
              $size: {
                $setUnion: [
                  '$arr',
                  [new F.Timestamp({ t: 2, i: 1 }), new F.Timestamp({ t: 3, i: 1 })],
                ],
              },
            },
          },
        },
      ])
      .toArray();
    assert.deepStrictEqual(
      rows.map((r) => r.u),
      [2, 2]
    );
  });

  it('distinct keeps an ObjectId and its hex string apart', async () => {
    const c = await collection([
      { _id: 1, v: new B.ObjectId(HEX) },
      { _id: 2, v: HEX },
      { _id: 3, v: new F.ObjectId(HEX) },
    ]);
    const values = await c.distinct('v');
    assert.strictEqual(values.length, 2);
  });
});
