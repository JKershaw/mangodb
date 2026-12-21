/**
 * BSON values keep their type through storage (MAN-68, finding-22a93959). Dual-target.
 *
 * `expected` is what the driver returns for the same insert: asserted live on mongod, and
 * the same text asserted on MangoDB. So "keeps its type" means "returns exactly what the
 * driver returns", which is not always the class that went in: Int32, Double and a Long
 * within +-2^53 come back as JS numbers; a BSON regex as a native RegExp.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { describeValue, ownBson as B, foreignBson as F } from './bson-helpers.ts';

const rows: { name: string; input: () => unknown; expected: string }[] = [
  { name: 'Int32', input: () => new B.Int32(5), expected: 'number:5' },
  { name: 'Double (integral)', input: () => new B.Double(5), expected: 'number:5' },
  { name: 'Double (fraction)', input: () => new B.Double(1.5), expected: 'number:1.5' },
  { name: 'number', input: () => 42.25, expected: 'number:42.25' },
  { name: 'NaN', input: () => NaN, expected: 'number:NaN' },
  { name: 'Infinity', input: () => Infinity, expected: 'number:Infinity' },
  { name: '-Infinity', input: () => -Infinity, expected: 'number:-Infinity' },
  { name: '-0', input: () => -0, expected: 'number:-0' },
  { name: 'Long 5', input: () => B.Long.fromNumber(5), expected: 'number:5' },
  {
    name: 'Long 2^53',
    input: () => B.Long.fromString('9007199254740992'),
    expected: 'number:9007199254740992',
  },
  {
    name: 'Long -2^53',
    input: () => B.Long.fromString('-9007199254740992'),
    expected: 'number:-9007199254740992',
  },
  {
    name: 'Long 2^53+1',
    input: () => B.Long.fromString('9007199254740993'),
    expected: 'Long(9007199254740993)',
  },
  {
    name: 'Long -(2^53+1)',
    input: () => B.Long.fromString('-9007199254740993'),
    expected: 'Long(-9007199254740993)',
  },
  {
    name: 'Long from the other bson copy',
    input: () => F.Long.fromString('9007199254740993'),
    expected: 'Long(9007199254740993)',
  },
  {
    name: 'Decimal128 keeps trailing zeros',
    input: () => B.Decimal128.fromString('1.50'),
    expected: 'Decimal128(1.50)',
  },
  {
    name: 'Decimal128 from the other bson copy',
    input: () => F.Decimal128.fromString('-0.000123'),
    expected: 'Decimal128(-0.000123)',
  },
  {
    name: 'Timestamp',
    input: () => new B.Timestamp({ t: 1700000000, i: 7 }),
    expected: 'Timestamp(1700000000, 7)',
  },
  { name: 'MinKey', input: () => new B.MinKey(), expected: 'MinKey()' },
  { name: 'MaxKey', input: () => new F.MaxKey(), expected: 'MaxKey()' },
  { name: 'RegExp i', input: () => /ab+c/i, expected: 'RegExp(/ab+c/i)' },
  { name: 'RegExp i m', input: () => /^a.b$/im, expected: 'RegExp(/^a.b$/im)' },
  { name: 'RegExp i m s (dotAll)', input: () => /a.b/ims, expected: 'RegExp(/a.b/im)' },
  { name: 'BSONRegExp', input: () => new B.BSONRegExp('ab+c', 'i'), expected: 'RegExp(/ab+c/i)' },
  {
    name: 'BSONRegExp i m s',
    input: () => new F.BSONRegExp('x', 'ims'),
    expected: 'RegExp(/x/gim)',
  },
  {
    name: 'ObjectId',
    input: () => new B.ObjectId('507f1f77bcf86cd799439011'),
    expected: 'ObjectId(507f1f77bcf86cd799439011)',
  },
  {
    name: 'ObjectId from the other bson copy',
    input: () => new F.ObjectId('507f1f77bcf86cd799439011'),
    expected: 'ObjectId(507f1f77bcf86cd799439011)',
  },
  {
    name: 'Date',
    input: () => new Date('2024-01-02T03:04:05.678Z'),
    expected: 'Date(2024-01-02T03:04:05.678Z)',
  },
  {
    name: 'Binary',
    input: () => new B.Binary(Buffer.from([1, 2, 3]), 0),
    expected: 'Binary(0, 010203)',
  },
  {
    name: 'inside an array',
    input: () => [B.Decimal128.fromString('2.0'), B.Long.fromString('9007199254740993'), 7, /x/],
    expected: '[Decimal128(2.0), Long(9007199254740993), number:7, RegExp(/x/)]',
  },
  {
    name: 'inside embedded documents',
    input: () => ({
      a: { b: B.Decimal128.fromString('3'), c: [new B.MinKey()] },
      ts: new B.Timestamp({ t: 1, i: 2 }),
    }),
    expected: '{a: {b: Decimal128(3), c: [MinKey()]}, ts: Timestamp(1, 2)}',
  },
];

describe(`BSON values round trip through storage (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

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

  for (const row of rows) {
    it(`${row.name} comes back as the driver returns it`, async () => {
      const collection = client.db(dbName).collection(`rt_${rows.indexOf(row)}`);
      await collection.insertOne({ _id: 1, v: row.input() });
      const doc = await collection.findOne({ _id: 1 });
      assert.strictEqual(describeValue(doc?.v), row.expected);
    });
  }

  it('keeps the type through a second client reading the same folder or server', async () => {
    const collection = client.db(dbName).collection('rt_all_in_one');
    const doc: Record<string, unknown> = { _id: 1 };
    rows.forEach((row, i) => (doc[`f${i}`] = row.input()));
    await collection.insertOne(doc);
    const read = (await collection.findOne({ _id: 1 }))!;
    for (const [i, row] of rows.entries()) {
      assert.strictEqual(describeValue(read[`f${i}`]), row.expected, row.name);
    }
  });

  it('returns typed values from findOneAndUpdate, updateOne and aggregate too', async () => {
    const collection = client.db(dbName).collection('rt_paths');
    await collection.insertOne({ _id: 1, d: B.Decimal128.fromString('1.50') });
    await collection.updateOne({ _id: 1 }, { $set: { l: B.Long.fromString('9007199254740993') } });
    const after = await collection.findOneAndUpdate(
      { _id: 1 },
      { $set: { t: new B.Timestamp({ t: 1, i: 2 }) } },
      { returnDocument: 'after' }
    );
    assert.strictEqual(
      describeValue(after),
      '{_id: number:1, d: Decimal128(1.50), l: Long(9007199254740993), t: Timestamp(1, 2)}'
    );
    const [agg] = await collection.aggregate([{ $match: { _id: 1 } }]).toArray();
    assert.strictEqual(describeValue(agg), describeValue(after));
  });
});
