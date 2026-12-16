/**
 * Binary value round-trip tests (MAN-46).
 *
 * The driver serializes a Buffer / Uint8Array / Binary as BSON binData and
 * hands it back as a `Binary`. These tests pin that behaviour so a Buffer
 * stored in an ordinary document comes back with the same bytes, instead of
 * as a `{ 0: .., 1: .. }` object. Runs against both MongoDB and MangoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { Binary } from 'bson';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

interface BinaryLike {
  sub_type: number;
  buffer: Uint8Array;
  _bsontype?: string;
}

function bytesOf(value: unknown): number[] {
  const bin = value as BinaryLike;
  assert.strictEqual(bin._bsontype, 'Binary', `expected a Binary, got ${JSON.stringify(value)}`);
  return Array.from(bin.buffer);
}

describe(`Binary values (${getTestModeName()})`, () => {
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

  it('round-trips a Buffer as a Binary with the same bytes', async () => {
    const collection = client.db(dbName).collection('bin_buffer');
    const bytes = [0, 1, 2, 250, 255];
    await collection.insertOne({ _id: 1, data: Buffer.from(bytes) });

    const doc = await collection.findOne({ _id: 1 });
    assert.deepStrictEqual(bytesOf(doc?.data), bytes);
    assert.strictEqual((doc?.data as BinaryLike).sub_type, 0);
  });

  it('round-trips a Uint8Array and a Binary with its subtype', async () => {
    const collection = client.db(dbName).collection('bin_subtype');
    await collection.insertOne({
      _id: 1,
      u8: new Uint8Array([4, 5]),
      uuidish: new Binary(Buffer.from([9, 8, 7]), 4),
      nested: { list: [Buffer.from('hi')] },
    });

    const doc = await collection.findOne({ _id: 1 });
    assert.deepStrictEqual(bytesOf(doc?.u8), [4, 5]);
    assert.deepStrictEqual(bytesOf(doc?.uuidish), [9, 8, 7]);
    assert.strictEqual((doc?.uuidish as BinaryLike).sub_type, 4);
    const nested = doc?.nested as { list: unknown[] };
    assert.deepStrictEqual(bytesOf(nested.list[0]), Array.from(Buffer.from('hi')));
  });

  it('round-trips a Buffer written by an update operator', async () => {
    const collection = client.db(dbName).collection('bin_update');
    await collection.insertOne({ _id: 1 });
    await collection.updateOne({ _id: 1 }, { $set: { data: Buffer.from([7, 7]) } });

    const doc = await collection.findOne({ _id: 1 });
    assert.deepStrictEqual(bytesOf(doc?.data), [7, 7]);
  });

  it('matches binary values by equality and $type', async () => {
    const collection = client.db(dbName).collection('bin_query');
    await collection.insertMany([
      { _id: 1, data: Buffer.from([1, 2, 3]) },
      { _id: 2, data: Buffer.from([1, 2]) },
      { _id: 3, data: new Binary(Buffer.from([1, 2, 3]), 4) },
      { _id: 4, data: 'text' },
    ]);

    const byBuffer = await collection.find({ data: Buffer.from([1, 2, 3]) }).toArray();
    assert.deepStrictEqual(
      byBuffer.map((d) => d._id),
      [1]
    );

    const byBinary = await collection
      .find({ data: new Binary(Buffer.from([1, 2, 3]), 4) })
      .toArray();
    assert.deepStrictEqual(
      byBinary.map((d) => d._id),
      [3]
    );

    const byType = await collection.find({ data: { $type: 'binData' } }).toArray();
    assert.deepStrictEqual(byType.map((d) => d._id).sort(), [1, 2, 3]);
  });
  it('sorts binary values in binData order (length, subtype, bytes) and by type', async () => {
    const collection = client.db(dbName).collection('bin_sort');
    await collection.insertMany([
      { _id: 1, b: Buffer.from([1, 2, 3]) },
      { _id: 2, b: Buffer.from([1]) },
      { _id: 3, b: Buffer.from([0, 0, 0, 0]) },
      { _id: 4, b: Buffer.from([2]) },
    ]);

    const sorted = await collection.find({}).sort({ b: 1 }).toArray();
    assert.deepStrictEqual(
      sorted.map((d) => d._id),
      [2, 4, 1, 3]
    );

    const aggSorted = await collection.aggregate([{ $sort: { b: 1 } }]).toArray();
    assert.deepStrictEqual(
      aggSorted.map((d) => d._id),
      [2, 4, 1, 3]
    );

    // binData sorts after objects and arrays, before ObjectId.
    const typed = client.db(dbName).collection('bin_sort_types');
    const { ObjectId } = await import('bson');
    await typed.insertMany([
      { _id: 'oid', v: new ObjectId('507f1f77bcf86cd799439011') },
      { _id: 'bin', v: Buffer.from([9]) },
      { _id: 'arr', v: [] as unknown[] },
      { _id: 'obj', v: { a: 1 } },
      { _id: 'str', v: 'x' },
    ]);
    const byType = await typed.find({}).sort({ v: 1 }).toArray();
    assert.deepStrictEqual(
      byType.map((d) => d._id),
      ['arr', 'str', 'obj', 'bin', 'oid']
    );

    const gt = await collection.find({ b: { $gt: Buffer.from([1]) } }).toArray();
    assert.deepStrictEqual(gt.map((d) => d._id).sort(), [1, 3, 4]);
  });

  it('uses binary values as index keys, including unique indexes', async () => {
    const collection = client.db(dbName).collection('bin_index');
    await collection.insertMany([
      { _id: 1, b: Buffer.from([1, 2, 3]) },
      { _id: 2, b: Buffer.from([1, 2, 3]) },
      { _id: 3, b: Buffer.from([4]) },
    ]);
    await collection.createIndex({ b: 1 });

    const byBuffer = await collection.find({ b: Buffer.from([1, 2, 3]) }).toArray();
    assert.deepStrictEqual(byBuffer.map((d) => d._id).sort(), [1, 2]);
    const byBinary = await collection.find({ b: new Binary(Buffer.from([1, 2, 3])) }).toArray();
    assert.deepStrictEqual(byBinary.map((d) => d._id).sort(), [1, 2]);

    const unique = client.db(dbName).collection('bin_unique');
    await unique.createIndex({ k: 1 }, { unique: true });
    await unique.insertOne({ _id: 1, k: Buffer.from([5]) });
    await assert.rejects(
      () => unique.insertOne({ _id: 2, k: Buffer.from([5]) }),
      (err: { code?: number }) => err.code === 11000
    );
    await unique.insertOne({ _id: 3, k: Buffer.from([6]) });
    assert.strictEqual(await unique.countDocuments({}), 2);
  });

  it('returns a Binary from findOneAndUpdate and findOneAndReplace', async () => {
    const collection = client.db(dbName).collection('bin_fam');
    await collection.insertOne({ _id: 1, s: 'x' });

    const updated = await collection.findOneAndUpdate(
      { _id: 1 },
      { $set: { s: Buffer.from([7, 8]) } },
      { returnDocument: 'after' }
    );
    assert.deepStrictEqual(bytesOf(updated?.s), [7, 8]);

    const upserted = await collection.findOneAndUpdate(
      { _id: 2 },
      { $set: { s: Buffer.from([3]) } },
      { returnDocument: 'after', upsert: true }
    );
    assert.deepStrictEqual(bytesOf(upserted?.s), [3]);

    const replaced = await collection.findOneAndReplace(
      { _id: 1 },
      { s: Buffer.from([9]) },
      { returnDocument: 'after' }
    );
    assert.deepStrictEqual(bytesOf(replaced?.s), [9]);
  });

  it('keeps binary values as Binary through aggregation $addFields', async () => {
    const collection = client.db(dbName).collection('bin_agg');
    await collection.insertOne({ _id: 1, b: Buffer.from([1, 2]) });
    const [doc] = await collection.aggregate([{ $addFields: { c: '$b' } }]).toArray();
    assert.deepStrictEqual(bytesOf(doc.b), [1, 2]);
    assert.deepStrictEqual(bytesOf(doc.c), [1, 2]);
  });
});
