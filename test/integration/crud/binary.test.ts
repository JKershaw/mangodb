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
});
