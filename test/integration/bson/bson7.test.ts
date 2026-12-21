/**
 * The literal scenario of the finding, with bson 7 (MAN-68, finding-3662e016). MangoDB only.
 *
 * The current `mongodb` driver (7.x) uses bson 7, while MangoDB depends on bson 6. The
 * `bson7` devDependency alias (`npm:bson@^7`) is that copy. The dev driver in this repo is
 * 6.x and rejects bson 7 values (`BSONVersionError`), so this cannot run on mongod: it
 * skips there, and the dual-target tests beside it cover the same classes of problem with a
 * second copy of bson 6. This file touches `devDependencies` only; the `bson` range that
 * MangoDB ships with is not changed here.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import * as bson7 from 'bson7';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
} from '../../test-harness.ts';
import { describeValue, ownBson } from './bson-helpers.ts';

describe(`bson 7 values (${getTestModeName()})`, { skip: isMongoDBMode() }, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    assert.notStrictEqual(bson7.ObjectId as unknown, ownBson.ObjectId as unknown);
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
  });

  after(async () => {
    await cleanup();
  });

  it('insertOne({_id: oid7}) then findOne({_id: oid7}) finds the row', async () => {
    const c = client.db(dbName).collection('b7_findone');
    const oid = new bson7.ObjectId();
    await c.insertOne({ _id: oid, n: 1 } as never);
    const doc = await c.findOne({ _id: oid } as never);
    assert.ok(doc, 'findOne returned null');
    assert.strictEqual(doc.n, 1);
  });

  it('$in finds the row and $ne excludes it', async () => {
    const c = client.db(dbName).collection('b7_in_ne');
    const oid = new bson7.ObjectId();
    await c.insertMany([
      { _id: oid, n: 1 },
      { _id: new bson7.ObjectId(), n: 2 },
    ] as never);
    assert.deepStrictEqual(
      (await c.find({ _id: { $in: [oid] } } as never).toArray()).map((d) => d.n),
      [1]
    );
    assert.deepStrictEqual(
      (await c.find({ _id: { $ne: oid } } as never).toArray()).map((d) => d.n),
      [2]
    );
  });

  it('find({v: oid7}) on an indexed field finds the row', async () => {
    const c = client.db(dbName).collection('b7_index');
    const oid = new bson7.ObjectId();
    await c.createIndex({ v: 1 });
    await c.insertMany([
      { _id: 1, v: oid },
      { _id: 2, v: new bson7.ObjectId() },
    ] as never);
    assert.deepStrictEqual(
      (await c.find({ v: oid } as never).toArray()).map((d) => d._id),
      [1]
    );
  });

  it('typed bson 7 values round trip as the driver returns them', async () => {
    const c = client.db(dbName).collection('b7_types');
    await c.insertOne({
      _id: 1,
      dec: bson7.Decimal128.fromString('1.50'),
      big: bson7.Long.fromString('9007199254740993'),
      small: bson7.Long.fromNumber(5),
      ts: new bson7.Timestamp({ t: 1, i: 2 }),
      re: new bson7.BSONRegExp('ab+c', 'i'),
      lo: new bson7.MinKey(),
      hi: new bson7.MaxKey(),
      i32: new bson7.Int32(3),
      dbl: new bson7.Double(2),
      oid: new bson7.ObjectId('507f1f77bcf86cd799439011'),
    } as never);
    const doc = await c.findOne({ _id: 1 });
    assert.strictEqual(
      describeValue(doc),
      '{_id: number:1, dec: Decimal128(1.50), big: Long(9007199254740993), small: number:5, ts: Timestamp(1, 2), re: RegExp(/ab+c/i), lo: MinKey(), hi: MaxKey(), i32: number:3, dbl: number:2, oid: ObjectId(507f1f77bcf86cd799439011)}'
    );
    assert.ok((doc!.oid as object) instanceof ownBson.ObjectId, 'read back as MangoDB’s own class');
  });
});
