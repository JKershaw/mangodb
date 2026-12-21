/**
 * Values from a second copy of `bson`, of each supported major, against MangoDB's own copy
 * (MAN-68, finding-3662e016; MAN-70 widened the range to `^6.10.4 || ^7`).
 *
 * `package.json` allows bson `^6.10.4 || ^7`. The `bson6` and `bson7` devDependency aliases
 * (`npm:bson@^6.10.4`, `npm:bson@^7.4.0`) are two more copies, each a different class from the
 * one `src` imports as `bson`. CI runs this file twice: on the lockfile tree, where MangoDB's own
 * bson is 6 and the foreign 7 is `bson7`, and in `test-bson7`, where `bson` is installed as 7 and
 * the foreign 6 is `bson6`. Together the two runs cover an ObjectId from either copy matching an
 * ObjectId from the other, in both directions. MangoDB's own copy is also checked in
 * `test/unit/own-bson.test.ts`, so the second run cannot pass on the wrong major.
 *
 * The dev driver is 6.x and rejects bson 7 values (`BSONVersionError`), so the bson 7 copy cannot
 * run against mongod: it skips there. The bson 6 copy runs on both targets.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import * as bson6 from 'bson6';
import * as bson7 from 'bson7';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
} from '../../test-harness.ts';
import { describeValue, ownBson } from './bson-helpers.ts';

const COPIES = [
  { label: 'bson 6', lib: bson6 as unknown as typeof bson7, major: 6 },
  { label: 'bson 7', lib: bson7, major: 7 },
];

for (const { label, lib, major } of COPIES) {
  describe(
    `${label} values (${getTestModeName()})`,
    { skip: isMongoDBMode() && major === 7 },
    () => {
      let client: TestClient;
      let cleanup: () => Promise<void>;
      let dbName: string;

      before(async () => {
        assert.notStrictEqual(lib.ObjectId as unknown, ownBson.ObjectId as unknown);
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
        const c = client.db(dbName).collection(`b${major}_findone`);
        const oid = new lib.ObjectId();
        await c.insertOne({ _id: oid, n: 1 } as never);
        const doc = await c.findOne({ _id: oid } as never);
        assert.ok(doc, 'findOne returned null');
        assert.strictEqual(doc.n, 1);
      });

      it('$in finds the row and $ne excludes it', async () => {
        const c = client.db(dbName).collection(`b${major}_in_ne`);
        const oid = new lib.ObjectId();
        await c.insertMany([
          { _id: oid, n: 1 },
          { _id: new lib.ObjectId(), n: 2 },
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
        const c = client.db(dbName).collection(`b${major}_index`);
        const oid = new lib.ObjectId();
        await c.createIndex({ v: 1 });
        await c.insertMany([
          { _id: 1, v: oid },
          { _id: 2, v: new lib.ObjectId() },
        ] as never);
        assert.deepStrictEqual(
          (await c.find({ v: oid } as never).toArray()).map((d) => d._id),
          [1]
        );
      });

      it('typed bson 7 values round trip as the driver returns them', async () => {
        const c = client.db(dbName).collection(`b${major}_types`);
        await c.insertOne({
          _id: 1,
          dec: lib.Decimal128.fromString('1.50'),
          big: lib.Long.fromString('9007199254740993'),
          small: lib.Long.fromNumber(5),
          ts: new lib.Timestamp({ t: 1, i: 2 }),
          re: new lib.BSONRegExp('ab+c', 'i'),
          lo: new lib.MinKey(),
          hi: new lib.MaxKey(),
          i32: new lib.Int32(3),
          dbl: new lib.Double(2),
          oid: new lib.ObjectId('507f1f77bcf86cd799439011'),
        } as never);
        const doc = await c.findOne({ _id: 1 });
        assert.strictEqual(
          describeValue(doc),
          '{_id: number:1, dec: Decimal128(1.50), big: Long(9007199254740993), small: number:5, ts: Timestamp(1, 2), re: RegExp(/ab+c/i), lo: MinKey(), hi: MaxKey(), i32: number:3, dbl: number:2, oid: ObjectId(507f1f77bcf86cd799439011)}'
        );
        // Which class comes back is MangoDB's choice (its own copy); the driver returns its own.
        if (!isMongoDBMode()) {
          assert.ok(
            (doc!.oid as object) instanceof ownBson.ObjectId,
            'read back as MangoDB’s own class'
          );
        }
      });
    }
  );
}
