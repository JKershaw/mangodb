/**
 * An ObjectId from any bson copy is an ObjectId (MAN-68, finding-3662e016, finding-b9587d01).
 * Dual-target.
 *
 * The `mongodb` driver ships its own copy of `bson`, so an app that imports `ObjectId` from
 * `mongodb` hands MangoDB an ObjectId that is not `instanceof` MangoDB's. The four repros
 * from the finding, with an ObjectId from the second copy, and the same four against an index.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { ownBson, foreignBson } from './bson-helpers.ts';

const HEX = '507f1f77bcf86cd799439011';
const OTHER = '507f1f77bcf86cd799439012';

describe(`ObjectIds from a second bson copy (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    assert.notStrictEqual(
      foreignBson.ObjectId,
      ownBson.ObjectId,
      'the test needs two different ObjectId classes'
    );
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
  });

  after(async () => {
    await cleanup();
  });

  for (const [label, make] of [
    ['own copy', (hex: string) => new ownBson.ObjectId(hex)],
    ['foreign copy', (hex: string) => new foreignBson.ObjectId(hex)],
  ] as const) {
    describe(label, () => {
      for (const indexed of [false, true]) {
        const suffix = indexed ? ' (field indexed)' : '';

        it(`findOne({_id}) finds the row${suffix}`, async () => {
          const c = client.db(dbName).collection(`oid_findone_${label[0]}${indexed}`);
          if (indexed) await c.createIndex({ k: 1 });
          await c.insertOne({ _id: make(HEX), k: 1 } as never);
          const doc = await c.findOne({ _id: make(HEX) } as never);
          assert.ok(doc, 'findOne returned null');
          assert.strictEqual(doc.k, 1);
        });

        it(`$in on _id finds the row${suffix}`, async () => {
          const c = client.db(dbName).collection(`oid_in_${label[0]}${indexed}`);
          if (indexed) await c.createIndex({ k: 1 });
          await c.insertMany([
            { _id: make(HEX), k: 1 },
            { _id: make(OTHER), k: 2 },
          ] as never);
          const docs = await c.find({ _id: { $in: [make(HEX)] } } as never).toArray();
          assert.deepStrictEqual(
            docs.map((d) => d.k),
            [1]
          );
        });

        it(`$ne on _id excludes the row${suffix}`, async () => {
          const c = client.db(dbName).collection(`oid_ne_${label[0]}${indexed}`);
          if (indexed) await c.createIndex({ k: 1 });
          await c.insertMany([
            { _id: make(HEX), k: 1 },
            { _id: make(OTHER), k: 2 },
          ] as never);
          const docs = await c.find({ _id: { $ne: make(HEX) } } as never).toArray();
          assert.deepStrictEqual(
            docs.map((d) => d.k),
            [2]
          );
        });

        it(`find({v: oid}) on a field finds the row${suffix}`, async () => {
          const c = client.db(dbName).collection(`oid_field_${label[0]}${indexed}`);
          if (indexed) await c.createIndex({ v: 1 });
          await c.insertMany([
            { _id: 1, v: make(HEX) },
            { _id: 2, v: make(OTHER) },
            { _id: 3, v: 'x' },
          ]);
          const docs = await c.find({ v: make(HEX) } as never).toArray();
          assert.deepStrictEqual(
            docs.map((d) => d._id),
            [1]
          );
        });
      }

      it('an ObjectId written by one copy is matched by the other, through a file', async () => {
        const c = client.db(dbName).collection(`oid_cross_${label[0]}`);
        const writer = label === 'own copy' ? foreignBson : ownBson;
        await c.insertOne({ _id: new writer.ObjectId(HEX), k: 1 } as never);
        assert.ok(await c.findOne({ _id: make(HEX) } as never));
        assert.strictEqual(
          await c.countDocuments({ _id: { $in: [make(HEX), make(OTHER)] } } as never),
          1
        );
        assert.strictEqual((await c.deleteOne({ _id: make(HEX) } as never)).deletedCount, 1);
      });
    });
  }
});
