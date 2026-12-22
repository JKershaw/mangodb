/**
 * MAN-87: a filter is parsed once, at the command, by every non-aggregate entry point.
 *
 * The oracle table (`parse-time-oracle-rows.ts`) holds the error shapes, row by row, on
 * four collection states. This file holds what a row cannot say:
 *
 *   - a cursor parses its filter at its first read and not before (`find()` itself throws
 *     nothing, as in the driver), and the same error comes out of `next`, `toArray` and
 *     iteration;
 *   - an ordered `bulkWrite` has run the operations before a malformed one and not the ones
 *     after it, an unordered one has run the rest;
 *   - `$elemMatch` reads `{$regex, $options}` as one test;
 *   - MangoDB only: a 1,000-document `find`, `countDocuments`, `deleteMany` or `updateMany`
 *     walks its filter once (the cost witness), and a `bulkWrite` once per operation reached.
 *
 * Set MONGODB_URI to run the first three against MongoDB.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
  type TestCollection,
  type Document,
} from '../../test-harness.ts';
import { filterWalkCount } from '../../../src/query-matcher.ts';

const BAD = { a: { $in: 1 } };
const NOT_ARRAY = '$in needs an array';

describe(`Filter preparation (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let counter = 0;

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

  async function fresh(docs: Document[] = []): Promise<TestCollection<Document>> {
    const coll = client.db(dbName).collection(`prep_${counter++}`);
    if (docs.length > 0) await coll.insertMany(docs);
    return coll;
  }

  const thousand = (): Document[] => Array.from({ length: 1000 }, (_, i) => ({ _id: i, a: i }));

  describe('cursors', () => {
    it('find() throws nothing; the first read does, in every way of reading', async () => {
      const coll = await fresh([{ _id: 1, a: 1 }]);
      const cursor = coll.find(BAD);
      await assert.rejects(() => cursor.toArray(), { message: NOT_ARRAY, code: 2 });
      await assert.rejects(() => coll.find(BAD).next(), { message: NOT_ARRAY, code: 2 });
      await assert.rejects(
        async () => {
          for await (const _doc of coll.find(BAD)) {
            // no document is yielded
          }
        },
        { message: NOT_ARRAY, code: 2 }
      );
      await assert.rejects(() => coll.findOne(BAD), { message: NOT_ARRAY, code: 2 });
    });
  });

  describe('bulkWrite', () => {
    const ops = [
      { insertOne: { document: { _id: 1 } } },
      { deleteOne: { filter: BAD } },
      { insertOne: { document: { _id: 2 } } },
    ];

    it('ordered: the operation before ran, the one after did not', async () => {
      const coll = await fresh();
      await assert.rejects(
        () => coll.bulkWrite(ops),
        (error: Error & { writeErrors?: unknown }) => {
          const writeErrors = ([] as { index: number; code: number }[]).concat(
            error.writeErrors as never
          );
          assert.deepStrictEqual(
            writeErrors.map((e) => [e.index, e.code]),
            [[1, 2]]
          );
          return true;
        }
      );
      const ids = (await coll.find({}).toArray()).map((d) => d._id);
      assert.deepStrictEqual(ids, [1]);
    });

    it('unordered: the operation after ran too', async () => {
      const coll = await fresh();
      await assert.rejects(() => coll.bulkWrite(ops, { ordered: false }), {
        message: NOT_ARRAY,
      });
      const ids = (await coll.find({}).sort({ _id: 1 }).toArray()).map((d) => d._id);
      assert.deepStrictEqual(ids, [1, 2]);
    });

    it('a malformed operation after a valid update does not undo it', async () => {
      const coll = await fresh([{ _id: 1, a: 1 }]);
      await assert.rejects(() =>
        coll.bulkWrite([
          { updateOne: { filter: { _id: 1 }, update: { $set: { done: true } } } },
          { updateMany: { filter: BAD, update: { $set: { done: false } } } },
        ])
      );
      assert.deepStrictEqual(await coll.findOne({ _id: 1 }), { _id: 1, a: 1, done: true });
    });
  });

  describe('$elemMatch', () => {
    it('reads $regex and $options as one test', async () => {
      const coll = await fresh([
        { _id: 1, tags: ['A', 'b'] },
        { _id: 2, tags: ['b'] },
      ]);
      const found = await coll
        .find({ tags: { $elemMatch: { $regex: 'a', $options: 'i' } } })
        .toArray();
      assert.deepStrictEqual(
        found.map((d) => d._id),
        [1]
      );
    });
  });

  // The cost witness reads the walk counter, which only MangoDB has.
  describe('walk count (MangoDB)', { skip: isMongoDBMode() }, () => {
    async function walks(fn: () => Promise<unknown>): Promise<number> {
      const before = filterWalkCount();
      await fn();
      return filterWalkCount() - before;
    }

    it('a 1,000-document find walks its filter once', async () => {
      const coll = await fresh(thousand());
      const filter = { a: { $gte: 0 }, $or: [{ a: { $lt: 5000 } }, { a: { $in: [1, 2] } }] };
      assert.strictEqual(await walks(() => coll.find(filter).toArray()), 1);
    });

    it('a cursor read one document at a time still walks once', async () => {
      const coll = await fresh(thousand());
      assert.strictEqual(
        await walks(async () => {
          const cursor = coll.find({ a: { $gte: 0 } });
          let seen = 0;
          while ((await cursor.next()) !== null) seen++;
          assert.strictEqual(seen, 1000);
        }),
        1
      );
    });

    it('find() alone walks nothing', async () => {
      const coll = await fresh(thousand());
      assert.strictEqual(await walks(async () => void coll.find({ a: 1 })), 0);
    });

    it('countDocuments, distinct, findOne and the delete and update verbs walk once', async () => {
      const coll = await fresh(thousand());
      const filter = { a: { $gte: 500 } };
      assert.strictEqual(await walks(() => coll.countDocuments(filter)), 1);
      assert.strictEqual(await walks(() => coll.distinct('a', filter)), 1);
      assert.strictEqual(await walks(() => coll.findOne(filter)), 1);
      assert.strictEqual(
        await walks(() => coll.updateMany(filter, { $set: { touched: true } })),
        1
      );
      assert.strictEqual(
        await walks(() => coll.replaceOne({ _id: 0 }, { _id: 0, a: 0, replaced: true })),
        1
      );
      assert.strictEqual(
        await walks(() => coll.findOneAndUpdate({ _id: 1 }, { $set: { touched: true } })),
        1
      );
      assert.strictEqual(await walks(() => coll.deleteMany(filter)), 1);
    });

    it('a filter that does not parse is walked once and the documents are never read', async () => {
      const coll = await fresh(thousand());
      assert.strictEqual(
        await walks(() =>
          coll
            .find(BAD)
            .toArray()
            .catch(() => null)
        ),
        1
      );
    });

    it('array filters are walked per filter, once per command', async () => {
      const coll = await fresh([{ _id: 1, arr: [1, 2, 3] }]);
      const arrayFilters = [{ e: { $gte: 2 } }];
      // One walk for the array filter and one for the filter, however many documents match.
      assert.strictEqual(
        await walks(() => coll.updateMany({}, { $set: { 'arr.$[e]': 0 } }, { arrayFilters })),
        2
      );
    });

    it('bulkWrite walks the filter of each operation it reaches', async () => {
      const coll = await fresh(thousand());
      assert.strictEqual(
        await walks(() =>
          coll.bulkWrite([
            { deleteOne: { filter: { _id: 1 } } },
            { updateOne: { filter: { _id: 2 }, update: { $set: { x: 1 } } } },
            { deleteMany: { filter: { a: { $gte: 990 } } } },
          ])
        ),
        3
      );
    });
  });
});
