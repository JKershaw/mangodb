/**
 * Every update entry point runs one match-apply-write core (MAN-71, finding-5c4490e9).
 *
 * The matrix: {updateOne, updateMany, findOneAndUpdate, bulk updateOne, bulk updateMany}
 * x {operators with arrayFilters, positional $, upsert with $setOnInsert, pipeline updates}. Each verb gets
 * the same documents and must leave the same stored result, in MangoDB and on mongod.
 * Before the core was shared, findOneAndUpdate and bulk writes dropped arrayFilters and
 * the matched array index.
 *
 * Set MONGODB_URI to run against MongoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
  type Document,
} from '../../test-harness.ts';

type Verb = 'updateOne' | 'updateMany' | 'findOneAndUpdate' | 'bulkUpdateOne' | 'bulkUpdateMany';
const VERBS: Verb[] = [
  'updateOne',
  'updateMany',
  'findOneAndUpdate',
  'bulkUpdateOne',
  'bulkUpdateMany',
];

interface Case {
  name: string;
  docs: Document[];
  filter: Document;
  update: Document | Document[];
  arrayFilters?: Document[];
  upsert?: boolean;
  /** The stored collection afterwards, sorted by _id; a generated _id is dropped. */
  expected: Document[];
}

const CASES: Case[] = [
  {
    name: 'arrayFilters on $set',
    docs: [{ _id: 1, a: [1, 5, 9] }],
    filter: { _id: 1 },
    update: { $set: { 'a.$[x]': 0 } },
    arrayFilters: [{ x: { $gt: 4 } }],
    expected: [{ _id: 1, a: [1, 0, 0] }],
  },
  {
    name: 'arrayFilters on an embedded field',
    docs: [
      {
        _id: 1,
        items: [
          { k: 'a', n: 1 },
          { k: 'b', n: 2 },
        ],
      },
    ],
    filter: { _id: 1 },
    update: { $inc: { 'items.$[i].n': 10 } },
    arrayFilters: [{ 'i.k': 'b' }],
    expected: [
      {
        _id: 1,
        items: [
          { k: 'a', n: 1 },
          { k: 'b', n: 12 },
        ],
      },
    ],
  },
  {
    name: 'positional $ on a scalar array',
    docs: [{ _id: 3, a: [1, 5, 5] }],
    filter: { _id: 3, a: 5 },
    update: { $set: { 'a.$': 0 } },
    expected: [{ _id: 3, a: [1, 0, 5] }],
  },
  {
    name: 'positional $ on an array of documents',
    docs: [
      {
        _id: 1,
        items: [
          { k: 'a', n: 1 },
          { k: 'b', n: 2 },
        ],
      },
    ],
    filter: { _id: 1, 'items.k': 'b' },
    update: { $set: { 'items.$.n': 20 } },
    expected: [
      {
        _id: 1,
        items: [
          { k: 'a', n: 1 },
          { k: 'b', n: 20 },
        ],
      },
    ],
  },
  {
    name: 'upsert with $setOnInsert',
    docs: [{ _id: 1, k: 'old' }],
    filter: { k: 'new' },
    update: { $set: { v: 1 }, $setOnInsert: { s: 2 } },
    upsert: true,
    expected: [
      { _id: 1, k: 'old' },
      { k: 'new', v: 1, s: 2 },
    ],
  },
  {
    name: 'upsert takes _id from the filter',
    docs: [],
    filter: { _id: 7, k: 'x' },
    update: { $inc: { n: 1 }, $setOnInsert: { s: 'on-insert' } },
    upsert: true,
    expected: [{ _id: 7, k: 'x', n: 1, s: 'on-insert' }],
  },
  {
    name: 'upsert takes _id from $setOnInsert',
    docs: [],
    filter: { k: 'x' },
    update: { $set: { v: 1 }, $setOnInsert: { _id: 9 } },
    upsert: true,
    expected: [{ _id: 9, k: 'x', v: 1 }],
  },
  {
    name: 'pipeline $set with $cond (MAN-73)',
    docs: [
      { _id: 1, q: 5 },
      { _id: 2, q: 0 },
    ],
    filter: { _id: 1 },
    update: [{ $set: { s: { $cond: [{ $gt: ['$q', 0] }, 'in', 'out'] } } }],
    expected: [
      { _id: 1, q: 5, s: 'in' },
      { _id: 2, q: 0 },
    ],
  },
  {
    name: 'pipeline $replaceWith keeps _id',
    docs: [{ _id: 1, a: 1 }],
    filter: { _id: 1 },
    update: [{ $replaceWith: { b: 2 } }],
    expected: [{ _id: 1, b: 2 }],
  },
  {
    name: 'pipeline upsert starts from the filter',
    docs: [{ _id: 1, k: 'old' }],
    filter: { k: 'new' },
    update: [{ $set: { v: { $concat: ['$k', '!'] } } }],
    upsert: true,
    expected: [
      { _id: 1, k: 'old' },
      { k: 'new', v: 'new!' },
    ],
  },
  {
    name: 'pipeline upsert takes _id from the filter',
    docs: [],
    filter: { _id: 7, k: 'x' },
    update: [{ $set: { n: 1 } }],
    upsert: true,
    expected: [{ _id: 7, k: 'x', n: 1 }],
  },
  {
    name: 'a matching document is updated, not upserted',
    docs: [{ _id: 1, k: 'x', n: 1 }],
    filter: { k: 'x' },
    update: { $inc: { n: 1 }, $setOnInsert: { s: 'on-insert' } },
    upsert: true,
    expected: [{ _id: 1, k: 'x', n: 2 }],
  },
];

async function run(coll: TestCollection, verb: Verb, c: Case): Promise<void> {
  const extra: Document = {};
  if (c.arrayFilters) extra.arrayFilters = c.arrayFilters;
  if (c.upsert) extra.upsert = true;
  switch (verb) {
    case 'updateOne':
      await coll.updateOne(c.filter, c.update, extra);
      return;
    case 'updateMany':
      await coll.updateMany(c.filter, c.update, extra);
      return;
    case 'findOneAndUpdate':
      await coll.findOneAndUpdate(c.filter, c.update, extra);
      return;
    case 'bulkUpdateOne':
      await coll.bulkWrite([{ updateOne: { filter: c.filter, update: c.update, ...extra } }]);
      return;
    case 'bulkUpdateMany':
      await coll.bulkWrite([{ updateMany: { filter: c.filter, update: c.update, ...extra } }]);
      return;
  }
}

function withoutGeneratedId(doc: Document): Document {
  const { _id, ...rest } = doc;
  return typeof _id === 'object' && _id !== null ? rest : doc;
}

describe(`Shared update core (${getTestModeName()})`, () => {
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

  for (const c of CASES) {
    for (const verb of VERBS) {
      it(`${verb}: ${c.name}`, async () => {
        const coll = client.db(dbName).collection(`matrix_${counter++}`);
        if (c.docs.length > 0) await coll.insertMany(c.docs);

        await run(coll, verb, c);

        const stored = (await coll.find({}).sort({ _id: 1 }).toArray()).map(withoutGeneratedId);
        assert.deepStrictEqual(stored, c.expected);
      });
    }
  }

  describe('findOneAndUpdate returns the right document', () => {
    it('applies arrayFilters and returns the document after the update', async () => {
      const coll = client.db(dbName).collection('fau_after');
      await coll.insertOne({ _id: 1, a: [1, 5, 9] });
      const out = await coll.findOneAndUpdate(
        { _id: 1 },
        { $set: { 'a.$[x]': 0 } },
        { arrayFilters: [{ x: { $gt: 4 } }], returnDocument: 'after' }
      );
      assert.deepStrictEqual(out, { _id: 1, a: [1, 0, 0] });
    });

    it('applies the positional $ match and returns the document before the update', async () => {
      const coll = client.db(dbName).collection('fau_before');
      await coll.insertOne({ _id: 3, a: [5, 6] });
      const out = await coll.findOneAndUpdate({ _id: 3, a: 5 }, { $set: { 'a.$': 0 } });
      assert.deepStrictEqual(out, { _id: 3, a: [5, 6] });
      assert.deepStrictEqual((await coll.findOne({ _id: 3 }))?.a, [0, 6]);
    });
  });

  describe('a filter the server rejects', () => {
    it('is reported by every verb with its own message, not the plan executor prefix', async () => {
      const coll = client.db(dbName).collection('bad_filter');
      await coll.insertOne({ _id: 1, a: 'x' });
      const bare = (e: unknown): boolean => {
        const err = e as { code?: number; message: string };
        return err.code === 2 && err.message === 'unknown operator: $bogus';
      };
      const filter = { a: { $bogus: 1 } };
      const update = { $set: { z: 1 } };
      await assert.rejects(coll.updateOne(filter, update), bare);
      await assert.rejects(coll.updateMany(filter, update), bare);
      await assert.rejects(coll.findOneAndUpdate(filter, update), bare);
    });
  });

  describe('a failed bulk update', () => {
    it('reports the operation with its arrayFilters and hint', async () => {
      const coll = client.db(dbName).collection('bulk_failed_op');
      await coll.insertOne({ _id: 1, a: [1, 2] });
      const arrayFilters = [{ x: 1 }];
      type Entry = { getOperation?: () => unknown; op?: unknown };
      const failure = await coll
        .bulkWrite([
          {
            updateOne: {
              filter: { _id: 1 },
              update: { $set: { _id: 2, 'a.$[x]': 0 } },
              arrayFilters,
              hint: '_id_',
            },
          },
        ])
        .then(
          () => null,
          (e: unknown) => e as { writeErrors?: Entry[] }
        );
      const entry = failure?.writeErrors?.[0];
      assert.ok(entry, 'the bulk write should fail on the immutable _id');
      const op = (typeof entry.getOperation === 'function' ? entry.getOperation() : entry.op) as {
        arrayFilters?: unknown;
        hint?: unknown;
      };
      assert.deepStrictEqual(op.arrayFilters, arrayFilters);
      assert.strictEqual(op.hint, '_id_');
    });
  });

  describe('findOne goes through the find cursor', () => {
    it('throws code 2 for a negative skip, as find does', async () => {
      const coll = client.db(dbName).collection('findone_skip');
      await coll.insertMany([{ _id: 1 }, { _id: 2 }]);
      const code2 = (e: unknown): boolean => (e as { code?: number }).code === 2;
      await assert.rejects(coll.findOne({}, { skip: -1 }), code2);
      await assert.rejects(coll.find({}, { skip: -1 }).toArray(), code2);
    });

    it('sorts, skips and projects as find does', async () => {
      const coll = client.db(dbName).collection('findone_sort');
      await coll.insertMany([
        { _id: 1, n: 3, extra: 'x' },
        { _id: 2, n: 1, extra: 'y' },
        { _id: 3, n: 2, extra: 'z' },
      ]);
      assert.deepStrictEqual(
        await coll.findOne({}, { sort: { n: 1 }, skip: 1, projection: { n: 1 } }),
        { _id: 3, n: 2 }
      );
      assert.strictEqual(await coll.findOne({ n: 99 }), null);
      assert.strictEqual(await coll.findOne({}, { skip: 3 }), null);
    });
  });
});
