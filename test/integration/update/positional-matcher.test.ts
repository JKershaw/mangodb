/**
 * Positional `$` is decided by the query matcher, not a second one (MAN-72, finding-5ead74ef).
 *
 * Each row updates `arr.$` (or another path with a `$`) under one filter and asserts the
 * stored document, in MangoDB and on mongod, through updateOne, findOneAndUpdate and a bulk
 * updateOne. The rows were written from mongod: where a row looks odd (`$exists` positions at
 * index 0; the last matching condition wins, in the server's order), that is the server.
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

const NO_MATCH = 'The positional operator did not find the match needed from the query.';

/** The array every row of the first table runs on: an embedded document, a string, null, a number. */
const ARR = [{ a: 1, b: 2 }, 'a', null, 5];

interface Row {
  name: string;
  filter: Document;
  update?: Document;
  doc?: Document;
  /** The stored document afterwards (without `_id`); `NO_MATCH` when the update must fail. */
  expected: Document | typeof NO_MATCH;
}

/** `arr` with `X` at `index` of ARR. */
const arrWithX = (index: number): Document => ({
  arr: ARR.map((v, i) => (i === index ? 'X' : v)),
});
const UNCHANGED: Document = { arr: ARR };

/** The 11 conditions of the plan: scalar, null, embedded, regex, `$in`, dotted, `$elemMatch`, `$and`, none. */
const WITNESS: Row[] = [
  { name: 'arr: null', filter: { arr: null }, expected: arrWithX(2) },
  { name: "arr: 'a'", filter: { arr: 'a' }, expected: arrWithX(1) },
  { name: 'arr: 5', filter: { arr: 5 }, expected: arrWithX(3) },
  {
    name: 'arr: {a, b} (embedded, in order)',
    filter: { arr: { a: 1, b: 2 } },
    expected: arrWithX(0),
  },
  { name: 'arr: {b, a} (key order matters)', filter: { arr: { b: 2, a: 1 } }, expected: UNCHANGED },
  { name: 'arr: {a} (not a subset match)', filter: { arr: { a: 1 } }, expected: UNCHANGED },
  { name: 'arr: {$in: [null]}', filter: { arr: { $in: [null] } }, expected: arrWithX(2) },
  { name: 'arr: /a/', filter: { arr: /a/ }, expected: arrWithX(1) },
  { name: "'arr.a': 1", filter: { 'arr.a': 1 }, expected: arrWithX(0) },
  {
    name: 'arr: {$elemMatch: {a: 1}}',
    filter: { arr: { $elemMatch: { a: 1 } } },
    expected: arrWithX(0),
  },
  {
    name: '$and of two array conditions: the last to match wins',
    filter: { $and: [{ arr: 'a' }, { arr: 5 }] },
    expected: arrWithX(3),
  },
  {
    name: '$and of the same two the other way round',
    filter: { $and: [{ arr: 5 }, { arr: 'a' }] },
    expected: arrWithX(1),
  },
  { name: 'no array condition at all', filter: {}, expected: NO_MATCH },
];

/** Rules beyond the table: the server's order, outermost array, whole-array conditions, other shapes. */
const RULES: Row[] = [
  { name: '$eq: null', filter: { arr: { $eq: null } }, expected: arrWithX(2) },
  { name: '$gt: 3 skips non-numbers', filter: { arr: { $gt: 3 } }, expected: arrWithX(3) },
  { name: '$type: string', filter: { arr: { $type: 'string' } }, expected: arrWithX(1) },
  {
    name: '$exists: true stands for the first element',
    filter: { arr: { $exists: true } },
    expected: arrWithX(0),
  },
  {
    name: '$all: the last operand wins',
    filter: { arr: { $all: ['a', 5] } },
    expected: arrWithX(3),
  },
  {
    name: '$ne is about the whole array: no index',
    filter: { arr: { $ne: 'zz' } },
    expected: NO_MATCH,
  },
  {
    name: '$nin is about the whole array: no index',
    filter: { arr: { $nin: [7] } },
    expected: NO_MATCH,
  },
  {
    name: '$size is about the whole array: no index',
    filter: { arr: { $size: 4 } },
    expected: NO_MATCH,
  },
  { name: 'the whole array as the operand: no index', filter: { arr: ARR }, expected: NO_MATCH },
  {
    name: '$or of other things: no index',
    filter: { $or: [{ arr: 5 }, { zzz: 1 }] },
    expected: NO_MATCH,
  },
  {
    name: '$or of equalities on one path is an $in',
    filter: { $or: [{ arr: 5 }, { arr: 'a' }] },
    expected: arrWithX(1),
  },
  {
    name: '$nor does not stop another condition',
    filter: { $nor: [{ arr: 9 }], arr: 'a' },
    expected: arrWithX(1),
  },
  {
    name: 'a numeric path segment names an index: no index',
    filter: { 'arr.0.a': 1 },
    expected: NO_MATCH,
  },
  {
    name: 'a field condition and a whole-array one: the field one gives the index',
    filter: { 'arr.a': 1, arr: { $size: 4 } },
    expected: arrWithX(0),
  },
  {
    name: 'equality is tried before $gt, whatever the key order',
    filter: { 'arr.a': 1, arr: { $gt: 3 } },
    expected: arrWithX(3),
  },
  {
    name: 'equality is tried before $gt, other key order',
    filter: { arr: { $gt: 3 }, 'arr.a': 1 },
    expected: arrWithX(3),
  },
  {
    name: 'two equalities: the later path wins, whatever the key order',
    filter: { 'arr.a': 1, arr: 5 },
    expected: arrWithX(0),
  },
  {
    name: 'the $ may update another path: it is one index per query',
    filter: { arr: 5 },
    update: { $set: { 'other.$': 'X' } },
    doc: { arr: ARR, other: [1, 2, 3, 4] },
    expected: { arr: ARR, other: [1, 2, 3, 'X'] },
  },
  {
    name: 'two arrays: the later path in the order is the one remembered',
    filter: { q: 2, r: 8 },
    update: { $set: { 'q.$': 'X' } },
    doc: { q: [1, 2], r: [8, 7] },
    expected: { q: ['X', 2], r: [8, 7] },
  },
  {
    name: '$gt then $lt are each tried alone: the later in the server order wins',
    filter: { arr: { $lt: 5, $gt: 0 } },
    doc: { arr: [9, 1, 4] },
    expected: { arr: ['X', 1, 4] },
  },
  {
    name: '$in: the first element in array order',
    filter: { arr: { $in: [4, 3] } },
    doc: { arr: [1, 3, 4] },
    expected: { arr: [1, 'X', 4] },
  },
  {
    name: 'a regex and an equality: the regex is tried last',
    filter: { $and: [{ arr: { $regex: 'b' } }, { arr: 'ab' }] },
    doc: { arr: ['b', 'ab'] },
    expected: { arr: ['X', 'ab'] },
  },
  {
    name: 'an $elemMatch needs one element to meet all its conditions',
    filter: { arr: { $elemMatch: { $gt: 1, $lt: 5 } } },
    doc: { arr: [0, 9, 3, 4] },
    expected: { arr: [0, 9, 'X', 4] },
  },
  {
    name: 'documents in the array: the field below the element',
    filter: { 'arr.k': { $in: [null] } },
    update: { $set: { 'arr.$.t': 'X' } },
    doc: { arr: [{ k: 1 }, { j: 1 }] },
    expected: { arr: [{ k: 1 }, { j: 1, t: 'X' }] },
  },
  {
    name: 'documents in the array: an embedded document compared in order',
    filter: { 'arr.k': { a: 1 } },
    update: { $set: { 'arr.$.t': 'X' } },
    doc: { arr: [{ k: { a: 2 } }, { k: { a: 1 } }] },
    expected: { arr: [{ k: { a: 2 } }, { k: { a: 1 }, t: 'X' }] },
  },
  {
    name: 'an array of arrays: an element that is an array is one value',
    filter: { arr: 5 },
    doc: { arr: [[5], [6], 5] },
    expected: { arr: [[5], [6], 'X'] },
  },
  {
    name: 'an array of arrays: the operand is the inner array',
    filter: { arr: [5] },
    doc: { arr: [[5], [6], 5] },
    expected: { arr: ['X', [6], 5] },
  },
  {
    name: 'nested arrays: the index is the outer one',
    filter: { 'x.y': 3 },
    update: { $set: { 'x.$.z': 'X' } },
    doc: { x: [{ y: [9] }, { y: [9] }, { y: [3, 9] }] },
    expected: { x: [{ y: [9] }, { y: [9] }, { y: [3, 9], z: 'X' }] },
  },
  {
    name: 'nested arrays: three levels, the outer index again',
    filter: { 'x.y.z': 3 },
    update: { $set: { 'x.$.w': 'X' } },
    doc: { x: [{ y: [{ z: 9 }] }, { y: [{ z: 9 }] }, { y: [{ z: 3 }, { z: 9 }] }] },
    expected: { x: [{ y: [{ z: 9 }] }, { y: [{ z: 9 }] }, { y: [{ z: 3 }, { z: 9 }], w: 'X' }] },
  },
  {
    name: 'an array under a document',
    filter: { 'o.arr': 5 },
    update: { $set: { 'o.arr.$': 'X' } },
    doc: { o: { arr: [1, 5] } },
    expected: { o: { arr: [1, 'X'] } },
  },
  {
    name: 'a null element is found by null, not by a missing field of another',
    filter: { 'arr.k': null },
    update: { $set: { 'arr.$.t': 'X' } },
    doc: { arr: [{ k: 1 }, { j: 1 }, { k: null }] },
    expected: { arr: [{ k: 1 }, { j: 1, t: 'X' }, { k: null }] },
  },
  {
    name: 'a field that is null, not an array: no index',
    filter: { arr: null },
    doc: { arr: null },
    expected: NO_MATCH,
  },
  {
    name: 'the first of equal elements',
    filter: { arr: 5 },
    doc: { arr: [5, 5, 5] },
    expected: { arr: ['X', 5, 5] },
  },
];

type Verb = 'updateOne' | 'findOneAndUpdate' | 'bulkUpdateOne';
const VERBS: Verb[] = ['updateOne', 'findOneAndUpdate', 'bulkUpdateOne'];

async function run(coll: TestCollection, verb: Verb, filter: Document, update: Document) {
  switch (verb) {
    case 'updateOne':
      return coll.updateOne(filter, update);
    case 'findOneAndUpdate':
      return coll.findOneAndUpdate(filter, update);
    case 'bulkUpdateOne':
      return coll.bulkWrite([{ updateOne: { filter, update } }]);
  }
}

describe(`Positional $ through the query matcher (${getTestModeName()})`, () => {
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

  const table = (title: string, rows: Row[]) => {
    describe(title, () => {
      for (const row of rows) {
        for (const verb of VERBS) {
          it(`${verb}: ${row.name}`, async () => {
            const coll = client.db(dbName).collection(`pos_${counter++}`);
            await coll.insertOne({ _id: 1, ...(row.doc ?? { arr: ARR }) });
            const update = row.update ?? { $set: { 'arr.$': 'X' } };
            // Each run starts from a document the filter picks out alone.
            const filter = { _id: 1, ...row.filter };

            if (row.expected === NO_MATCH) {
              await assert.rejects(run(coll, verb, filter, update), (error: unknown) => {
                const e = error as { code?: number; message: string };
                return e.code === 2 && e.message.includes(NO_MATCH);
              });
              return;
            }

            await run(coll, verb, filter, update);
            const { _id, ...stored } = (await coll.findOne({ _id: 1 })) as Document;
            assert.strictEqual(_id, 1);
            assert.deepStrictEqual(stored, row.expected);
          });
        }
      }
    });
  };

  table('the conditions of the plan, on arr = [{a:1,b:2}, "a", null, 5]', WITNESS);
  table("the rest of the server's rules", RULES);
});
