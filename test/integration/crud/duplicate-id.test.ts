/**
 * MAN-75 (finding-9964603e): a second document with an `_id` that is already
 * stored is refused with code 11000 on EVERY path that can write one, in
 * both test modes.
 *
 * The paths are the write sites of `src/collection.ts` (every caller of
 * `writeDocuments` that adds a document): `insertOne`, `insertMany`
 * (ordered and not), `performUpdate` (`updateOne`, `updateMany`),
 * `replaceLocked` (`replaceOne`), `findOneAndReplace`, `findOneAndUpdate`,
 * `_replaceAll` (`$out`), and `bulkWrite`, which has no write site of its own
 * and calls the verbs. `$merge` inserts through `insertOneLocked` and
 * replaces through `replaceLocked`. A guard test below fails when a new
 * public write method appears that this table does not name.
 *
 * Every expected code, name and message was observed on a real mongod 8.2.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  isMongoDBMode,
  type TestClient,
} from '../../test-harness.ts';
import { MangoCollection } from '../../../src/index.ts';

const UPDATE = 'Plan executor error during update :: caused by :: ';
const FAM = 'Plan executor error during findAndModify :: caused by :: ';

interface DupCase {
  /** Name shown by the runner. */
  label: string;
  /** The write that adds a second `_id: 1`, on a collection holding `{ _id: 1, x: 'a' }`. */
  run: (coll: any) => Promise<unknown>;
  /** What the driver throws: a write error has no codeName, a command error has. */
  name: 'MongoServerError' | 'MongoBulkWriteError';
  codeName: string | undefined;
  /** Text before `E11000` in the message. */
  prefix: string;
  /** Documents the failed call may leave besides the original one. */
  extraIds?: unknown[];
}

const insertPaths: DupCase[] = [
  {
    label: 'insertOne',
    run: (c) => c.insertOne({ _id: 1 }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: '',
  },
  {
    label: 'insertMany (ordered)',
    run: (c) => c.insertMany([{ _id: 2 }, { _id: 1 }]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: '',
    extraIds: [2],
  },
  {
    label: 'insertMany (unordered)',
    run: (c) => c.insertMany([{ _id: 1 }], { ordered: false }),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: '',
  },
  {
    label: 'bulkWrite insertOne',
    run: (c) => c.bulkWrite([{ insertOne: { document: { _id: 1 } } }]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: '',
  },
];

const upsertPaths: DupCase[] = [
  {
    label: 'updateOne upsert, _id from the filter',
    run: (c) => c.updateOne({ _id: 1, x: 'zz' }, { $set: { y: 1 } }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'updateMany upsert, _id from the filter',
    run: (c) => c.updateMany({ _id: 1, x: 'zz' }, { $set: { y: 1 } }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'updateOne upsert, _id from $setOnInsert',
    run: (c) => c.updateOne({ x: 'zz' }, { $setOnInsert: { _id: 1 } }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'replaceOne upsert, _id in the replacement',
    run: (c) => c.replaceOne({ x: 'zz' }, { _id: 1, y: 1 }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'replaceOne upsert, _id from the filter',
    run: (c) => c.replaceOne({ _id: 1, x: 'zz' }, { y: 1 }, { upsert: true }),
    name: 'MongoServerError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'findOneAndUpdate upsert, _id from the filter',
    run: (c) => c.findOneAndUpdate({ _id: 1, x: 'zz' }, { $set: { y: 1 } }, { upsert: true }),
    name: 'MongoServerError',
    codeName: 'DuplicateKey',
    prefix: FAM,
  },
  {
    label: 'findOneAndReplace upsert, _id in the replacement',
    run: (c) => c.findOneAndReplace({ x: 'zz' }, { _id: 1, y: 1 }, { upsert: true }),
    name: 'MongoServerError',
    codeName: 'DuplicateKey',
    prefix: FAM,
  },
  {
    label: 'findOneAndReplace upsert, _id from the filter',
    run: (c) => c.findOneAndReplace({ _id: 1, x: 'zz' }, { y: 1 }, { upsert: true }),
    name: 'MongoServerError',
    codeName: 'DuplicateKey',
    prefix: FAM,
  },
  {
    label: 'bulkWrite updateOne upsert',
    run: (c) =>
      c.bulkWrite([
        { updateOne: { filter: { _id: 1, x: 'zz' }, update: { $set: { y: 1 } }, upsert: true } },
      ]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'bulkWrite updateMany upsert',
    run: (c) =>
      c.bulkWrite([
        { updateMany: { filter: { _id: 1, x: 'zz' }, update: { $set: { y: 1 } }, upsert: true } },
      ]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'bulkWrite replaceOne upsert, _id in the replacement',
    run: (c) =>
      c.bulkWrite([
        { replaceOne: { filter: { x: 'zz' }, replacement: { _id: 1, y: 1 }, upsert: true } },
      ]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: UPDATE,
  },
  {
    label: 'bulkWrite replaceOne upsert, _id from the filter',
    run: (c) =>
      c.bulkWrite([
        { replaceOne: { filter: { _id: 1, x: 'zz' }, replacement: { y: 1 }, upsert: true } },
      ]),
    name: 'MongoBulkWriteError',
    codeName: undefined,
    prefix: UPDATE,
  },
];

describe(`Duplicate _id on every write path (${getTestModeName()})`, () => {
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

  /** A collection holding the one document `{ _id: 1, x: 'a' }`. */
  async function fresh(): Promise<{ coll: any; name: string }> {
    const name = `dup_${n++}`;
    const coll = client.db(dbName).collection(name) as any;
    await coll.insertOne({ _id: 1, x: 'a' });
    return { coll, name };
  }

  async function assertRefused(c: DupCase): Promise<void> {
    const { coll, name } = await fresh();
    let caught: any;
    try {
      await c.run(coll);
    } catch (error) {
      caught = error;
    }
    assert.ok(caught, `${c.label}: nothing was thrown`);
    assert.deepStrictEqual(
      { name: caught.name, code: caught.code, codeName: caught.codeName },
      { name: c.name, code: 11000, codeName: c.codeName }
    );
    assert.strictEqual(
      caught.message,
      `${c.prefix}E11000 duplicate key error collection: ${dbName}.${name} index: _id_ dup key: { _id: 1 }`
    );

    // The stored document is untouched and no second `_id: 1` exists.
    const docs = (await coll.find({}).toArray()) as Array<{ _id: unknown }>;
    assert.deepStrictEqual(await coll.findOne({ _id: 1 }), { _id: 1, x: 'a' });
    assert.deepStrictEqual(
      docs.map((d) => d._id).sort(),
      [1, ...(c.extraIds ?? [])].sort(),
      `${c.label}: stored _ids`
    );
  }

  describe('insert paths', () => {
    for (const c of insertPaths) {
      it(`${c.label}: 11000`, async () => assertRefused(c));
    }
  });

  describe('upsert paths: the upserted document would repeat an existing _id', () => {
    for (const c of upsertPaths) {
      it(`${c.label}: 11000`, async () => assertRefused(c));
    }
  });

  describe('a replacement upsert takes its _id from the filter', () => {
    // Observed on mongod 8.2. `ok` is the stored document; `err` the code and
    // the text after the command prefix. The rule is the server's equality
    // inference on `_id`: a plain value, $eq, a one-element $in, $and, a
    // one-element $or. A range, a regex, a longer $in or $or and $nor give a
    // new ObjectId.
    type Case = [string, Record<string, unknown>, Record<string, unknown>, unknown];
    const FIVE = { _id: 5, y: 1 };
    const NEW = 'new ObjectId';
    const cases: Case[] = [
      ['plain', { _id: 5, x: 'z' }, { y: 1 }, FIVE],
      ['$eq', { _id: { $eq: 5 }, x: 'z' }, { y: 1 }, FIVE],
      ['$and', { $and: [{ _id: 5 }, { x: 'z' }] }, { y: 1 }, FIVE],
      ['$and $eq', { $and: [{ _id: { $eq: 5 } }, { x: 'z' }] }, { y: 1 }, FIVE],
      ['nested $and', { $and: [{ $and: [{ _id: 5 }] }] }, { y: 1 }, FIVE],
      ['one-element $in', { _id: { $in: [5] }, x: 'z' }, { y: 1 }, FIVE],
      ['one-element $or', { $and: [{ $or: [{ _id: 5 }] }] }, { y: 1 }, FIVE],
      ['$eq beside $gt', { _id: { $eq: 5, $gt: 1 }, x: 'z' }, { y: 1 }, FIVE],
      ['embedded document', { _id: { a: 1 }, x: 'z' }, { y: 1 }, { _id: { a: 1 }, y: 1 }],
      ['null', { _id: null, x: 'z' }, { y: 1 }, { _id: null, y: 1 }],
      ['same _id in the replacement', { _id: 5, x: 'z' }, { _id: 5, y: 1 }, FIVE],
      ['_id only in the replacement', { x: 'z' }, { y: 1, _id: 6 }, { _id: 6, y: 1 }],
      ['$gt', { _id: { $gt: 4 }, x: 'z' }, { y: 1 }, NEW],
      ['two-element $or', { $or: [{ _id: 5 }, { _id: 6 }], x: 'z' }, { y: 1 }, NEW],
      ['two-element $in', { _id: { $in: [5, 6] } }, { y: 1 }, NEW],
      ['empty $in', { _id: { $in: [] } }, { y: 1 }, NEW],
      ['$exists', { _id: { $exists: true } }, { y: 1 }, NEW],
      ['$nor', { $nor: [{ _id: 5 }] }, { y: 1 }, NEW],
      ['regex', { _id: /a/, x: 'z' }, { y: 1 }, NEW],
      ['no _id in the filter', { x: 'z' }, { y: 1 }, NEW],
      ['empty filter', {}, { y: 1 }, NEW],
    ];
    const errors: Array<
      [string, Record<string, unknown>, Record<string, unknown>, number, string]
    > = [
      [
        'conflicting _id in the replacement',
        { _id: 5, x: 'z' },
        { _id: 6, y: 1 },
        66,
        "After applying the update, the (immutable) field '_id' was found to have been altered to _id: 6",
      ],
      [
        'dotted _id path',
        { '_id.a': 1, x: 'z' },
        { y: 1 },
        111,
        "field at '_id' must be exactly specified, field at sub-path '_id.a'found",
      ],
      [
        'array _id',
        { _id: [1, 2], x: 'z' },
        { y: 1 },
        54,
        "After applying the update to the document, the (immutable) field '_id' was found to be an array or array descendant.",
      ],
      [
        '_id matched twice',
        { $and: [{ _id: 5 }, { _id: 6 }] },
        { y: 1 },
        54,
        "cannot infer query fields to set, path '_id' is matched twice",
      ],
    ];

    const verbs: Array<[string, string, (c: any, f: any, r: any) => Promise<unknown>]> = [
      ['replaceOne', UPDATE, (c, f, r) => c.replaceOne(f, r, { upsert: true })],
      ['findOneAndReplace', FAM, (c, f, r) => c.findOneAndReplace(f, r, { upsert: true })],
      [
        'bulkWrite replaceOne',
        UPDATE,
        (c, f, r) => c.bulkWrite([{ replaceOne: { filter: f, replacement: r, upsert: true } }]),
      ],
    ];

    for (const [verb, prefix, run] of verbs) {
      for (const [label, filter, replacement, expected] of cases) {
        it(`${verb}: ${label}`, async () => {
          const coll = client.db(dbName).collection(`dup_${n++}`) as any;
          await run(coll, filter, replacement);
          const docs = await coll.find({}).toArray();
          assert.strictEqual(docs.length, 1);
          if (expected === NEW) {
            const { _id, ...rest } = docs[0];
            assert.strictEqual(typeof _id, 'object', 'a generated ObjectId');
            assert.strictEqual(_id.constructor.name, 'ObjectId');
            assert.deepStrictEqual(rest, replacement);
          } else {
            assert.deepStrictEqual(docs[0], expected);
          }
          // The _id comes first, as the server stores it.
          assert.strictEqual(Object.keys(docs[0])[0], '_id');
        });
      }
      for (const [label, filter, replacement, code, message] of errors) {
        it(`${verb}: ${label} is ${code}`, async () => {
          const coll = client.db(dbName).collection(`dup_${n++}`) as any;
          let caught: any;
          try {
            await run(coll, filter, replacement);
          } catch (error) {
            caught = error;
          }
          assert.ok(caught, 'nothing was thrown');
          assert.strictEqual(caught.code, code);
          assert.strictEqual(caught.message, prefix + message);
          assert.strictEqual(await coll.countDocuments({}), 0);
        });
      }
    }
  });

  describe('aggregation writes', () => {
    it('$out: documents with the same _id are refused with 11000', async () => {
      const { coll, name } = await fresh();
      let caught: any;
      try {
        // The collection unioned with itself yields `_id: 1` twice.
        await coll.aggregate([{ $unionWith: { coll: name } }, { $out: 'dup_out' }]).toArray();
      } catch (error) {
        caught = error;
      }
      assert.ok(caught, 'nothing was thrown');
      assert.deepStrictEqual(
        { name: caught.name, code: caught.code, codeName: caught.codeName },
        { name: 'MongoServerError', code: 11000, codeName: 'DuplicateKey' }
      );
      // mongod names its temporary collection in the message; the rest is fixed.
      assert.match(
        caught.message,
        new RegExp(
          `^Executor error during aggregate command on namespace: ${dbName}\\.${name} :: caused by :: E11000 duplicate key error collection: ${dbName}\\.\\S+ index: _id_ dup key: \\{ _id: 1 \\}$`
        )
      );
    });
  });

  describe('every public write method is on the list', () => {
    // MangoDB only: the class under test is MangoDB's own.
    it('a write method that is not covered above fails here', { skip: isMongoDBMode() }, () => {
      const covered = new Set([
        'insertOne',
        'insertMany',
        'updateOne',
        'updateMany',
        'replaceOne',
        'findOneAndReplace',
        'findOneAndUpdate',
        'bulkWrite',
        // `$out` / `$merge` entry points
        '_replaceAll',
        '_mergeOne',
        // Private bodies the verbs above call under the file lock
        'insertOneLocked',
        'replaceLocked',
        'updateLocked',
      ]);
      // Methods that write but can never add a document.
      const cannotAddDocuments = new Set([
        'deleteOne',
        'deleteMany',
        'findOneAndDelete',
        'createIndex',
        'createIndexes',
        'dropIndex',
        'dropIndexes',
        'drop',
        'rename',
      ]);
      const writeLike = Object.getOwnPropertyNames(MangoCollection.prototype).filter((m) =>
        /^(insert|update|replace|upsert|bulk|merge|_merge|_replace|findOneAnd|delete|drop|rename|create)/.test(
          m
        )
      );
      const unknown = writeLike.filter((m) => !covered.has(m) && !cannotAddDocuments.has(m));
      assert.deepStrictEqual(unknown, [], 'name the new write method in this test');
      for (const m of covered) {
        assert.ok(writeLike.includes(m), `${m} is on the list but no longer exists`);
      }
    });
  });
});
