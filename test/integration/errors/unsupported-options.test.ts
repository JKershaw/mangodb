/**
 * An option MangoDB does not implement throws UnsupportedOptionError instead of being
 * silently ignored (MAN-74, a piece of MAN-65, finding-86f19d93).
 *
 * `find(f, {collation: {locale: 'en', strength: 2}})` returned 1 row where mongod returns 2:
 * the option was dropped on the floor. Every method now declares the options it honours,
 * a small set that cannot change a single-process file store's result is accepted without
 * effect, and anything else throws.
 *
 * MangoDB only: mongod honours collation, so there is nothing to compare. The error is
 * MangoDB's own (like UnsafeRegexError), so its text is ours; the class, `name`, the method
 * and the option it names are the contract.
 *
 * This is a CONTRACT CHANGE: inputs that were accepted and ignored now throw.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createRequire } from 'node:module';
import { createTestClient, isMongoDBMode, type TestClient } from '../../test-harness.ts';
import { MangoCollection } from '../../../src/index.ts';
import * as mango from '../../../src/index.ts';

type Loose = Record<string, (...args: unknown[]) => unknown>;
type Call = (c: Loose, options: Record<string, unknown>) => unknown;

const toArray = (cursor: unknown) => (cursor as { toArray(): Promise<unknown[]> }).toArray();

/**
 * Every collection method that takes an options argument (or, for bulkWrite, per-operation
 * options), and how to pass `options` to it. A method missing here fails the completeness
 * test below.
 */
const METHODS: Record<string, Call> = {
  insertOne: (c, o) => c.insertOne({ _id: 100 }, o),
  insertMany: (c, o) => c.insertMany([{ _id: 100 }], o),
  find: async (c, o) => toArray(c.find({}, o)),
  findOne: (c, o) => c.findOne({}, o),
  aggregate: async (c, o) => toArray(c.aggregate([{ $match: {} }], o)),
  countDocuments: (c, o) => c.countDocuments({}, o),
  estimatedDocumentCount: (c, o) => c.estimatedDocumentCount(o),
  distinct: (c, o) => c.distinct('a', {}, o),
  deleteOne: (c, o) => c.deleteOne({ _id: 1 }, o),
  deleteMany: (c, o) => c.deleteMany({ _id: 1 }, o),
  updateOne: (c, o) => c.updateOne({ _id: 1 }, { $set: { x: 1 } }, o),
  updateMany: (c, o) => c.updateMany({ _id: 1 }, { $set: { x: 1 } }, o),
  replaceOne: (c, o) => c.replaceOne({ _id: 1 }, { a: 'z' }, o),
  findOneAndUpdate: (c, o) => c.findOneAndUpdate({ _id: 1 }, { $set: { x: 1 } }, o),
  findOneAndReplace: (c, o) => c.findOneAndReplace({ _id: 1 }, { a: 'z' }, o),
  findOneAndDelete: (c, o) => c.findOneAndDelete({ _id: 1 }, o),
  bulkWrite: (c, o) => c.bulkWrite([{ insertOne: { document: { _id: 100 } } }], o),
  'bulkWrite updateOne': (c, o) =>
    c.bulkWrite([{ updateOne: { filter: { _id: 1 }, update: { $set: { x: 1 } }, ...o } }]),
  'bulkWrite updateMany': (c, o) =>
    c.bulkWrite([{ updateMany: { filter: { _id: 1 }, update: { $set: { x: 1 } }, ...o } }]),
  'bulkWrite replaceOne': (c, o) =>
    c.bulkWrite([{ replaceOne: { filter: { _id: 1 }, replacement: { a: 'z' }, ...o } }]),
  'bulkWrite deleteOne': (c, o) => c.bulkWrite([{ deleteOne: { filter: { _id: 1 }, ...o } }]),
  'bulkWrite deleteMany': (c, o) => c.bulkWrite([{ deleteMany: { filter: { _id: 1 }, ...o } }]),
};

/** Public collection methods that take no options bag, so no option can be ignored there. */
const TAKES_NO_OPTIONS = new Set([
  'constructor',
  'createIndex',
  'createIndexes',
  'dropIndex',
  'dropIndexes',
  'indexes',
  'listIndexes',
  'drop',
  'stats',
  'rename',
]);

/**
 * Options that are refused. Every option the driver's own types list for these methods
 * (mongodb 6.21) that MangoDB does not implement and that could change a result, plus one
 * name no driver has (a typo must not pass silently either).
 */
const REFUSED: Record<string, unknown> = {
  collation: { locale: 'en', strength: 2 },
  let: { x: 1 },
  bypassDocumentValidation: true,
  session: { id: 'not-undefined' },
  explain: true,
  returnKey: true,
  showRecordId: true,
  min: { a: 1 },
  max: { a: 9 },
  allowPartialResults: true,
  tailable: true,
  awaitData: true,
  oplogReplay: true,
  singleBatch: true,
  includeResultMetadata: true,
  ignoreUndefined: true,
  checkKeys: true,
  serializeFunctions: true,
  raw: true,
  promoteLongs: false,
  readConcern: { level: 'snapshot' },
  notAnOption: 1,
};

/** Accepted without effect: none can change what a single-process file store returns. */
const ACCEPTED: Record<string, unknown> = {
  writeConcern: { w: 1 },
  readConcern: { level: 'local' },
  readPreference: 'primary',
  maxTimeMS: 1000,
  timeoutMS: 1000,
  comment: 'a comment',
  batchSize: 10,
  allowDiskUse: true,
  noCursorTimeout: true,
  w: 1,
  j: false,
  wtimeout: 1000,
  session: undefined,
};

describe(
  'UnsupportedOptionError (MangoDB only: mongod honours these options)',
  {
    skip: isMongoDBMode(),
  },
  () => {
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

    async function fresh() {
      const coll = client.db(dbName).collection(`unsupported_${n++}`);
      await coll.insertMany([
        { _id: 1, a: 'a' },
        { _id: 2, a: 'A' },
        { _id: 3, a: 'b' },
      ]);
      return { coll, c: coll as unknown as Loose };
    }

    async function threw(fn: () => unknown): Promise<Record<string, unknown> | undefined> {
      try {
        await fn();
      } catch (err) {
        return err as Record<string, unknown>;
      }
      return undefined;
    }

    it('is exported, is a MongoServerError, and has its own name', () => {
      const Cls = (mango as Record<string, unknown>).UnsupportedOptionError as
        | (new (method: string, option: string) => Error)
        | undefined;
      assert.strictEqual(typeof Cls, 'function', 'UnsupportedOptionError is not exported');
      const err = new Cls!('find', 'collation');
      assert.ok(err instanceof mango.MongoServerError);
      assert.strictEqual(err.name, 'UnsupportedOptionError');
      assert.match(err.message, /find/);
      assert.match(err.message, /collation/);
    });

    it('find(f, {collation}) throws instead of returning the unfolded match', async () => {
      const { c } = await fresh();
      const err = await threw(() =>
        toArray(c.find({ a: 'a' }, { collation: { locale: 'en', strength: 2 } }))
      );
      assert.ok(err, 'find ignored collation (it returned rows)');
      assert.strictEqual(err.name, 'UnsupportedOptionError');
    });

    describe('every method x every refused option', () => {
      for (const [method, call] of Object.entries(METHODS)) {
        for (const [option, value] of Object.entries(REFUSED)) {
          it(`${method} refuses ${option}`, async () => {
            const { c } = await fresh();
            const err = await threw(() => call(c, { [option]: value }));
            assert.ok(err, `${method} accepted ${option} and ignored it`);
            assert.strictEqual(err.name, 'UnsupportedOptionError', String(err.message));
            assert.ok(err instanceof mango.MongoServerError);
            assert.match(String(err.message), new RegExp(`\\b${option}\\b`), 'names the option');
            const base = method.split(' ')[0];
            assert.match(String(err.message), new RegExp(`\\b${base}\\b`), 'names the method');
          });
        }
      }

      it('a refused write changes nothing', async () => {
        const { coll, c } = await fresh();
        for (const method of Object.keys(METHODS)) {
          await threw(() => METHODS[method](c, { collation: { locale: 'en' } }));
        }
        assert.deepStrictEqual(await coll.find({}, { sort: { _id: 1 } }).toArray(), [
          { _id: 1, a: 'a' },
          { _id: 2, a: 'A' },
          { _id: 3, a: 'b' },
        ]);
      });

      it('bulkWrite throws the refusal itself, not a MongoBulkWriteError wrapping it', async () => {
        const { c } = await fresh();
        const err = await threw(() =>
          c.bulkWrite([
            {
              updateOne: {
                filter: { _id: 1 },
                update: { $set: { x: 1 } },
                collation: { locale: 'en' },
              },
            },
          ])
        );
        assert.ok(err);
        assert.strictEqual(err.name, 'UnsupportedOptionError');
      });

      it('an aggregate cursor created with a refused option throws on use', async () => {
        const { c } = await fresh();
        const err = await threw(() => toArray(c.aggregate([], { collation: { locale: 'en' } })));
        assert.ok(err);
        assert.strictEqual(err.name, 'UnsupportedOptionError');
      });
    });

    describe('every method x every accepted-without-effect option', () => {
      for (const [method, call] of Object.entries(METHODS)) {
        for (const [option, value] of Object.entries(ACCEPTED)) {
          it(`${method} accepts ${option}`, async () => {
            const { c } = await fresh();
            const err = await threw(() => call(c, { [option]: value }));
            assert.strictEqual(
              err,
              undefined,
              `${method} refused ${option}: ${String(err?.message)}`
            );
          });
        }
      }

      it('limit is accepted by findOne alone, where the server ignores it', async () => {
        const { c } = await fresh();
        // Honoured by find and countDocuments, ignored by findOne, refused everywhere else.
        const acceptsLimit = new Set(['find', 'countDocuments', 'findOne']);
        for (const [method, call] of Object.entries(METHODS)) {
          const err = await threw(() => call(c, { limit: 2 }));
          if (acceptsLimit.has(method)) {
            assert.strictEqual(err, undefined, `${method} refused limit: ${String(err?.message)}`);
          } else {
            assert.ok(err, `${method} accepted limit and ignored it`);
            assert.strictEqual(err.name, 'UnsupportedOptionError');
          }
        }
      });

      it('a session that is not undefined is refused (only undefined passes)', async () => {
        const { c } = await fresh();
        const err = await threw(() => c.find({}, { session: {} }));
        assert.ok(err);
        assert.strictEqual(err.name, 'UnsupportedOptionError');
      });
    });

    describe('completeness', () => {
      it('every public method MangoCollection shares with the driver Collection is in the table', () => {
        const require = createRequire(import.meta.url);
        const driver = require('mongodb') as { Collection: { prototype: object } };
        const driverNames = new Set(Object.getOwnPropertyNames(driver.Collection.prototype));
        const mine = Object.getOwnPropertyNames(MangoCollection.prototype).filter(
          (name) =>
            typeof (MangoCollection.prototype as unknown as Record<string, unknown>)[name] ===
            'function'
        );
        const shared = mine.filter((name) => driverNames.has(name));
        const known = new Set([
          ...Object.keys(METHODS).map((k) => k.split(' ')[0]),
          ...TAKES_NO_OPTIONS,
        ]);
        const missing = shared.filter((name) => !known.has(name));
        assert.deepStrictEqual(
          missing,
          [],
          `methods with no entry in the options table (add them to METHODS, or to TAKES_NO_OPTIONS if they take no options): ${missing.join(', ')}`
        );
      });
    });
  }
);
