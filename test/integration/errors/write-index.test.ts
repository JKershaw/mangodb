/**
 * MAN-13: exact server errors for writes (update operators, replacements,
 * duplicate keys), index management and collection rename.
 *
 * Every expected value below was taken from a real mongod 8.2, except `dropIndex` of a missing
 * index, which is the 8.3 answer (it does nothing).
 *
 * How the driver surfaces a failure depends on the command that failed:
 * - `insert`/`update`/`delete` report failures as write errors; the driver
 *   rethrows the first one as a MongoServerError that has `index: 0` and NO
 *   `codeName` (the write error carries none).
 * - `insertMany` and `bulkWrite` throw a MongoBulkWriteError (no `codeName`).
 * - Command errors (`findAndModify`, `createIndexes`, `dropIndexes`,
 *   `renameCollection`, `find`) carry the `codeName`.
 * - Update failures that happen while applying the update to a matched
 *   document are prefixed with "Plan executor error during update :: caused
 *   by :: " (`findAndModify` for findOneAnd*); failures found while parsing
 *   the update document are not, and are raised even when nothing matches.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { ObjectId } from 'bson';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { assertServerError } from './assert-server-error.ts';

const UPDATE = 'Plan executor error during update :: caused by :: ';
const FAM = 'Plan executor error during findAndModify :: caused by :: ';
const UUID = '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}';

function escapeRegExp(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/** A write error: the driver gives it no codeName. */
async function assertWriteError(
  fn: () => Promise<unknown>,
  expected: { code: number; message: string | RegExp; name?: string }
): Promise<void> {
  await assertServerError(fn, {
    ...expected,
    codeName: undefined as unknown as string,
  });
}

describe(`Write and index errors (${getTestModeName()})`, () => {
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

  /** A fresh collection name for each case. */
  function fresh(): { coll: any; name: string } {
    const name = `wi_${n++}`;
    return { coll: client.db(dbName).collection(name) as any, name };
  }

  /** A collection holding one document `{ _id: 1, ...doc }`. */
  async function withDoc(doc: Record<string, unknown>): Promise<any> {
    const { coll } = fresh();
    await coll.insertOne({ _id: 1, ...doc });
    return coll;
  }

  describe('update operators: errors parsing the update document', () => {
    const cases: Array<[string, Record<string, unknown>, Record<string, unknown>, number, string]> =
      [
        [
          '$inc non-numeric argument',
          { a: 1 },
          { $inc: { a: 'x' } },
          14,
          'Cannot increment with non-numeric argument: {a: "x"}',
        ],
        [
          '$inc object argument on dotted path',
          { a: 1 },
          { $inc: { 'a.b': { x: 1 } } },
          14,
          'Cannot increment with non-numeric argument: {a.b: { x: 1 }}',
        ],
        [
          '$mul non-numeric argument',
          { a: 1 },
          { $mul: { a: 'x' } },
          14,
          'Cannot multiply with non-numeric argument: {a: "x"}',
        ],
        ['$pop 2', { a: [1] }, { $pop: { a: 2 } }, 9, '$pop expects 1 or -1, found: 2'],
        ['$pop string', { a: [1] }, { $pop: { a: 'x' } }, 9, 'Expected a number in: a: "x"'],
        ['$pop 1.5', { a: [1] }, { $pop: { a: 1.5 } }, 9, 'Expected an integer: a: 1.5'],
        [
          '$pullAll non-array argument',
          { a: [1] },
          { $pullAll: { a: 1 } },
          2,
          '$pullAll requires an array argument but was given a int',
        ],
        [
          '$pullAll string argument',
          { a: [1] },
          { $pullAll: { a: 'x' } },
          2,
          '$pullAll requires an array argument but was given a string',
        ],
        [
          '$rename to a number',
          { a: 1 },
          { $rename: { a: 5 } },
          2,
          "The 'to' field for $rename must be a string: a: 5",
        ],
        [
          '$rename to itself',
          { a: 1 },
          { $rename: { a: 'a' } },
          2,
          'The source and target field for $rename must differ: a: "a"',
        ],
        [
          '$currentDate bad $type',
          {},
          { $currentDate: { a: { $type: 'x' } } },
          2,
          "The '$type' string field is required to be 'date' or 'timestamp': {$currentDate: {field : {$type: 'date'}}}",
        ],
        [
          '$currentDate string',
          {},
          { $currentDate: { a: 'x' } },
          2,
          "string is not valid type for $currentDate. Please use a boolean ('true') or a $type expression ({$type: 'timestamp/date'}).",
        ],
        [
          '$currentDate number',
          {},
          { $currentDate: { a: 1 } },
          2,
          "int is not valid type for $currentDate. Please use a boolean ('true') or a $type expression ({$type: 'timestamp/date'}).",
        ],
        [
          '$currentDate unknown option',
          {},
          { $currentDate: { a: { foo: 1 } } },
          2,
          'Unrecognized $currentDate option: foo',
        ],
        [
          '$bit with a number',
          { a: 1 },
          { $bit: { a: 5 } },
          2,
          'The $bit modifier is not compatible with a int. You must pass in an embedded document: {$bit: {field: {and/or/xor: #}}',
        ],
        [
          '$bit with an empty document',
          { a: 1 },
          { $bit: { a: {} } },
          2,
          'You must pass in at least one bitwise operation. The format is: {$bit: {field: {and/or/xor: #}}',
        ],
        [
          '$bit unknown operation',
          { a: 1 },
          { $bit: { a: { nand: 1 } } },
          2,
          "The $bit modifier only supports 'and', 'or', and 'xor', not 'nand' which is an unknown operator: {nand: 1}",
        ],
        [
          '$bit non-integer operand',
          { a: 1 },
          { $bit: { a: { and: 1.5 } } },
          2,
          "The $bit modifier field must be an Integer(32/64 bit); a 'double' is not supported here: {and: 1.5}",
        ],
        [
          '$bit string operand',
          { a: 1 },
          { $bit: { a: { or: 'x' } } },
          2,
          'The $bit modifier field must be an Integer(32/64 bit); a \'string\' is not supported here: {or: "x"}',
        ],
        [
          '$push $position fraction',
          { a: [] },
          { $push: { a: { $each: [1], $position: 1.5 } } },
          2,
          'The value for $position must be an integer value, not of type: double',
        ],
        [
          '$push $sort 2',
          { a: [] },
          { $push: { a: { $each: [1], $sort: 2 } } },
          2,
          'The $sort element value must be either 1 or -1',
        ],
        [
          '$push $sort field 2',
          { a: [] },
          { $push: { a: { $each: [], $sort: { x: 2 } } } },
          2,
          'The sort element value must be either 1 or -1',
        ],
        [
          '$push $slice fraction',
          { a: [] },
          { $push: { a: { $each: [1], $slice: 1.5 } } },
          2,
          'The value for $slice must be an integer value but was given type: double',
        ],
        [
          '$push $each not an array',
          { a: [] },
          { $push: { a: { $each: 1 } } },
          2,
          'The argument to $each in $push must be an array but it was of type: int',
        ],
        [
          '$addToSet $each not an array',
          { a: [] },
          { $addToSet: { a: { $each: 1 } } },
          14,
          'The argument to $each in $addToSet must be an array but it was of type int',
        ],
      ];

    for (const [label, doc, update, code, message] of cases) {
      it(`updateOne: ${label}`, async () => {
        const coll = await withDoc(doc);
        await assertWriteError(() => coll.updateOne({ _id: 1 }, update), { code, message });
      });
    }

    it('is raised even when no document matches', async () => {
      const coll = await withDoc({ a: [1] });
      await assertWriteError(() => coll.updateOne({ _id: 999 }, { $pop: { a: 2 } }), {
        code: 9,
        message: '$pop expects 1 or -1, found: 2',
      });
    });

    it('arrayFilters: missing identifier', async () => {
      const coll = await withDoc({ a: [1, 2] });
      await assertWriteError(() => coll.updateOne({ _id: 1 }, { $set: { 'a.$[x]': 9 } }), {
        code: 2,
        message: "No array filter found for identifier 'x' in path 'a.$[x]'",
      });
    });

    it('findOneAndUpdate carries the codeName', async () => {
      const coll = await withDoc({ a: [1] });
      await assertServerError(() => coll.findOneAndUpdate({ _id: 1 }, { $pop: { a: 2 } }), {
        code: 9,
        codeName: 'FailedToParse',
        message: '$pop expects 1 or -1, found: 2',
      });
    });
  });

  describe('update operators: errors applying the update to a document', () => {
    const cases: Array<[string, Record<string, unknown>, Record<string, unknown>, number, string]> =
      [
        [
          'positional $ without a query match',
          { a: [1, 2] },
          { $set: { 'a.$': 9 } },
          2,
          'The positional operator did not find the match needed from the query.',
        ],
        [
          '$push to an int',
          { a: 1 },
          { $push: { a: 2 } },
          2,
          "The field 'a' must be an array but is of type int in document {_id: 1}",
        ],
        [
          '$push to a nested string',
          { a: { b: 's' } },
          { $push: { 'a.b': 2 } },
          2,
          "The field 'a.b' must be an array but is of type string in document {_id: 1}",
        ],
        [
          '$push to null',
          { a: null },
          { $push: { a: 2 } },
          2,
          "The field 'a' must be an array but is of type null in document {_id: 1}",
        ],
        [
          '$addToSet to an int',
          { a: 1 },
          { $addToSet: { a: 2 } },
          2,
          "Cannot apply $addToSet to non-array field. Field named 'a' has non-array type int",
        ],
        [
          '$addToSet to a nested bool',
          { a: { b: true } },
          { $addToSet: { 'a.b': 2 } },
          2,
          "Cannot apply $addToSet to non-array field. Field named 'b' has non-array type bool",
        ],
        [
          '$inc a string',
          { a: 's' },
          { $inc: { a: 1 } },
          14,
          "Cannot apply $inc to a value of non-numeric type. {_id: 1} has the field 'a' of non-numeric type string",
        ],
        [
          '$inc a nested string',
          { a: { b: 's' } },
          { $inc: { 'a.b': 1 } },
          14,
          "Cannot apply $inc to a value of non-numeric type. {_id: 1} has the field 'b' of non-numeric type string",
        ],
        [
          '$inc null',
          { a: null },
          { $inc: { a: 1 } },
          14,
          "Cannot apply $inc to a value of non-numeric type. {_id: 1} has the field 'a' of non-numeric type null",
        ],
        [
          '$mul a string',
          { a: 's' },
          { $mul: { a: 2 } },
          14,
          "Cannot apply $mul to a value of non-numeric type. {_id: 1} has the field 'a' of non-numeric type string",
        ],
        [
          '$pop an int',
          { a: 1 },
          { $pop: { a: 1 } },
          14,
          "Path 'a' contains an element of non-array type 'int'",
        ],
        [
          '$pop a nested int',
          { a: { b: 1 } },
          { $pop: { 'a.b': 1 } },
          14,
          "Path 'a.b' contains an element of non-array type 'int'",
        ],
        [
          '$pull from an int',
          { a: 1 },
          { $pull: { a: 1 } },
          2,
          'Cannot apply $pull to a non-array value',
        ],
        [
          '$pullAll from an int',
          { a: 1 },
          { $pullAll: { a: [1] } },
          2,
          'Cannot apply $pull to a non-array value',
        ],
        [
          '$bit on a string',
          { a: 's' },
          { $bit: { a: { and: 1 } } },
          2,
          'Cannot apply $bit to a value of non-integral type._id: 1 has the field a of non-integer type string',
        ],
        [
          '$bit on a double',
          { a: { b: 1.5 } },
          { $bit: { 'a.b': { and: 1 } } },
          2,
          'Cannot apply $bit to a value of non-integral type._id: 1 has the field b of non-integer type double',
        ],
      ];

    for (const [label, doc, update, code, message] of cases) {
      it(`updateOne: ${label}`, async () => {
        const coll = await withDoc(doc);
        await assertWriteError(() => coll.updateOne({ _id: 1 }, update), {
          code,
          message: UPDATE + message,
        });
      });
    }

    it('updateMany uses the same prefix', async () => {
      const coll = await withDoc({ a: 's' });
      await assertWriteError(() => coll.updateMany({}, { $inc: { a: 1 } }), {
        code: 14,
        message:
          UPDATE +
          "Cannot apply $inc to a value of non-numeric type. {_id: 1} has the field 'a' of non-numeric type string",
      });
    });

    it('nothing is raised when no document matches', async () => {
      const coll = await withDoc({ a: 's' });
      const res = await coll.updateOne({ _id: 2 }, { $inc: { a: 1 } });
      assert.strictEqual(res.matchedCount, 0);
    });

    it('findOneAndUpdate renders an ObjectId _id', async () => {
      const { coll } = fresh();
      const id = new ObjectId('64b7f0f0f0f0f0f0f0f0f0f0');
      await coll.insertOne({ _id: id, s: 'x' });
      await assertServerError(() => coll.findOneAndUpdate({}, { $inc: { s: 1 } }), {
        code: 14,
        codeName: 'TypeMismatch',
        message:
          FAM +
          "Cannot apply $inc to a value of non-numeric type. {_id: ObjectId('64b7f0f0f0f0f0f0f0f0f0f0')} has the field 's' of non-numeric type string",
      });
    });

    it('findOneAndUpdate renders a string, nested and date _id', async () => {
      const { coll } = fresh();
      await coll.insertOne({ _id: 'k', s: 'x' });
      await coll.insertOne({ _id: { x: 1, y: [1, 'a'] }, s: 'x' });
      await coll.insertOne({ _id: new Date('2024-01-02T03:04:05.678Z'), s: 'x' });
      await assertServerError(() => coll.findOneAndUpdate({ _id: 'k' }, { $push: { s: 1 } }), {
        code: 2,
        codeName: 'BadValue',
        message:
          FAM + `The field 's' must be an array but is of type string in document {_id: "k"}`,
      });
      await assertServerError(() => coll.findOneAndUpdate({ '_id.x': 1 }, { $push: { s: 1 } }), {
        code: 2,
        codeName: 'BadValue',
        message:
          FAM +
          `The field 's' must be an array but is of type string in document {_id: { x: 1, y: [ 1, "a" ] }}`,
      });
      await assertServerError(
        () =>
          coll.findOneAndUpdate(
            { _id: new Date('2024-01-02T03:04:05.678Z') },
            { $bit: { s: { and: 1 } } }
          ),
        {
          code: 2,
          codeName: 'BadValue',
          message:
            FAM +
            'Cannot apply $bit to a value of non-integral type._id: new Date(1704164645678) has the field s of non-integer type string',
        }
      );
    });
  });

  describe('replacement documents', () => {
    it('replaceOne: first key is an operator (driver check)', async () => {
      const coll = await withDoc({ a: 1 });
      await assertServerError(() => coll.replaceOne({ _id: 1 }, { $set: { a: 1 } }), {
        name: 'MongoInvalidArgumentError',
        code: undefined as unknown as number,
        codeName: undefined as unknown as string,
        message: 'Replacement document must not contain atomic operators',
      });
    });

    it('findOneAndReplace: first key is an operator (driver check)', async () => {
      const coll = await withDoc({ a: 1 });
      await assertServerError(() => coll.findOneAndReplace({ _id: 1 }, { $set: { a: 1 } }), {
        name: 'MongoInvalidArgumentError',
        code: undefined as unknown as number,
        codeName: undefined as unknown as string,
        message: 'Replacement document must not contain atomic operators',
      });
    });

    it('replaceOne: a later $-prefixed key', async () => {
      const coll = await withDoc({ a: 1 });
      await assertWriteError(() => coll.replaceOne({ _id: 1 }, { a: 1, $inc: { a: 1 } }), {
        code: 52,
        message:
          UPDATE +
          "The dollar ($) prefixed field '$inc' in '$inc' is not allowed in the context of an update's replacement document. Consider using an aggregation pipeline with $replaceWith.",
      });
    });

    it('findOneAndReplace: a later $-prefixed key', async () => {
      const coll = await withDoc({ a: 1 });
      await assertServerError(() => coll.findOneAndReplace({ _id: 1 }, { a: 1, $inc: { a: 1 } }), {
        code: 52,
        codeName: 'DollarPrefixedFieldName',
        message:
          FAM +
          "The dollar ($) prefixed field '$inc' in '$inc' is not allowed in the context of an update's replacement document. Consider using an aggregation pipeline with $replaceWith.",
      });
    });

    it('replaceOne: a later $-prefixed key is fine when nothing matches', async () => {
      const coll = await withDoc({ a: 1 });
      const res = await coll.replaceOne({ _id: 2 }, { a: 1, $inc: { a: 1 } });
      assert.strictEqual(res.matchedCount, 0);
    });
  });

  describe('duplicate keys', () => {
    function dupMessage(coll: string, index: string, key: string): string {
      return `E11000 duplicate key error collection: ${dbName}.${coll} index: ${index} dup key: { ${key} }`;
    }

    it('insertOne: duplicate _id', async () => {
      const { coll, name } = fresh();
      await coll.insertOne({ _id: 1 });
      await assertWriteError(() => coll.insertOne({ _id: 1 }), {
        code: 11000,
        message: dupMessage(name, '_id_', '_id: 1'),
      });
    });

    it('insertOne: duplicate ObjectId _id', async () => {
      const { coll, name } = fresh();
      const id = new ObjectId('64b7f0f0f0f0f0f0f0f0f0f0');
      await coll.insertOne({ _id: id });
      await assertWriteError(() => coll.insertOne({ _id: id }), {
        code: 11000,
        message: dupMessage(name, '_id_', "_id: ObjectId('64b7f0f0f0f0f0f0f0f0f0f0')"),
      });
    });

    const values: Array<[string, unknown, string]> = [
      ['string', 'he said "hi"', 'a: "he said "hi""'],
      ['int', 5, 'a: 5'],
      ['double', 5.5, 'a: 5.5'],
      ['large integral double', 2 ** 31, 'a: 2147483648.0'],
      ['exponent double', 1e21, 'a: 1e+21'],
      ['small double', 0.00001, 'a: 1e-05'],
      ['negative zero', -0, 'a: -0.0'],
      ['bool', true, 'a: true'],
      ['null', null, 'a: null'],
      ['date', new Date('2024-01-02T03:04:05.678Z'), 'a: new Date(1704164645678)'],
      ['object', { x: 1, y: 'z' }, 'a: { x: 1, y: "z" }'],
      ['empty object', {}, 'a: {}'],
      ['nested array', { x: [1, { y: null }] }, 'a: { x: [ 1, { y: null } ] }'],
    ];
    for (const [label, value, key] of values) {
      it(`insertOne: unique index, ${label} value`, async () => {
        const { coll, name } = fresh();
        await coll.createIndex({ a: 1 }, { unique: true });
        await coll.insertOne({ a: value });
        await assertWriteError(() => coll.insertOne({ a: value }), {
          code: 11000,
          message: dupMessage(name, 'a_1', key),
        });
      });
    }

    it('insertOne: missing field is null', async () => {
      const { coll, name } = fresh();
      await coll.createIndex({ a: 1 }, { unique: true });
      await coll.insertOne({ b: 1 });
      await assertWriteError(() => coll.insertOne({ b: 2 }), {
        code: 11000,
        message: dupMessage(name, 'a_1', 'a: null'),
      });
    });

    it('insertOne: compound, dotted and named index; keyPattern/keyValue', async () => {
      const { coll, name } = fresh();
      await coll.createIndex({ 'a.b': 1, c: -1 }, { unique: true, name: 'my_idx' });
      await coll.insertOne({ a: { b: 2 }, c: 'x' });
      await assertWriteError(() => coll.insertOne({ a: { b: 2 }, c: 'x' }), {
        code: 11000,
        message: dupMessage(name, 'my_idx', 'a.b: 2, c: "x"'),
      });
      const err = await coll.insertOne({ a: { b: 2 }, c: 'x' }).catch((e: unknown) => e);
      assert.deepStrictEqual(err.keyPattern, { 'a.b': 1, c: -1 });
      assert.deepStrictEqual(err.keyValue, { 'a.b': 2, c: 'x' });
      assert.strictEqual(err.index, 0);
    });

    it('updateOne: prefixed', async () => {
      const { coll, name } = fresh();
      await coll.createIndex({ s: 1 }, { unique: true });
      await coll.insertMany([
        { _id: 1, s: 'x' },
        { _id: 2, s: 'y' },
      ]);
      await assertWriteError(() => coll.updateOne({ _id: 2 }, { $set: { s: 'x' } }), {
        code: 11000,
        message: UPDATE + dupMessage(name, 's_1', 's: "x"'),
      });
    });

    it('updateOne upsert: prefixed', async () => {
      const { coll, name } = fresh();
      await coll.createIndex({ s: 1 }, { unique: true });
      await coll.insertOne({ _id: 1, s: 'x' });
      await assertWriteError(
        () => coll.updateOne({ _id: 7 }, { $set: { s: 'x' } }, { upsert: true }),
        { code: 11000, message: UPDATE + dupMessage(name, 's_1', 's: "x"') }
      );
    });

    it('replaceOne: prefixed', async () => {
      const { coll, name } = fresh();
      await coll.createIndex({ s: 1 }, { unique: true });
      await coll.insertMany([
        { _id: 1, s: 'x' },
        { _id: 2, s: 'y' },
      ]);
      await assertWriteError(() => coll.replaceOne({ _id: 2 }, { s: 'x' }), {
        code: 11000,
        message: UPDATE + dupMessage(name, 's_1', 's: "x"'),
      });
    });

    it('findOneAndUpdate: prefixed, with codeName', async () => {
      const { coll, name } = fresh();
      await coll.createIndex({ s: 1 }, { unique: true });
      await coll.insertMany([
        { _id: 1, s: 'x' },
        { _id: 2, s: 'y' },
      ]);
      await assertServerError(() => coll.findOneAndUpdate({ _id: 2 }, { $set: { s: 'x' } }), {
        code: 11000,
        codeName: 'DuplicateKey',
        message: FAM + dupMessage(name, 's_1', 's: "x"'),
      });
    });

    it('findOneAndReplace: prefixed, with codeName', async () => {
      const { coll, name } = fresh();
      await coll.createIndex({ s: 1 }, { unique: true });
      await coll.insertMany([
        { _id: 1, s: 'x' },
        { _id: 2, s: 'y' },
      ]);
      await assertServerError(() => coll.findOneAndReplace({ _id: 2 }, { s: 'x' }), {
        code: 11000,
        codeName: 'DuplicateKey',
        message: FAM + dupMessage(name, 's_1', 's: "x"'),
      });
    });

    it('insertMany (ordered): MongoBulkWriteError, earlier documents inserted', async () => {
      const { coll, name } = fresh();
      await coll.insertOne({ _id: 1 });
      await assertWriteError(() => coll.insertMany([{ _id: 3 }, { _id: 1 }, { _id: 4 }]), {
        name: 'MongoBulkWriteError',
        code: 11000,
        message: dupMessage(name, '_id_', '_id: 1'),
      });
      const err = await coll.insertMany([{ _id: 5 }, { _id: 1 }]).catch((e: unknown) => e);
      assert.strictEqual(err.writeErrors.length, 1);
      assert.strictEqual(err.writeErrors[0].index, 1);
      assert.strictEqual(err.writeErrors[0].code, 11000);
      assert.strictEqual(err.result.insertedCount, 1);
      const ids = (await coll.find({}).toArray()).map((d: { _id: number }) => d._id).sort();
      assert.deepStrictEqual(ids, [1, 3, 5]);
    });

    it('insertMany (unordered): every failure reported, the rest inserted', async () => {
      const { coll, name } = fresh();
      await coll.insertOne({ _id: 1 });
      const err = await coll
        .insertMany([{ _id: 1 }, { _id: 2 }, { _id: 2 }], { ordered: false })
        .catch((e: unknown) => e);
      assert.strictEqual(err.name, 'MongoBulkWriteError');
      assert.strictEqual(err.code, 11000);
      assert.strictEqual(err.message, dupMessage(name, '_id_', '_id: 1'));
      assert.deepStrictEqual(
        err.writeErrors.map((w: { index: number }) => w.index),
        [0, 2]
      );
      assert.strictEqual(err.result.insertedCount, 1);
      assert.strictEqual(await coll.countDocuments({}), 2);
    });

    it('bulkWrite: MongoBulkWriteError', async () => {
      const { coll, name } = fresh();
      await coll.insertOne({ _id: 1 });
      await assertWriteError(() => coll.bulkWrite([{ insertOne: { document: { _id: 1 } } }]), {
        name: 'MongoBulkWriteError',
        code: 11000,
        message: dupMessage(name, '_id_', '_id: 1'),
      });
    });

    it('createIndex unique over duplicate data', async () => {
      const { coll, name } = fresh();
      await coll.insertMany([{ a: 'x' }, { a: 'x' }]);
      await assertServerError(() => coll.createIndex({ a: 1 }, { unique: true }), {
        code: 11000,
        codeName: 'DuplicateKey',
        message: new RegExp(
          `^Index build failed: ${UUID}: Collection ${escapeRegExp(`${dbName}.${name}`)} \\( ${UUID} \\) :: caused by :: ` +
            escapeRegExp(dupMessage(name, 'a_1', 'a: "x"')) +
            '$'
        ),
      });
    });
  });

  describe('unique index keys: each array element is a key (MAN-50)', () => {
    function dupMessage(coll: string, index: string, key: string): string {
      return `E11000 duplicate key error collection: ${dbName}.${coll} index: ${index} dup key: { ${key} }`;
    }

    /**
     * Insert the documents one by one into a collection with a unique index; each
     * answer is 'ok' or the dup key printed in the error.
     */
    async function inserts(
      index: Record<string, number>,
      options: Record<string, unknown>,
      docs: unknown[]
    ): Promise<string[]> {
      const { coll, name } = fresh();
      await coll.createIndex(index, { unique: true, ...options });
      const out: string[] = [];
      for (const doc of docs) {
        try {
          await coll.insertOne(structuredClone(doc));
          out.push('ok');
        } catch (err) {
          const e = err as { code: number; message: string };
          const dup = / dup key: (.*)$/.exec(e.message);
          out.push(
            e.code === 11000 && dup
              ? `dup ${dup[1]}`
              : `${e.code} ${e.message.replace(name, '<coll>')}`
          );
        }
      }
      return out;
    }

    // Every row was taken from mongod 8.2.4.
    const cases: Array<
      [string, Record<string, number>, Record<string, unknown>, unknown[], string[]]
    > = [
      [
        'an element shared with another document',
        { a: 1 },
        {},
        [{ a: [1, 2] }, { a: [2, 3] }],
        ['ok', 'dup { a: 2 }'],
      ],
      [
        'the first duplicate in key order is reported',
        { a: 1 },
        {},
        [{ a: [1, 2, 3] }, { a: [3, 2] }],
        ['ok', 'dup { a: 2 }'],
      ],
      [
        'descending index: the first in its order',
        { a: -1 },
        {},
        [{ a: [1, 2, 3] }, { a: [3, 2] }],
        ['ok', 'dup { a: 3 }'],
      ],
      [
        'a repeat inside one document is no conflict',
        { a: 1 },
        {},
        [{ a: [5, 5] }, { a: [6] }],
        ['ok', 'ok'],
      ],
      ['disjoint arrays are accepted', { a: 1 }, {}, [{ a: [1, 2] }, { a: [3, 4] }], ['ok', 'ok']],
      [
        'a scalar against an array',
        { a: 1 },
        {},
        [{ a: 1 }, { a: [1, 2] }],
        ['ok', 'dup { a: 1 }'],
      ],
      [
        'an empty array is the key undefined',
        { a: 1 },
        {},
        [{ a: [] }, { a: [] }],
        ['ok', 'dup { a: undefined }'],
      ],
      [
        'an empty array is not null',
        { a: 1 },
        {},
        [{ a: [] }, { a: null }, { b: 1 }],
        ['ok', 'ok', 'dup { a: null }'],
      ],
      [
        'an array element that is an array is one key',
        { a: 1 },
        {},
        [{ a: [[7, 8]] }, { a: [7] }, { a: [[7, 8]] }],
        ['ok', 'ok', 'dup { a: [ 7, 8 ] }'],
      ],
      [
        'an array element that is a document is one key',
        { a: 1 },
        {},
        [{ a: [{ x: 1 }] }, { a: [{ x: 1 }] }],
        ['ok', 'dup { a: { x: 1 } }'],
      ],
      [
        'a dotted path over an array of documents',
        { 'a.b': 1 },
        {},
        [{ a: [{ b: 1 }, { b: 2 }] }, { a: [{ b: 2 }] }],
        ['ok', 'dup { a.b: 2 }'],
      ],
      [
        'a dotted path: an element without the field is null',
        { 'a.b': 1 },
        {},
        [{ a: [{ b: 1 }, { c: 2 }] }, { a: [{ c: 3 }] }],
        ['ok', 'dup { a.b: null }'],
      ],
      [
        'a dotted path does not enter a nested array',
        { 'a.b': 1 },
        {},
        [{ a: [[{ b: 9 }]] }, {}],
        ['ok', 'dup { a.b: null }'],
      ],
      [
        'a dotted path ending in an array expands it',
        { 'a.b': 1 },
        {},
        [{ a: [{ b: [3, 4] }] }, { a: { b: 4 } }],
        ['ok', 'dup { a.b: 4 }'],
      ],
      [
        'a dotted path: an empty array at the end is undefined',
        { 'a.b': 1 },
        {},
        [{ a: [{ b: [] }] }, { a: [{ b: [] }] }],
        ['ok', 'dup { a.b: undefined }'],
      ],
      [
        'a dotted path through two arrays of documents',
        { 'a.b.c': 1 },
        {},
        [{ a: [{ b: [{ c: 1 }, { c: 2 }] }] }, { a: [{ b: { c: 2 } }] }],
        ['ok', 'dup { a.b.c: 2 }'],
      ],
      [
        'a numeric path takes one position',
        { 'a.0': 1 },
        {},
        [{ a: [5, 6] }, { a: [7, 5] }, { a: [5] }],
        ['ok', 'ok', 'dup { a.0: 5 }'],
      ],
      [
        'compound: the cross product of an array and a scalar',
        { a: 1, b: 1 },
        {},
        [
          { a: [1, 2], b: 1 },
          { a: 2, b: 1 },
        ],
        ['ok', 'dup { a: 2, b: 1 }'],
      ],
      [
        'compound: fields under one array pair per element',
        { 'a.b': 1, 'a.c': 1 },
        {},
        [
          {
            a: [
              { b: 1, c: 2 },
              { b: 3, c: 4 },
            ],
          },
          { a: [{ b: 1, c: 4 }] },
          { a: [{ b: 3, c: 4 }] },
        ],
        ['ok', 'ok', 'dup { a.b: 3, a.c: 4 }'],
      ],
      [
        'compound: an element missing one field',
        { 'a.b': 1, 'a.c': 1 },
        {},
        [{ a: [{ b: 1 }, { c: 2 }] }, { a: [{ b: 1, c: 2 }] }, { a: [{ b: 1 }] }],
        ['ok', 'ok', 'dup { a.b: 1, a.c: null }'],
      ],
      [
        'compound: an array under the shared array and a scalar',
        { 'a.b': 1, 'a.c': 1 },
        {},
        [{ a: [{ b: [1, 2], c: 3 }] }],
        ['ok'],
      ],
      [
        'compound: parallel arrays',
        { a: 1, b: 1 },
        {},
        [
          { a: [1, 2], b: [1, 2] },
          { a: 2, b: 2 },
        ],
        ['171 cannot index parallel arrays [b] [a]', 'ok'],
      ],
      [
        'compound: an empty array and an array are parallel',
        { a: 1, b: 1 },
        {},
        [{ a: [1, 2], b: [] }],
        ['171 cannot index parallel arrays [b] [a]'],
      ],
      [
        'compound: arrays in different places',
        { 'a.b': 1, c: 1 },
        {},
        [{ a: [{ b: [3, 4] }], c: [1, 2] }],
        ['171 cannot index parallel arrays [c] [a]'],
      ],
      [
        'compound: two arrays inside one element',
        { 'a.b': 1, 'a.c': 1 },
        {},
        [{ a: [{ b: [1, 2], c: [1, 2] }] }],
        ['171 cannot index parallel arrays [c] [b]'],
      ],
      [
        'sparse: an element without the field is not keyed',
        { 'a.b': 1 },
        { sparse: true },
        [{ a: [{ b: 1 }, { c: 2 }] }, { a: [{ c: 2 }, { d: 1 }] }],
        ['ok', 'ok'],
      ],
      [
        'sparse: an explicit null is keyed',
        { 'a.b': 1 },
        { sparse: true },
        [{ a: [{ b: null }] }, { a: [{ b: null }] }],
        ['ok', 'dup { a.b: null }'],
      ],
      [
        'sparse: an empty array is keyed',
        { a: 1 },
        { sparse: true },
        [{ a: [] }, { a: [] }],
        ['ok', 'dup { a: undefined }'],
      ],
      [
        'partial: only documents matching the filter are keyed',
        { a: 1 },
        { partialFilterExpression: { k: 1 } },
        [
          { a: [1, 2], k: 1 },
          { a: [2], k: 0 },
          { a: [2], k: 1 },
        ],
        ['ok', 'ok', 'dup { a: 2 }'],
      ],
    ];
    for (const [label, index, options, docs, expected] of cases) {
      it(`insertOne: ${label}`, async () => {
        assert.deepStrictEqual(await inserts(index, options, docs), expected);
      });
    }

    it('the dup key error carries keyPattern and keyValue', async () => {
      const { coll } = fresh();
      await coll.createIndex({ a: 1 }, { unique: true });
      await coll.insertOne({ a: [1, 2] });
      const err = await coll.insertOne({ a: [2, 3] }).catch((e: unknown) => e);
      assert.strictEqual(err.code, 11000);
      assert.deepStrictEqual(err.keyPattern, { a: 1 });
      assert.deepStrictEqual(err.keyValue, { a: 2 });
    });

    it('a document that fails leaves none of its keys behind', async () => {
      const { coll } = fresh();
      await coll.createIndex({ a: 1 }, { unique: true });
      await coll.insertOne({ a: [1] });
      await assert.rejects(coll.insertOne({ a: [5, 1] }));
      // 5 was not kept by the failed insert.
      await coll.insertOne({ a: [5] });
      assert.strictEqual(await coll.countDocuments({}), 2);
    });

    it('a unique index over an array field finds the same rows as a scan', async () => {
      const { coll } = fresh();
      await coll.createIndex({ a: 1 }, { unique: true });
      await coll.insertMany([{ a: [1, 2] }, { a: [3] }, { a: 4 }]);
      const ids = async (filter: Record<string, unknown>) =>
        (await coll.find(filter).toArray()).map((d: { a: unknown }) => JSON.stringify(d.a)).sort();
      assert.deepStrictEqual(await ids({ a: 2 }), ['[1,2]']);
      assert.deepStrictEqual(await ids({ a: 4 }), ['4']);
      assert.deepStrictEqual(await ids({ a: { $gte: 3 } }), ['4', '[3]']);
    });

    describe('every write method', () => {
      async function seeded() {
        const r = fresh();
        await r.coll.createIndex({ a: 1 }, { unique: true });
        await r.coll.insertMany([
          { _id: 1, a: [1, 2] },
          { _id: 2, a: [3] },
        ]);
        return r;
      }
      const dup = (name: string) => dupMessage(name, 'a_1', 'a: 2');

      it('insertOne', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(() => coll.insertOne({ a: [2, 9] }), {
          code: 11000,
          message: dup(name),
        });
      });
      it('insertMany', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(() => coll.insertMany([{ a: [7] }, { a: [2, 9] }]), {
          name: 'MongoBulkWriteError',
          code: 11000,
          message: dup(name),
        });
        assert.strictEqual(await coll.countDocuments({}), 3);
      });
      it('insertMany: two new documents with a shared element', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(() => coll.insertMany([{ a: [7, 8] }, { a: [8, 9] }]), {
          name: 'MongoBulkWriteError',
          code: 11000,
          message: dupMessage(name, 'a_1', 'a: 8'),
        });
      });
      it('updateOne', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(() => coll.updateOne({ _id: 2 }, { $set: { a: [3, 2] } }), {
          code: 11000,
          message: UPDATE + dup(name),
        });
      });
      it('updateOne: a document keeps its own elements', async () => {
        const { coll } = await seeded();
        await coll.updateOne({ _id: 1 }, { $set: { a: [1, 2, 9] } });
        assert.deepStrictEqual((await coll.findOne({ _id: 1 })).a, [1, 2, 9]);
      });
      it('updateOne upsert', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(
          () => coll.updateOne({ _id: 7 }, { $set: { a: [2, 5] } }, { upsert: true }),
          { code: 11000, message: UPDATE + dup(name) }
        );
      });
      it('updateMany', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(() => coll.updateMany({ _id: 2 }, { $push: { a: 2 } }), {
          code: 11000,
          message: UPDATE + dup(name),
        });
      });
      it('replaceOne', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(() => coll.replaceOne({ _id: 2 }, { a: [3, 2] }), {
          code: 11000,
          message: UPDATE + dup(name),
        });
      });
      it('replaceOne upsert', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(() => coll.replaceOne({ _id: 7 }, { a: [2] }, { upsert: true }), {
          code: 11000,
          message: UPDATE + dup(name),
        });
      });
      it('findOneAndUpdate', async () => {
        const { coll, name } = await seeded();
        await assertServerError(() => coll.findOneAndUpdate({ _id: 2 }, { $set: { a: [3, 2] } }), {
          code: 11000,
          codeName: 'DuplicateKey',
          message: FAM + dup(name),
        });
      });
      it('findOneAndReplace', async () => {
        const { coll, name } = await seeded();
        await assertServerError(() => coll.findOneAndReplace({ _id: 2 }, { a: [3, 2] }), {
          code: 11000,
          codeName: 'DuplicateKey',
          message: FAM + dup(name),
        });
      });
      it('findOneAndReplace upsert', async () => {
        const { coll, name } = await seeded();
        await assertServerError(
          () => coll.findOneAndReplace({ _id: 7 }, { a: [2] }, { upsert: true }),
          { code: 11000, codeName: 'DuplicateKey', message: FAM + dup(name) }
        );
      });
      it('bulkWrite', async () => {
        const { coll, name } = await seeded();
        await assertWriteError(() => coll.bulkWrite([{ insertOne: { document: { a: [0, 2] } } }]), {
          name: 'MongoBulkWriteError',
          code: 11000,
          message: dup(name),
        });
      });
      it('$merge into the collection', async () => {
        const { coll, name } = await seeded();
        const src = fresh().coll;
        await src.insertOne({ _id: 5, a: [2, 8] });
        const err = await src
          .aggregate([{ $merge: { into: name, on: '_id', whenMatched: 'fail' } }])
          .toArray()
          .catch((e: unknown) => e);
        assert.strictEqual(err.code, 11000);
        assert.match(err.message, new RegExp(escapeRegExp('dup key: { a: 2 }')));
      });
    });

    describe('createIndex over existing documents', () => {
      it('unique over elements shared by two documents', async () => {
        const { coll, name } = fresh();
        await coll.insertMany([{ a: [1, 2] }, { a: [2, 3] }]);
        await assertServerError(() => coll.createIndex({ a: 1 }, { unique: true }), {
          code: 11000,
          codeName: 'DuplicateKey',
          message: new RegExp(
            `^Index build failed: ${UUID}: Collection ${escapeRegExp(`${dbName}.${name}`)} \\( ${UUID} \\) :: caused by :: ` +
              escapeRegExp(dupMessage(name, 'a_1', 'a: 2')) +
              '$'
          ),
        });
      });
      it('unique over two empty arrays', async () => {
        const { coll, name } = fresh();
        await coll.insertMany([{ a: [] }, { a: [] }]);
        await assertServerError(() => coll.createIndex({ a: 1 }, { unique: true }), {
          code: 11000,
          codeName: 'DuplicateKey',
          message: new RegExp(
            `^Index build failed: ${UUID}: Collection ${escapeRegExp(`${dbName}.${name}`)} \\( ${UUID} \\) :: caused by :: ` +
              escapeRegExp(dupMessage(name, 'a_1', 'a: undefined')) +
              '$'
          ),
        });
      });
      it('unique over parallel arrays', async () => {
        const { coll, name } = fresh();
        await coll.insertOne({ a: [1, 2], b: [1] });
        await assertServerError(() => coll.createIndex({ a: 1, b: 1 }, { unique: true }), {
          code: 171,
          codeName: 'CannotIndexParallelArrays',
          message: new RegExp(
            `^Index build failed: ${UUID}: Collection ${escapeRegExp(`${dbName}.${name}`)} \\( ${UUID} \\) :: caused by :: collection scan stopped\\. .* :: caused by :: cannot index parallel arrays \\[b\\] \\[a\\]$`
          ),
        });
      });
      it('unique over disjoint arrays builds', async () => {
        const { coll } = fresh();
        await coll.insertMany([{ a: [1, 2] }, { a: [3, 4] }]);
        await coll.createIndex({ a: 1 }, { unique: true });
      });
    });
  });

  describe('hashed index array values', () => {
    it('insertOne', async () => {
      const { coll } = fresh();
      await coll.createIndex({ 'a.b': 'hashed' });
      await assertWriteError(() => coll.insertOne({ a: { b: [1] } }), {
        code: 16766,
        message:
          'Error: hashed indexes do not currently support array values. Found array at path: a.b',
      });
    });

    it('updateOne: prefixed', async () => {
      const { coll } = fresh();
      await coll.createIndex({ a: 'hashed' });
      await coll.insertOne({ _id: 1, a: 1 });
      await assertWriteError(() => coll.updateOne({ _id: 1 }, { $set: { a: [1] } }), {
        code: 16766,
        message:
          UPDATE +
          'Error: hashed indexes do not currently support array values. Found array at path: a',
      });
    });
  });

  describe('createIndex option errors', () => {
    async function create(key: Record<string, unknown>, options: Record<string, unknown>) {
      const { coll, name } = fresh();
      await coll.insertOne({ x: 1 });
      return { run: () => coll.createIndex(key, options), name };
    }

    const cases: Array<
      [string, Record<string, unknown>, Record<string, unknown>, number, string, string]
    > = [
      [
        'sparse + partialFilterExpression',
        { a: 1 },
        { sparse: true, partialFilterExpression: { a: { $gt: 1 } } },
        67,
        'CannotCreateIndex',
        'Error in specification { sparse: true, partialFilterExpression: { a: { $gt: 1 } }, name: "a_1", key: { a: 1 }, v: 2 } :: caused by :: cannot mix "partialFilterExpression" and "sparse" options',
      ],
      [
        'expireAfterSeconds string',
        { a: 1 },
        { expireAfterSeconds: 'abc' },
        67,
        'CannotCreateIndex',
        `. Index spec: { expireAfterSeconds: "abc", name: "a_1", key: { a: 1 } } :: caused by :: TTL index 'expireAfterSeconds' option must be numeric, but received a type of 'string`,
      ],
      [
        'expireAfterSeconds NaN',
        { a: 1 },
        { expireAfterSeconds: NaN },
        67,
        'CannotCreateIndex',
        `. Index spec: { expireAfterSeconds: nan, name: "a_1", key: { a: 1 } } :: caused by :: TTL index 'expireAfterSeconds' option must not be NaN`,
      ],
      [
        'expireAfterSeconds negative',
        { a: 1 },
        { expireAfterSeconds: -1 },
        67,
        'CannotCreateIndex',
        `. Index spec: { expireAfterSeconds: -1, name: "a_1", key: { a: 1 } } :: caused by :: TTL index 'expireAfterSeconds' option cannot be less than 0`,
      ],
      [
        'expireAfterSeconds too large',
        { a: 1 },
        { name: 'zz', expireAfterSeconds: 2.5e9 },
        67,
        'CannotCreateIndex',
        `. Index spec: { name: "zz", expireAfterSeconds: 2500000000.0, key: { a: 1 } } :: caused by :: TTL index 'expireAfterSeconds' must be within the range of a 32-bit integer`,
      ],
      [
        'expireAfterSeconds on a compound index',
        { a: 1, b: 1 },
        { unique: true, expireAfterSeconds: 10 },
        67,
        'CannotCreateIndex',
        'TTL indexes are single-field indexes, compound indexes do not support TTL. Index spec: { unique: true, expireAfterSeconds: 10, name: "a_1_b_1", key: { a: 1, b: 1 } }',
      ],
      [
        'expireAfterSeconds on _id',
        { _id: 1 },
        { expireAfterSeconds: 10 },
        197,
        'InvalidIndexSpecificationOption',
        `The field 'expireAfterSeconds' is not valid for an _id index specification. Specification: { expireAfterSeconds: 10, name: "_id_1", key: { _id: 1 }, v: 2 }`,
      ],
      [
        'unique on _id',
        { _id: 1 },
        { unique: true },
        197,
        'InvalidIndexSpecificationOption',
        `The field 'unique' is not valid for an _id index specification. Specification: { unique: true, name: "_id_1", key: { _id: 1 }, v: 2 }`,
      ],
      [
        'hidden _id',
        { _id: 1 },
        { hidden: true },
        197,
        'InvalidIndexSpecificationOption',
        `The field 'hidden' is not valid for an _id index specification. Specification: { hidden: true, name: "_id_1", key: { _id: 1 }, v: 2 }`,
      ],
      [
        'descending _id',
        { _id: -1 },
        {},
        2,
        'BadValue',
        "The field 'key' for an _id index must be {_id: 1}, but got { _id: -1 }",
      ],
      [
        'wildcard unique',
        { 'a.$**': 1 },
        { unique: true },
        67,
        'CannotCreateIndex',
        `Error in specification { unique: true, name: "a.$**_1", key: { a.$**: 1 }, v: 2 } :: caused by :: Index type 'wildcard' does not support the 'unique' option`,
      ],
      [
        'compound all-fields wildcard without projection',
        { '$**': 1, b: 1 },
        {},
        67,
        'CannotCreateIndex',
        `Error in specification { name: "$**_1_b_1", key: { $**: 1, b: 1 } } :: caused by :: Compound wildcard indexes on all fields must also specify 'wildcardProjection' option`,
      ],
      [
        'wildcardProjection mixing inclusion and exclusion',
        { '$**': 1 },
        { wildcardProjection: { a: 1, b: 0 } },
        31254,
        'Location31254',
        'Error in specification { wildcardProjection: { a: 1, b: 0 }, name: "$**_1", key: { $**: 1 } } :: caused by :: Failed to parse projection: wildcardProjection :: caused by :: Cannot do exclusion on field b in inclusion projection',
      ],
      [
        'weights without a text index',
        { a: 1 },
        { unique: true, weights: { a: 2 } },
        67,
        'CannotCreateIndex',
        `Error in specification { unique: true, weights: { a: 2 }, name: "a_1", key: { a: 1 } } :: caused by :: Invalid index specification { unique: true, weights: { a: 2 }, name: "a_1", key: { a: 1 } }; the field 'weights' can only be specified with text indexes`,
      ],
      [
        'text weight 0',
        { a: 'text' },
        { weights: { a: 0 } },
        67,
        'CannotCreateIndex',
        'Error in specification { weights: { a: 0 }, name: "a_text", key: { a: "text" }, v: 2 } :: caused by :: text index weight must be in the exclusive interval (0,100000) but found: 0',
      ],
      [
        'text weight 100000',
        { a: 'text' },
        { weights: { a: 100000 } },
        67,
        'CannotCreateIndex',
        'Error in specification { weights: { a: 100000 }, name: "a_text", key: { a: "text" }, v: 2 } :: caused by :: text index weight must be in the exclusive interval (0,100000) but found: 100000',
      ],
      [
        'text weight string',
        { a: 'text' },
        { weights: { a: 'x' } },
        67,
        'CannotCreateIndex',
        'Error in specification { weights: { a: "x" }, name: "a_text", key: { a: "text" }, v: 2 } :: caused by :: weight for text index needs numeric type',
      ],
      [
        'text index with collation',
        { a: 'text' },
        { collation: { locale: 'fr', strength: 1 } },
        67,
        'CannotCreateIndex',
        `Error in specification { name: "a_text", key: { a: "text" }, v: 2, collation: { locale: "fr", caseLevel: false, caseFirst: "off", strength: 1, numericOrdering: false, alternate: "non-ignorable", maxVariable: "punct", normalization: false, backwards: false, version: "57.1" } } :: caused by :: Index type 'text' does not support collation: { locale: "fr", caseLevel: false, caseFirst: "off", strength: 1, numericOrdering: false, alternate: "non-ignorable", maxVariable: "punct", normalization: false, backwards: false, version: "57.1" }`,
      ],
      [
        'collation without locale',
        { a: 1 },
        { collation: { strength: 1 } },
        40414,
        'IDLFailedToParse',
        `failed to add collation information to index spec for index creation: { collation: { strength: 1 }, name: "a_1", key: { a: 1 }, v: 2 } :: caused by :: BSON field 'collation.locale' is missing but a required field`,
      ],
      [
        'collation with empty locale',
        { a: 1 },
        { collation: { locale: '' } },
        2,
        'BadValue',
        `failed to add collation information to index spec for index creation: { collation: { locale: "" }, name: "a_1", key: { a: 1 }, v: 2 } :: caused by :: Field 'locale' cannot be the empty string in: { locale: "" }`,
      ],
      [
        '2d and 2dsphere in one index',
        { a: '2d', b: '2dsphere' },
        {},
        67,
        'CannotCreateIndex',
        `Error in specification { name: "a_2d_b_2dsphere", key: { a: "2d", b: "2dsphere" } } :: caused by :: Can't use more than one index plugin for a single index.`,
      ],
      [
        'text and hashed in one index',
        { a: 'hashed', b: 'text' },
        {},
        67,
        'CannotCreateIndex',
        `Error in specification { name: "a_hashed_b_text", key: { a: "hashed", b: "text" } } :: caused by :: Can't use more than one index plugin for a single index.`,
      ],
    ];

    for (const [label, key, options, code, codeName, message] of cases) {
      it(label, async () => {
        const { run } = await create(key, options);
        await assertServerError(run, { code, codeName, message });
      });
    }

    const buildFailures: Array<
      [string, Record<string, unknown>, Record<string, unknown>, number, string]
    > = [
      [
        'hashed unique',
        { a: 'hashed' },
        { unique: true },
        16764,
        '{ v: 2, unique: true, key: { a: "hashed" }, name: "a_hashed" } :: caused by :: Currently hashed indexes cannot guarantee uniqueness. Use a regular index.',
      ],
      [
        'two hashed fields',
        { a: 'hashed', b: 'hashed' },
        {},
        31303,
        `{ v: 2, key: { a: "hashed", b: "hashed" }, name: "a_hashed_b_hashed" } :: caused by :: A maximum of one index field is allowed to be hashed but found 2 for 'key' { a: "hashed", b: "hashed" }`,
      ],
      [
        'two 2d fields',
        { a: '2d', b: '2d' },
        {},
        16800,
        `{ v: 2, key: { a: "2d", b: "2d" }, name: "a_2d_b_2d" } :: caused by :: can't have 2 geo fields`,
      ],
      [
        '2d not first',
        { b: 1, a: '2d' },
        {},
        16801,
        '{ v: 2, key: { b: 1, a: "2d" }, name: "b_1_a_2d" } :: caused by :: 2d has to be first in index',
      ],
    ];
    for (const [label, key, options, code, tail] of buildFailures) {
      it(label, async () => {
        const { run, name } = await create(key, options);
        const ns = escapeRegExp(`${dbName}.${name}`);
        await assertServerError(run, {
          code,
          codeName: `Location${code}`,
          message: new RegExp(
            `^Index build failed: ${UUID}: Collection ${ns} \\( ${UUID} \\) :: caused by :: ` +
              `Caught exception during index builder \\(\\(None\\)\\) initialization on namespace ${ns} \\(${UUID}\\)\\. ` +
              `1 index specs provided\\. First index spec: ${escapeRegExp(tail)}$`
          ),
        });
      });
    }

    it('accepted where the server accepts them', async () => {
      const { coll } = fresh();
      await coll.insertOne({ x: 1 });
      assert.strictEqual(await coll.createIndex({ a: 1 }, { default_language: 'english' }), 'a_1');
      assert.strictEqual(await coll.createIndex({ b: 1 }, { expireAfterSeconds: 1.5 }), 'b_1');
      assert.strictEqual(await coll.createIndex({ c: 'text' }, { weights: { c: 1.5 } }), 'c_text');
      assert.strictEqual(await coll.createIndex({ d: 1, 'e.$**': 1 }), 'd_1_e.$**_1');
      assert.strictEqual(await coll.createIndex({ f: '2d' }), 'f_2d');
      assert.strictEqual(await coll.createIndex({ f: '2dsphere' }), 'f_2dsphere');
      assert.strictEqual(
        await coll.createIndex({ g: '2dsphere', h: '2dsphere' }),
        'g_2dsphere_h_2dsphere'
      );
      assert.strictEqual(await coll.createIndex({ _id: 1 }, { name: 'foo' }), 'foo');
      assert.strictEqual(await coll.createIndex({ a: 1 }, { name: 'a_u', unique: true }), 'a_u');
    });
  });

  describe('one text index per collection (MAN-50)', () => {
    const ONE_ONLY = (name: string) =>
      `only one text index per collection allowed, found existing text index "${name}"`;
    const TAIL = (weights: string, lang = 'english', override = 'language') =>
      `weights: ${weights}, default_language: "${lang}", language_override: "${override}", textIndexVersion: 3 }`;

    async function second(
      first: Record<string, unknown>,
      firstOptions: Record<string, unknown>,
      next: Record<string, unknown>,
      nextOptions: Record<string, unknown> = {}
    ) {
      const { coll } = fresh();
      await coll.insertOne({});
      await coll.createIndex(first, firstOptions);
      return () => coll.createIndex(next, nextOptions);
    }

    // Every row was taken from mongod 8.2.4: the existing index, the new one, the answer.
    it('{a:text} then {b:text}: the same normalized index, code 85', async () => {
      const run = await second({ a: 'text' }, {}, { b: 'text' });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with a different name and options. Requested index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "b_text", ' +
          TAIL('{ b: 1 }') +
          ', existing index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "a_text", ' +
          TAIL('{ a: 1 }'),
      });
    });

    it('{a:text} then {a:text,b:text}: code 85', async () => {
      const run = await second({ a: 'text' }, {}, { a: 'text', b: 'text' });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with a different name and options. Requested index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "a_text_b_text", ' +
          TAIL('{ a: 1, b: 1 }') +
          ', existing index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "a_text", ' +
          TAIL('{ a: 1 }'),
      });
    });

    it('{a:text} then {$**:text}: code 85', async () => {
      const run = await second({ a: 'text' }, {}, { '$**': 'text' });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with a different name and options. Requested index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "$**_text", ' +
          TAIL('{ $**: 1 }') +
          ', existing index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "a_text", ' +
          TAIL('{ a: 1 }'),
      });
    });

    it('{x:1,a:text} then {x:1,b:text}: code 85, with the plain field in place', async () => {
      const run = await second({ x: 1, a: 'text' }, {}, { x: 1, b: 'text' });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with a different name and options. Requested index: { v: 2, key: { x: 1, _fts: "text", _ftsx: 1 }, name: "x_1_b_text", ' +
          TAIL('{ b: 1 }') +
          ', existing index: { v: 2, key: { x: 1, _fts: "text", _ftsx: 1 }, name: "x_1_a_text", ' +
          TAIL('{ a: 1 }'),
      });
    });

    const refused: Array<[string, Record<string, unknown>, Record<string, unknown>, string]> = [
      ['{a:text} then {x:1,b:text}', { a: 'text' }, { x: 1, b: 'text' }, 'a_text'],
      ['{x:1,a:text} then {y:1,b:text}', { x: 1, a: 'text' }, { y: 1, b: 'text' }, 'x_1_a_text'],
      ['{x:1,a:text} then {b:text}', { x: 1, a: 'text' }, { b: 'text' }, 'x_1_a_text'],
      ['{x:1,a:text} then {a:text,x:1}', { x: 1, a: 'text' }, { a: 'text', x: 1 }, 'x_1_a_text'],
    ];
    for (const [label, first, next, existing] of refused) {
      it(`${label}: only one text index, code 67`, async () => {
        const run = await second(first, {}, next);
        await assertServerError(run, {
          code: 67,
          codeName: 'CannotCreateIndex',
          message: ONE_ONLY(existing),
        });
      });
    }

    it('a sparse text index still allows no second one', async () => {
      const run = await second({ a: 'text' }, { sparse: true }, { b: 'text' });
      await assertServerError(run, {
        code: 67,
        codeName: 'CannotCreateIndex',
        message: ONE_ONLY('a_text'),
      });
    });

    it('the same text index again is accepted', async () => {
      const run = await second({ a: 'text' }, {}, { a: 'text' });
      assert.strictEqual(await run(), 'a_text');
    });

    it('a text index with another name: already exists with a different name', async () => {
      const run = await second({ a: 'text' }, {}, { a: 'text' }, { name: 'zz' });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message: 'Index already exists with a different name: a_text',
      });
    });

    it('the same fields in another order: already exists with a different name', async () => {
      const run = await second({ a: 'text', b: 'text' }, {}, { b: 'text', a: 'text' });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message: 'Index already exists with a different name: a_text_b_text',
      });
    });

    it('the same name with other weights is refused', async () => {
      const run = await second(
        { a: 'text' },
        { name: 't' },
        { a: 'text' },
        { name: 't', weights: { a: 5 } }
      );
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with the same name but different options. Requested index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "t", ' +
          TAIL('{ a: 5 }') +
          ', existing index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "t", ' +
          TAIL('{ a: 1 }'),
      });
    });

    it('the same name with another default language is refused, the given option first', async () => {
      const run = await second(
        { a: 'text' },
        { name: 't' },
        { a: 'text' },
        { name: 't', default_language: 'spanish' }
      );
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with the same name but different options. Requested index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "t", default_language: "spanish", weights: { a: 1 }, language_override: "language", textIndexVersion: 3 }, existing index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "t", ' +
          TAIL('{ a: 1 }'),
      });
    });

    it('the same name with another language override field is refused', async () => {
      const run = await second(
        { a: 'text' },
        { name: 't' },
        { a: 'text' },
        { name: 't', language_override: 'lg' }
      );
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with the same name but different options. Requested index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "t", language_override: "lg", weights: { a: 1 }, default_language: "english", textIndexVersion: 3 }, existing index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "t", ' +
          TAIL('{ a: 1 }'),
      });
    });

    it('a weight given for a field outside the key comes after the key fields', async () => {
      const run = await second({ a: 'text' }, { weights: { zzz: 5 } }, { c: 'text' });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with a different name and options. Requested index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "c_text", ' +
          TAIL('{ c: 1 }') +
          ', existing index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "a_text", ' +
          TAIL('{ a: 1, zzz: 5 }'),
      });
    });

    it('a plain index with the name of the text index asked for: code 86', async () => {
      const { coll } = fresh();
      await coll.insertOne({});
      await coll.createIndex({ a: 1 }, { name: 't' });
      await assertServerError(() => coll.createIndex({ b: 'text' }, { name: 't' }), {
        code: 86,
        codeName: 'IndexKeySpecsConflict',
        message:
          'An existing index has the same name as the requested index. When index names are not specified, they are auto generated and can cause conflicts. Please refer to our documentation. Requested index: { v: 2, key: { _fts: "text", _ftsx: 1 }, name: "t", ' +
          TAIL('{ b: 1 }') +
          ', existing index: { v: 2, key: { a: 1 }, name: "t" }',
      });
    });

    it('a text index can be created after the first is dropped', async () => {
      const { coll } = fresh();
      await coll.insertOne({ a: 'x', b: 'y' });
      await coll.createIndex({ a: 'text' });
      await coll.dropIndex('a_text');
      assert.strictEqual(await coll.createIndex({ b: 'text' }), 'b_text');
    });
  });

  describe('createIndex conflicts with an existing index', () => {
    async function two(
      k1: Record<string, unknown>,
      o1: Record<string, unknown>,
      k2: Record<string, unknown>,
      o2: Record<string, unknown>
    ) {
      const { coll } = fresh();
      await coll.insertOne({});
      await coll.createIndex(k1, o1);
      return () => coll.createIndex(k2, o2);
    }
    const SAME_NAME =
      'An existing index has the same name as the requested index. When index names are not specified, they are auto generated and can cause conflicts. Please refer to our documentation. ';

    it('same name, different key', async () => {
      const run = await two(
        { a: 1 },
        { name: 'foo', unique: true, sparse: true },
        { b: 1 },
        {
          name: 'foo',
          expireAfterSeconds: 3,
        }
      );
      await assertServerError(run, {
        code: 86,
        codeName: 'IndexKeySpecsConflict',
        message:
          SAME_NAME +
          'Requested index: { v: 2, key: { b: 1 }, name: "foo", expireAfterSeconds: 3 }, existing index: { v: 2, unique: true, key: { a: 1 }, name: "foo", sparse: true }',
      });
    });

    it('same key and name, different unique', async () => {
      const run = await two({ a: 1 }, {}, { a: 1 }, { unique: true });
      await assertServerError(run, {
        code: 86,
        codeName: 'IndexKeySpecsConflict',
        message:
          SAME_NAME +
          'Requested index: { v: 2, unique: true, key: { a: 1 }, name: "a_1" }, existing index: { v: 2, key: { a: 1 }, name: "a_1" }',
      });
    });

    it('same key and name, different partialFilterExpression', async () => {
      const run = await two(
        { a: 1 },
        { partialFilterExpression: { a: 1 } },
        { a: 1 },
        { partialFilterExpression: { a: 2 } }
      );
      await assertServerError(run, {
        code: 86,
        codeName: 'IndexKeySpecsConflict',
        message:
          SAME_NAME +
          'Requested index: { v: 2, key: { a: 1 }, name: "a_1", partialFilterExpression: { a: 2 } }, existing index: { v: 2, key: { a: 1 }, name: "a_1", partialFilterExpression: { a: 1 } }',
      });
    });

    it('same key and name, different expireAfterSeconds', async () => {
      const run = await two(
        { a: 1 },
        { expireAfterSeconds: 5 },
        { a: 1 },
        { expireAfterSeconds: 6 }
      );
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with the same name but different options. Requested index: { v: 2, key: { a: 1 }, name: "a_1", expireAfterSeconds: 6 }, existing index: { v: 2, key: { a: 1 }, name: "a_1", expireAfterSeconds: 5 }',
      });
    });

    it('same key and name, different hidden', async () => {
      const run = await two({ a: 1 }, { hidden: true }, { a: 1 }, { hidden: false });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with the same name but different options. Requested index: { v: 2, key: { a: 1 }, name: "a_1" }, existing index: { v: 2, hidden: true, key: { a: 1 }, name: "a_1" }',
      });
    });

    it('same key and options, different name', async () => {
      const run = await two({ a: 1 }, { unique: true }, { a: 1 }, { name: 'x', unique: true });
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message: 'Index already exists with a different name: a_1',
      });
    });

    it('same key, different name and expireAfterSeconds', async () => {
      const run = await two(
        { a: 1 },
        { expireAfterSeconds: 5 },
        { a: 1 },
        { name: 'x', expireAfterSeconds: 6 }
      );
      await assertServerError(run, {
        code: 85,
        codeName: 'IndexOptionsConflict',
        message:
          'An equivalent index already exists with a different name and options. Requested index: { v: 2, key: { a: 1 }, name: "x", expireAfterSeconds: 6 }, existing index: { v: 2, key: { a: 1 }, name: "a_1", expireAfterSeconds: 5 }',
      });
    });
  });

  describe('dropIndex', () => {
    it('_id_ by name', async () => {
      const coll = await withDoc({});
      await assertServerError(() => coll.dropIndex('_id_'), {
        code: 72,
        codeName: 'InvalidOptions',
        message: 'cannot drop _id index',
      });
    });

    it('_id index by key', async () => {
      const coll = await withDoc({});
      await assertServerError(() => coll.dropIndex({ _id: 1 }), {
        code: 72,
        codeName: 'InvalidOptions',
        message: 'cannot drop _id index',
      });
    });

    // MongoDB 8.3 does nothing here; 8.2 and earlier threw 27 IndexNotFound. MangoDB tracks 8.3.
    it('missing index by name does nothing', async () => {
      const coll = await withDoc({});
      await coll.createIndex({ a: 1 });
      await coll.dropIndex('nope_1');
      assert.deepStrictEqual(
        (await coll.indexes()).map((i: { name: string }) => i.name),
        ['_id_', 'a_1']
      );
    });

    it('missing index by key does nothing', async () => {
      const coll = await withDoc({});
      await coll.createIndex({ a: 1 });
      await coll.dropIndex({ nope: 1, b: -1 });
      assert.deepStrictEqual(
        (await coll.indexes()).map((i: { name: string }) => i.name),
        ['_id_', 'a_1']
      );
    });

    it('missing collection', async () => {
      const { coll, name } = fresh();
      await assertServerError(() => coll.dropIndex('a_1'), {
        code: 26,
        codeName: 'NamespaceNotFound',
        message: `ns not found ${dbName}.${name}`,
      });
    });

    it('by key finds an index with a custom name', async () => {
      const coll = await withDoc({});
      await coll.createIndex({ a: 1 }, { name: 'custom' });
      await coll.dropIndex({ a: 1 });
      const names = (await coll.indexes()).map((i: { name: string }) => i.name);
      assert.deepStrictEqual(names, ['_id_']);
    });
  });

  describe('$text without a text index', () => {
    it('existing collection', async () => {
      const coll = await withDoc({});
      await assertServerError(() => coll.find({ $text: { $search: 'x' } }).toArray(), {
        code: 27,
        codeName: 'IndexNotFound',
        message: 'text index required for $text query',
      });
    });

    it('missing collection', async () => {
      const { coll, name } = fresh();
      await assertServerError(() => coll.find({ $text: { $search: 'x' } }).toArray(), {
        code: 27,
        codeName: 'IndexNotFound',
        message: `text index required for $text query (no such collection '${dbName}.${name}')`,
      });
    });
  });

  describe('rename', () => {
    async function source() {
      const { coll, name } = fresh();
      await coll.insertOne({});
      return { coll, name };
    }

    it('empty name', async () => {
      const { coll } = await source();
      await assertServerError(() => coll.rename(''), {
        code: 73,
        codeName: 'InvalidNamespace',
        message: `Invalid target namespace: ${dbName}`,
      });
    });

    it('leading dot', async () => {
      const { coll } = await source();
      await assertServerError(() => coll.rename('.x'), {
        code: 73,
        codeName: 'InvalidNamespace',
        message: "Collection names cannot start with '.': .x",
      });
    });

    it('trailing dot is allowed', async () => {
      const { coll } = await source();
      const renamed = await coll.rename('wi_trailing.');
      assert.strictEqual(renamed.collectionName, 'wi_trailing.');
    });

    it('contains $', async () => {
      const { coll } = await source();
      await assertServerError(() => coll.rename('a$b'), {
        code: 20,
        codeName: 'IllegalOperation',
        message: 'error with target namespace: Invalid collection name: a$b',
      });
    });

    it('system namespace', async () => {
      const { coll } = await source();
      await assertServerError(() => coll.rename('system.foo'), {
        code: 20,
        codeName: 'IllegalOperation',
        message: `error with target namespace: Invalid system namespace: ${dbName}.system.foo`,
      });
    });

    it('embedded null', async () => {
      const { coll } = await source();
      await assertServerError(() => coll.rename('a\0b'), {
        code: 73,
        codeName: 'InvalidNamespace',
        message: 'namespaces cannot have embedded null characters',
      });
    });

    it('namespace too long', async () => {
      const { coll } = await source();
      const target = 'x'.repeat(260);
      await assertServerError(() => coll.rename(target), {
        code: 20,
        codeName: 'IllegalOperation',
        message: `error with target namespace: Fully qualified namespace is too long. Namespace: ${dbName}.${target} Max: 255`,
      });
    });

    it('to itself', async () => {
      const { coll, name } = await source();
      await assertServerError(() => coll.rename(name), {
        code: 20,
        codeName: 'IllegalOperation',
        message: "Can't rename a collection to itself",
      });
    });

    it('missing source', async () => {
      const { coll, name } = fresh();
      await assertServerError(() => coll.rename('wi_elsewhere'), {
        code: 26,
        codeName: 'NamespaceNotFound',
        message: `Source collection ${dbName}.${name} does not exist`,
      });
    });

    it('existing target', async () => {
      const { coll } = await source();
      const { name: target } = await source();
      await assertServerError(() => coll.rename(target), {
        code: 48,
        codeName: 'NamespaceExists',
        message: 'target namespace exists',
      });
    });
  });

  describe('immutable _id (code 66)', () => {
    const CHANGED = "Performing an update on the path '_id' would modify the immutable field '_id'";
    const altered = (v: string): string =>
      `After applying the update, the (immutable) field '_id' was found to have been altered to _id: ${v}`;

    it('updateOne $set _id onto an existing _id gives 66, not 11000', async () => {
      const { coll } = fresh();
      await coll.insertMany([{ _id: 1 }, { _id: 9 }]);
      await assertWriteError(() => coll.updateOne({ _id: 9 }, { $set: { _id: 1 } }), {
        code: 66,
        message: UPDATE + CHANGED,
      });
    });

    it('updateOne $set _id to a new value gives 66 and leaves the document', async () => {
      const { coll } = fresh();
      await coll.insertOne({ _id: 9, a: 1 });
      await assertWriteError(() => coll.updateOne({ _id: 9 }, { $set: { _id: 5 } }), {
        code: 66,
        message: UPDATE + CHANGED,
      });
      assert.deepStrictEqual(await coll.find({}).toArray(), [{ _id: 9, a: 1 }]);
    });

    it('updateOne $set _id to the same value is allowed', async () => {
      const { coll } = fresh();
      await coll.insertOne({ _id: 9, a: 1 });
      const result = await coll.updateOne({ _id: 9 }, { $set: { _id: 9, a: 2 } });
      assert.strictEqual(result.modifiedCount, 1);
    });

    it('replaceOne with a different _id gives 66', async () => {
      const { coll } = fresh();
      await coll.insertOne({ _id: 9 });
      await assertWriteError(() => coll.replaceOne({ _id: 9 }, { _id: 7, a: 1 }), {
        code: 66,
        message: UPDATE + altered('7'),
      });
      assert.deepStrictEqual(await coll.find({}).toArray(), [{ _id: 9 }]);
    });

    it('replaceOne with the same _id is allowed', async () => {
      const { coll } = fresh();
      await coll.insertOne({ _id: 9 });
      const result = await coll.replaceOne({ _id: 9 }, { _id: 9, a: 1 });
      assert.strictEqual(result.modifiedCount, 1);
    });

    it('findOneAndUpdate $set _id gives 66 with its code name', async () => {
      const { coll } = fresh();
      await coll.insertOne({ _id: 9 });
      await assertServerError(() => coll.findOneAndUpdate({ _id: 9 }, { $set: { _id: 7 } }), {
        code: 66,
        codeName: 'ImmutableField',
        message: FAM + CHANGED,
      });
    });

    it('findOneAndReplace with a different _id gives 66 with its code name', async () => {
      const { coll } = fresh();
      await coll.insertOne({ _id: 9 });
      await assertServerError(() => coll.findOneAndReplace({ _id: 9 }, { _id: 7 }), {
        code: 66,
        codeName: 'ImmutableField',
        message: FAM + altered('7'),
      });
    });
  });
});
