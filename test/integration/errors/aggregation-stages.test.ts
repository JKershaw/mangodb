/**
 * MAN-13 error audit: aggregation pipeline stages.
 *
 * Every case is a pipeline the server rejects; the expected name, code,
 * codeName and message were taken from a real mongod 8.2. Field paths are used
 * instead of constants so the server does not constant-fold the failure into a
 * "Failed to optimize pipeline" error.
 *
 * Set MONGODB_URI to run against MongoDB.
 */

import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { assertServerError, type ExpectedServerError } from './assert-server-error.ts';

type Stage = Record<string, unknown>;

const escape = (s: string): string => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

interface Case {
  name: string;
  pipeline: Stage[];
  /** Collection to run against; `null` runs a database-level aggregate. */
  coll?: string | null;
  expected: () => ExpectedServerError;
  /**
   * MangoDB can only match this once the aggregate's namespace reaches the
   * cursor (AggregationDbContext.namespace, set in collection.ts / db.ts).
   */
  needsNamespace?: boolean;
}

describe(`Aggregation stage errors (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  /**
   * A run-time failure, which the server reports with the executor prefix.
   * MangoDB adds it from AggregationDbContext.namespace.
   */
  const executor = (inner: string, coll = 'c'): RegExp => {
    const prefix = escape(
      `Executor error during aggregate command on namespace: ${dbName}.${coll} :: caused by :: `
    );
    return new RegExp(`^${prefix}${escape(inner)}$`);
  };
  const dbExecutor = (inner: string): RegExp => executor(inner, '$cmd.aggregate');

  const loc = (code: number, message: string): (() => ExpectedServerError) => {
    return () => ({ code, codeName: `Location${code}`, message });
  };

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    const db = client.db(dbName);
    await db.collection('c').insertMany([
      { _id: 1, a: 1, s: 'x', n: null, arr: [1, 2], d: new Date(0), t: 5, o: { x: 1 } },
      { _id: 2, a: 2, s: 'y', t: 'str', d: new Date(86400000) },
    ]);
    await db.collection('other').insertOne({ _id: 1 });
    await db.collection('g').insertOne({ _id: 1, loc: { type: 'Point', coordinates: [0, 0] } });
    await db.collection('g').createIndex({ loc: '2dsphere' });
  });

  after(async () => {
    await cleanup();
  });

  const run = (cases: Case[]): void => {
    for (const c of cases) {
      it(c.name, async () => {
        const db = client.db(dbName);
        await assertServerError(async () => {
          if (c.coll === null) {
            await db.aggregate(c.pipeline).toArray();
          } else {
            await db
              .collection(c.coll ?? 'c')
              .aggregate(c.pipeline)
              .toArray();
          }
        }, c.expected());
      });
    }
  };

  describe('pipeline structure', () => {
    run([
      {
        name: 'stage with two fields',
        pipeline: [{ $match: {}, $limit: 1 }],
        expected: loc(
          40323,
          'A pipeline stage specification object must contain exactly one field.'
        ),
      },
      {
        name: 'empty stage',
        pipeline: [{}],
        expected: loc(
          40323,
          'A pipeline stage specification object must contain exactly one field.'
        ),
      },
      {
        name: 'unknown stage',
        pipeline: [{ $foo: 1 }],
        expected: loc(40324, "Unrecognized pipeline stage name: '$foo'"),
      },
      {
        name: '$out not last',
        pipeline: [{ $out: 'zz' }, { $match: {} }],
        expected: loc(40601, '$out can only be the final stage in the pipeline'),
      },
      {
        name: '$merge not last',
        pipeline: [{ $merge: 'zz' }, { $match: {} }],
        expected: loc(40601, '$merge can only be the final stage in the pipeline'),
      },
      {
        name: '$documents not first',
        pipeline: [{ $match: {} }, { $documents: [{ a: 1 }] }],
        expected: loc(40602, '$documents is only valid as the first stage in a pipeline'),
      },
    ]);
  });

  describe('expressions', () => {
    const unrecognized = (message: string) => () => ({
      code: 168,
      codeName: 'InvalidPipelineOperator',
      message,
    });
    run([
      {
        name: 'unknown operator in $addFields',
        pipeline: [{ $addFields: { r: { $foo: '$a' } } }],
        expected: unrecognized("Invalid $addFields :: caused by :: Unrecognized expression '$foo'"),
      },
      {
        name: 'unknown operator in $set',
        pipeline: [{ $set: { r: { $foo: '$a' } } }],
        expected: unrecognized("Invalid $set :: caused by :: Unrecognized expression '$foo'"),
      },
      {
        name: 'unknown operator nested in $project',
        pipeline: [{ $project: { r: { $add: [{ $foo: '$a' }, 1] } } }],
        expected: unrecognized("Invalid $project :: caused by :: Unrecognized expression '$foo'"),
      },
      {
        name: 'unknown operator in $group _id',
        pipeline: [{ $group: { _id: { $foo: '$a' } } }],
        expected: unrecognized("Unrecognized expression '$foo'"),
      },
      {
        name: 'unknown operator in $match $expr',
        pipeline: [{ $match: { $expr: { $foo: '$a' } } }],
        expected: unrecognized("Unrecognized expression '$foo'"),
      },
      {
        name: 'unknown operator as a $project field',
        pipeline: [{ $project: { r: { $foo: '$a' } } }],
        expected: loc(31325, 'Invalid $project :: caused by :: Unknown expression $foo'),
      },
    ]);
  });

  describe('$project and $unset', () => {
    run([
      {
        name: 'empty $project',
        pipeline: [{ $project: {} }],
        expected: loc(
          51272,
          'Invalid $project :: caused by :: projection specification must have at least one field'
        ),
      },
      {
        name: 'exclusion in inclusion projection',
        pipeline: [{ $project: { a: 1, s: 0 } }],
        expected: loc(
          31254,
          'Invalid $project :: caused by :: Cannot do exclusion on field s in inclusion projection'
        ),
      },
      {
        name: 'inclusion in exclusion projection',
        pipeline: [{ $project: { s: 0, a: 1 } }],
        expected: loc(
          31253,
          'Invalid $project :: caused by :: Cannot do inclusion on field a in exclusion projection'
        ),
      },
      {
        name: 'field path in exclusion projection',
        pipeline: [{ $project: { s: 0, a: '$a' } }],
        expected: loc(
          31310,
          'Invalid $project :: caused by :: Cannot use an expression a: "$a" in an exclusion projection'
        ),
      },
      {
        name: 'operator expression in exclusion projection',
        pipeline: [{ $project: { s: 0, a: { $add: ['$a', 1] } } }],
        expected: loc(
          31252,
          'Invalid $project :: caused by :: Cannot use expression other than $meta in exclusion projection'
        ),
      },
      {
        name: '$unset with a number',
        pipeline: [{ $unset: 1 }],
        expected: loc(31002, '$unset specification must be a string or an array'),
      },
      {
        name: '$unset with an empty array',
        pipeline: [{ $unset: [] }],
        expected: loc(
          31119,
          '$unset specification must be a string or an array with at least one field'
        ),
      },
      {
        name: '$unset array with a number',
        pipeline: [{ $unset: ['a', 1] }],
        expected: loc(
          31120,
          '$unset specification must be a string or an array containing only string values'
        ),
      },
      {
        name: '$unset empty string',
        pipeline: [{ $unset: '' }],
        expected: loc(
          40352,
          'Invalid $unset :: caused by :: FieldPath cannot be constructed with empty string'
        ),
      },
      {
        name: '$unset array with an empty string',
        pipeline: [{ $unset: ['a', ''] }],
        expected: loc(
          40352,
          'Invalid $unset :: caused by :: FieldPath cannot be constructed with empty string'
        ),
      },
    ]);
  });

  describe('$limit, $skip, $count, $sample', () => {
    run([
      {
        name: '$limit string',
        pipeline: [{ $limit: 'a' }],
        expected: loc(
          5107201,
          'invalid argument to $limit stage: Expected a number in: $limit: "a"'
        ),
      },
      {
        name: '$limit fraction',
        pipeline: [{ $limit: 1.5 }],
        expected: loc(
          5107201,
          'invalid argument to $limit stage: Expected an integer: $limit: 1.5'
        ),
      },
      {
        name: '$limit negative',
        pipeline: [{ $limit: -1 }],
        expected: loc(
          5107201,
          'invalid argument to $limit stage: Expected a non-negative number in: $limit: -1'
        ),
      },
      {
        name: '$limit too large',
        pipeline: [{ $limit: 1e30 }],
        expected: loc(
          5107201,
          'invalid argument to $limit stage: Cannot represent as a 64-bit integer: $limit: 1e+30'
        ),
      },
      {
        name: '$limit zero',
        pipeline: [{ $limit: 0 }],
        expected: loc(15958, 'the limit must be positive'),
      },
      {
        name: '$skip string',
        pipeline: [{ $skip: 'a' }],
        expected: loc(5107200, 'invalid argument to $skip stage: Expected a number in: $skip: "a"'),
      },
      {
        name: '$skip fraction',
        pipeline: [{ $skip: 1.5 }],
        expected: loc(5107200, 'invalid argument to $skip stage: Expected an integer: $skip: 1.5'),
      },
      {
        name: '$skip negative',
        pipeline: [{ $skip: -1 }],
        expected: loc(
          5107200,
          'invalid argument to $skip stage: Expected a non-negative number in: $skip: -1'
        ),
      },
      {
        name: '$count non-string',
        pipeline: [{ $count: 1 }],
        expected: loc(40156, 'the count field must be a non-empty string'),
      },
      {
        name: '$count empty',
        pipeline: [{ $count: '' }],
        expected: loc(40157, 'the count field must be a non-empty string'),
      },
      {
        name: '$count $-prefixed',
        pipeline: [{ $count: '$a' }],
        expected: loc(40158, 'the count field cannot be a $-prefixed path'),
      },
      {
        name: '$count dotted',
        pipeline: [{ $count: 'a.b' }],
        expected: loc(40160, "the count field cannot contain '.'"),
      },
      {
        name: '$sample not an object',
        pipeline: [{ $sample: 1 }],
        expected: loc(28745, 'the $sample stage specification must be an object'),
      },
      {
        name: '$sample without size',
        pipeline: [{ $sample: {} }],
        expected: loc(28749, '$sample stage must specify a size'),
      },
      {
        name: '$sample string size',
        pipeline: [{ $sample: { size: 'a' } }],
        expected: loc(28746, 'size argument to $sample must be a number'),
      },
      {
        name: '$sample zero size',
        pipeline: [{ $sample: { size: 0 } }],
        expected: loc(28747, 'size argument to $sample must be a positive integer'),
      },
      {
        name: '$sample size below one',
        pipeline: [{ $sample: { size: 0.5 } }],
        expected: loc(28747, 'size argument to $sample must be a positive integer'),
      },
      {
        name: '$sample unknown option',
        pipeline: [{ $sample: { size: 1, x: 1 } }],
        expected: loc(28748, 'unrecognized option to $sample: x'),
      },
    ]);
  });

  describe('$unwind', () => {
    run([
      {
        name: 'path without $',
        pipeline: [{ $unwind: 'a' }],
        expected: loc(28818, "path option to $unwind stage should be prefixed with a '$': a"),
      },
      {
        name: 'object path without $',
        pipeline: [{ $unwind: { path: 'a' } }],
        expected: loc(28818, "path option to $unwind stage should be prefixed with a '$': a"),
      },
      {
        name: 'number spec',
        pipeline: [{ $unwind: 1 }],
        expected: loc(
          15981,
          'expected either a string or an object as specification for $unwind stage, got int'
        ),
      },
      {
        name: 'no path',
        pipeline: [{ $unwind: {} }],
        expected: loc(28812, 'no path specified to $unwind stage'),
      },
      {
        name: 'number path',
        pipeline: [{ $unwind: { path: 1 } }],
        expected: loc(28808, 'expected a string as the path for $unwind stage, got int'),
      },
      {
        name: 'unknown option',
        pipeline: [{ $unwind: { path: '$a', foo: 1 } }],
        expected: loc(28811, 'unrecognized option to $unwind stage: foo'),
      },
      {
        name: 'non-boolean preserveNullAndEmptyArrays',
        pipeline: [{ $unwind: { path: '$a', preserveNullAndEmptyArrays: 'x' } }],
        expected: loc(
          28809,
          'expected a boolean for the preserveNullAndEmptyArrays option to $unwind stage, got string'
        ),
      },
      {
        name: 'non-string includeArrayIndex',
        pipeline: [{ $unwind: { path: '$a', includeArrayIndex: 1 } }],
        expected: loc(
          28810,
          'expected a non-empty string for the includeArrayIndex  option to $unwind stage, got int'
        ),
      },
      {
        name: '$-prefixed includeArrayIndex',
        pipeline: [{ $unwind: { path: '$a', includeArrayIndex: '$x' } }],
        expected: loc(
          28822,
          "includeArrayIndex option to $unwind stage should not be prefixed with a '$': $x"
        ),
      },
    ]);
  });

  describe('$group', () => {
    run([
      {
        name: 'missing _id',
        pipeline: [{ $group: { x: { $sum: 1 } } }],
        expected: loc(15955, 'a group specification must include an _id'),
      },
      {
        name: 'unknown accumulator',
        pipeline: [{ $group: { _id: null, x: { $foo: 1 } } }],
        expected: loc(15952, "unknown group operator '$foo'"),
      },
      {
        name: 'accumulator not an object',
        pipeline: [{ $group: { _id: null, x: 1 } }],
        expected: loc(40234, "The field 'x' must be an accumulator object"),
      },
      {
        name: 'two accumulators',
        pipeline: [{ $group: { _id: null, x: { $sum: 1, $max: 1 } } }],
        expected: loc(40238, "The field 'x' must specify one accumulator: x: { $sum: 1, $max: 1 }"),
      },
    ]);
  });

  describe('$replaceRoot, $replaceWith, $redact', () => {
    run([
      {
        name: '$replaceRoot to null',
        pipeline: [{ $replaceRoot: { newRoot: '$n' } }],
        expected: () => ({
          code: 40228,
          codeName: 'Location40228',
          message: executor(
            "'newRoot' expression  must evaluate to an object, but resulting value was: null. Type of resulting value: 'null'. Input document: {n: null}"
          ),
        }),
      },
      {
        name: '$replaceRoot to a missing field',
        pipeline: [{ $replaceRoot: { newRoot: '$zz' } }],
        expected: () => ({
          code: 40228,
          codeName: 'Location40228',
          message: executor(
            "'newRoot' expression  must evaluate to an object, but resulting value was: MISSING. Type of resulting value: 'missing'. Input document: {}"
          ),
        }),
      },
      {
        name: '$replaceRoot to a nested number',
        pipeline: [{ $replaceRoot: { newRoot: '$o.x' } }],
        expected: () => ({
          code: 40228,
          codeName: 'Location40228',
          message: executor(
            "'newRoot' expression  must evaluate to an object, but resulting value was: 1. Type of resulting value: 'int'. Input document: {o: {x: 1}}"
          ),
        }),
      },
      {
        name: '$replaceRoot to an expression result',
        pipeline: [{ $replaceRoot: { newRoot: { $add: ['$a', '$t'] } } }],
        expected: () => ({
          code: 40228,
          codeName: 'Location40228',
          message: executor(
            "'newRoot' expression  must evaluate to an object, but resulting value was: 6. Type of resulting value: 'int'. Input document: {a: 1, t: 5}"
          ),
        }),
      },
      {
        name: '$replaceRoot to an array',
        pipeline: [{ $replaceRoot: { newRoot: '$arr' } }],
        expected: () => ({
          code: 40228,
          codeName: 'Location40228',
          message: executor(
            "'newRoot' expression  must evaluate to an object, but resulting value was: [1, 2]. Type of resulting value: 'array'. Input document: {arr: [1, 2]}"
          ),
        }),
      },
      {
        name: '$replaceWith to a string',
        pipeline: [{ $replaceWith: '$s' }],
        expected: () => ({
          code: 40228,
          codeName: 'Location40228',
          message: executor(
            '\'replacement document\'  must evaluate to an object, but resulting value was: "x". Type of resulting value: \'string\'. Input document: {s: "x"}'
          ),
        }),
      },
      {
        name: '$redact returning a number',
        pipeline: [{ $redact: '$a' }],
        expected: () => ({
          code: 17053,
          codeName: 'Location17053',
          message: executor(
            "$redact's expression should not return anything aside from the variables $$KEEP, $$DESCEND, and $$PRUNE, but returned 1"
          ),
        }),
      },
      {
        name: '$redact returning a string',
        pipeline: [{ $redact: '$s' }],
        expected: () => ({
          code: 17053,
          codeName: 'Location17053',
          message: executor(
            '$redact\'s expression should not return anything aside from the variables $$KEEP, $$DESCEND, and $$PRUNE, but returned "x"'
          ),
        }),
      },
      {
        name: '$redact returning missing',
        pipeline: [{ $redact: '$zz' }],
        expected: () => ({
          code: 17053,
          codeName: 'Location17053',
          message: executor(
            "$redact's expression should not return anything aside from the variables $$KEEP, $$DESCEND, and $$PRUNE, but returned MISSING"
          ),
        }),
      },
    ]);
  });

  describe('$documents', () => {
    run([
      {
        name: 'not an array',
        coll: null,
        pipeline: [{ $documents: '$x' }],
        expected: () => ({
          code: 5858203,
          codeName: 'Location5858203',
          message: dbExecutor('an array is expected'),
        }),
      },
      {
        name: 'element not an object',
        coll: null,
        pipeline: [{ $documents: [1] }],
        expected: () => ({
          code: 40228,
          codeName: 'Location40228',
          message: dbExecutor(
            "elements within the array passed to $documents must evaluate to an object, but resulting value was: 1. Type of resulting value: 'int'. Input document: {_tempDocumentsField: 1}"
          ),
        }),
      },
      {
        name: 'collection-level aggregate',
        needsNamespace: true,
        pipeline: [{ $documents: [{ a: 1 }] }],
        expected: () => ({
          code: 73,
          codeName: 'InvalidNamespace',
          message:
            "'$documents' can only be run with database or cluster-level aggregation {aggregate: 1}",
        }),
      },
      {
        name: 'database-level aggregate without $documents',
        needsNamespace: true,
        coll: null,
        pipeline: [{ $limit: 1 }],
        expected: () => ({
          code: 73,
          codeName: 'InvalidNamespace',
          message: "{aggregate: 1} is not valid for '$limit'; a collection is required.",
        }),
      },
    ]);
  });

  describe('$lookup', () => {
    run([
      {
        name: 'not an object',
        pipeline: [{ $lookup: 1 }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message: 'the $lookup stage specification must be an object, but found int',
        }),
      },
      {
        name: 'no from and no pipeline',
        pipeline: [{ $lookup: { localField: 'a', foreignField: 'a', as: 'x' } }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message: "must specify 'pipeline' when 'from' is empty",
        }),
      },
      {
        name: 'no from and pipeline without $documents',
        pipeline: [{ $lookup: { pipeline: [], as: 'x' } }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message:
            '$lookup stage without explicit collection must have a pipeline with $documents as first stage',
        }),
      },
      {
        name: 'from not a string',
        pipeline: [{ $lookup: { from: 1, localField: 'a', foreignField: 'a', as: 'x' } }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message: "$lookup 'from' field must be a string, but found int",
        }),
      },
      {
        name: 'missing as',
        pipeline: [{ $lookup: { from: 'other', localField: 'a', foreignField: 'a' } }],
        expected: () => ({
          code: 40414,
          codeName: 'IDLFailedToParse',
          message: "BSON field '$lookup.as' is missing but a required field",
        }),
      },
      {
        name: 'empty as',
        pipeline: [{ $lookup: { from: 'other', localField: 'a', foreignField: 'a', as: '' } }],
        expected: loc(40352, 'FieldPath cannot be constructed with empty string'),
      },
      {
        name: 'localField without foreignField',
        pipeline: [{ $lookup: { from: 'other', localField: 'a', as: 'x' } }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message:
            "$lookup requires both or neither of 'localField' and 'foreignField' to be specified",
        }),
      },
      {
        name: 'foreignField without localField',
        pipeline: [{ $lookup: { from: 'other', foreignField: 'a', as: 'x' } }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message:
            "$lookup requires both or neither of 'localField' and 'foreignField' to be specified",
        }),
      },
      {
        name: 'unknown field',
        pipeline: [
          { $lookup: { from: 'other', localField: 'a', foreignField: 'a', as: 'x', foo: 1 } },
        ],
        expected: () => ({
          code: 40415,
          codeName: 'IDLUnknownField',
          message: "BSON field '$lookup.foo' is an unknown field.",
        }),
      },
      {
        name: '$out in sub-pipeline',
        pipeline: [{ $lookup: { from: 'other', pipeline: [{ $out: 'z' }], as: 'x' } }],
        expected: loc(51047, "$out is not allowed within a $lookup's sub-pipeline"),
      },
      {
        name: '$merge in sub-pipeline',
        pipeline: [{ $lookup: { from: 'other', pipeline: [{ $merge: 'z' }], as: 'x' } }],
        expected: loc(51047, "$merge is not allowed within a $lookup's sub-pipeline"),
      },
    ]);
  });

  describe('$graphLookup', () => {
    const base = { from: 'other', startWith: '$a', connectFromField: 'a', connectToField: '_id' };
    const requires = loc(
      40105,
      "$graphLookup requires 'from', 'as', 'startWith', 'connectFromField', and 'connectToField' to be specified."
    );
    run([
      {
        name: 'missing from',
        pipeline: [
          {
            $graphLookup: {
              startWith: '$a',
              connectFromField: 'a',
              connectToField: '_id',
              as: 'x',
            },
          },
        ],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message:
            'missing \'from\' option to $graphLookup stage specification: { startWith: "$a", connectFromField: "a", connectToField: "_id", as: "x" }',
        }),
      },
      {
        name: 'missing startWith',
        pipeline: [
          {
            $graphLookup: { from: 'other', connectFromField: 'a', connectToField: '_id', as: 'x' },
          },
        ],
        expected: requires,
      },
      {
        name: 'missing connectFromField',
        pipeline: [
          { $graphLookup: { from: 'other', startWith: '$a', connectToField: '_id', as: 'x' } },
        ],
        expected: requires,
      },
      {
        name: 'missing connectToField',
        pipeline: [
          { $graphLookup: { from: 'other', startWith: '$a', connectFromField: 'a', as: 'x' } },
        ],
        expected: requires,
      },
      {
        name: 'missing as',
        pipeline: [{ $graphLookup: base }],
        expected: requires,
      },
      {
        name: 'non-numeric maxDepth',
        pipeline: [{ $graphLookup: { ...base, as: 'x', maxDepth: 'a' } }],
        expected: loc(40100, 'maxDepth must be numeric, found type: string'),
      },
      {
        name: 'negative maxDepth',
        pipeline: [{ $graphLookup: { ...base, as: 'x', maxDepth: -1 } }],
        expected: loc(40101, 'maxDepth requires a nonnegative argument, found: -1'),
      },
      {
        name: 'fractional maxDepth',
        pipeline: [{ $graphLookup: { ...base, as: 'x', maxDepth: 2.7 } }],
        expected: loc(40102, 'maxDepth could not be represented as a long long: 2'),
      },
      {
        name: 'restrictSearchWithMatch not an object',
        pipeline: [{ $graphLookup: { ...base, as: 'x', restrictSearchWithMatch: 'a' } }],
        expected: loc(40185, 'restrictSearchWithMatch must be an object, found string'),
      },
      {
        name: 'restrictSearchWithMatch array',
        pipeline: [{ $graphLookup: { ...base, as: 'x', restrictSearchWithMatch: [1] } }],
        expected: loc(40185, 'restrictSearchWithMatch must be an object, found array'),
      },
      {
        name: 'unknown argument',
        pipeline: [{ $graphLookup: { ...base, as: 'x', foo: 1 } }],
        expected: loc(40104, 'Unknown argument to $graphLookup: foo'),
      },
    ]);
  });

  describe('$densify', () => {
    run([
      {
        name: 'missing field',
        pipeline: [{ $densify: { range: { step: 1, bounds: 'full' } } }],
        expected: () => ({
          code: 40414,
          codeName: 'IDLFailedToParse',
          message: "BSON field '$densify.field' is missing but a required field",
        }),
      },
      {
        name: 'empty field',
        pipeline: [{ $densify: { field: '', range: { step: 1, bounds: 'full' } } }],
        expected: loc(40352, 'FieldPath cannot be constructed with empty string'),
      },
      {
        name: '$-prefixed field',
        pipeline: [{ $densify: { field: '$a', range: { step: 1, bounds: 'full' } } }],
        expected: loc(
          16410,
          "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$a'."
        ),
      },
      {
        name: 'missing range',
        pipeline: [{ $densify: { field: 'a' } }],
        expected: () => ({
          code: 40414,
          codeName: 'IDLFailedToParse',
          message: "BSON field '$densify.range' is missing but a required field",
        }),
      },
      {
        name: 'missing bounds',
        pipeline: [{ $densify: { field: 'a', range: { step: 1 } } }],
        expected: () => ({
          code: 40414,
          codeName: 'IDLFailedToParse',
          message: "BSON field '$densify.range.bounds' is missing but a required field",
        }),
      },
      {
        name: 'zero step',
        pipeline: [{ $densify: { field: 'a', range: { step: 0, bounds: 'full' } } }],
        expected: loc(
          5733401,
          'The step parameter in a range statement must be a strictly positive numeric value'
        ),
      },
      {
        name: 'unknown unit',
        pipeline: [{ $densify: { field: 'd', range: { step: 1, unit: 'foo', bounds: 'full' } } }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message: 'unknown time unit value: foo',
        }),
      },
      {
        name: 'numeric bounds with unit',
        pipeline: [{ $densify: { field: 'a', range: { step: 1, unit: 'day', bounds: [0, 5] } } }],
        expected: loc(5733409, 'Numeric bounds may not have unit parameter'),
      },
      {
        name: 'date values without unit',
        pipeline: [{ $densify: { field: 'd', range: { step: 1, bounds: 'full' } } }],
        expected: () => ({
          code: 6053600,
          codeName: 'Location6053600',
          message: executor(
            'Encountered date densify value in collection when step does not have a date unit.'
          ),
        }),
      },
      {
        name: 'numeric values with unit',
        pipeline: [{ $densify: { field: 'a', range: { step: 1, unit: 'day', bounds: 'full' } } }],
        expected: () => ({
          code: 6053600,
          codeName: 'Location6053600',
          message: executor(
            'Encountered numeric densify value in collection when step has a date unit.'
          ),
        }),
      },
    ]);
  });

  describe('$fill', () => {
    run([
      {
        name: 'missing output',
        pipeline: [{ $fill: { sortBy: { a: 1 } } }],
        expected: () => ({
          code: 40414,
          codeName: 'IDLFailedToParse',
          message: "BSON field '$fill.output' is missing but a required field",
        }),
      },
      {
        name: 'output not an object',
        pipeline: [{ $fill: { output: 1 } }],
        expected: () => ({
          code: 14,
          codeName: 'TypeMismatch',
          message: "BSON field '$fill.output' is the wrong type 'int', expected type 'object'",
        }),
      },
      {
        name: 'partitionBy array',
        pipeline: [{ $fill: { partitionBy: ['$s'], output: { n: { value: 0 } } } }],
        expected: () => ({
          code: 14,
          codeName: 'TypeMismatch',
          message:
            "BSON field '$fill.partitionBy' is the wrong type 'array', expected types '[object, string]'",
        }),
      },
      {
        name: 'partitionBy and partitionByFields',
        pipeline: [
          {
            $fill: {
              partitionBy: { s: '$s' },
              partitionByFields: ['s'],
              output: { n: { value: 0 } },
            },
          },
        ],
        expected: loc(
          6050204,
          "Maximum one of 'partitionBy' and 'partitionByFields can be specified in '$fill'"
        ),
      },
      {
        name: 'linear without sortBy',
        pipeline: [{ $fill: { output: { n: { method: 'linear' } } } }],
        expected: loc(
          605001,
          '$linearFill must be specified with a top level sortBy expression with exactly one element'
        ),
      },
      {
        name: 'value and method',
        pipeline: [{ $fill: { sortBy: { a: 1 }, output: { n: { value: 0, method: 'locf' } } } }],
        expected: loc(
          6050201,
          "Each fill output specification must have exactly one of 'method' or 'value' fields, not both"
        ),
      },
      {
        name: 'unknown method',
        pipeline: [{ $fill: { sortBy: { a: 1 }, output: { n: { method: 'foo' } } } }],
        expected: loc(6050202, 'Method must be either locf or linear'),
      },
      {
        name: 'linear over a string',
        pipeline: [{ $fill: { sortBy: { a: 1 }, output: { t: { method: 'linear' } } } }],
        expected: () => ({
          code: 14,
          codeName: 'TypeMismatch',
          message: executor('Value to be filled must be numeric or nullish, but found string'),
        }),
      },
    ]);
  });

  describe('$setWindowFields', () => {
    const failed = (message: string) => () => ({ code: 9, codeName: 'FailedToParse', message });
    const ema = (args: Record<string, unknown>, sortBy: Stage | null = { a: 1 }) => [
      {
        $setWindowFields: { ...(sortBy ? { sortBy } : {}), output: { x: { $expMovingAvg: args } } },
      },
    ];
    run([
      {
        name: 'missing output',
        pipeline: [{ $setWindowFields: { sortBy: { a: 1 } } }],
        expected: () => ({
          code: 40414,
          codeName: 'IDLFailedToParse',
          message: "BSON field '$setWindowFields.output' is missing but a required field",
        }),
      },
      {
        name: 'output not an object',
        pipeline: [{ $setWindowFields: { output: 1 } }],
        expected: () => ({
          code: 14,
          codeName: 'TypeMismatch',
          message:
            "BSON field '$setWindowFields.output' is the wrong type 'int', expected type 'object'",
        }),
      },
      {
        name: 'output field not an object',
        pipeline: [{ $setWindowFields: { output: { x: 1 } } }],
        expected: failed("The field 'x' must be an object"),
      },
      {
        name: 'empty window function',
        pipeline: [{ $setWindowFields: { output: { x: {} } } }],
        expected: failed('Expected a $-prefixed window function'),
      },
      {
        name: 'window without a function',
        pipeline: [{ $setWindowFields: { output: { x: { window: { documents: [0, 0] } } } } }],
        expected: failed('Expected a $-prefixed window function, window'),
      },
      {
        name: 'unknown window function',
        pipeline: [{ $setWindowFields: { output: { x: { $foo: '$a' } } } }],
        expected: failed('Unrecognized window function, $foo'),
      },
      {
        name: 'two window functions',
        pipeline: [{ $setWindowFields: { output: { x: { $sum: '$a', $max: '$a' } } } }],
        expected: failed('Cannot specify two functions in window function spec'),
      },
      {
        name: 'unknown argument',
        pipeline: [{ $setWindowFields: { output: { x: { $sum: '$a', foo: 1 } } } }],
        expected: failed('Window function found an unknown argument: foo'),
      },
      {
        name: 'partitionBy evaluating to an array',
        pipeline: [{ $setWindowFields: { partitionBy: '$arr', output: { x: { $sum: '$a' } } } }],
        expected: () => ({
          code: 14,
          codeName: 'TypeMismatch',
          message: executor(
            'An expression used to partition cannot evaluate to value of type array'
          ),
        }),
      },
      {
        name: '$expMovingAvg without N or alpha',
        pipeline: ema({ input: '$a' }),
        expected: failed(
          "$expMovingAvg sub object must have exactly two fields: An 'input' field, and either an 'N' field or an 'alpha' field"
        ),
      },
      {
        name: '$expMovingAvg with N and alpha',
        pipeline: ema({ input: '$a', N: 2, alpha: 0.5 }),
        expected: failed(
          "$expMovingAvg sub object must have exactly two fields: An 'input' field, and either an 'N' field or an 'alpha' field"
        ),
      },
      {
        name: '$expMovingAvg without sortBy',
        pipeline: ema({ input: '$a', N: 2 }, null),
        expected: failed("$expMovingAvg requires an explicit 'sortBy'"),
      },
      {
        name: '$expMovingAvg alpha of 1',
        pipeline: ema({ input: '$a', alpha: 1 }),
        expected: failed("'alpha' must be between 0 and 1 (exclusive), found alpha: 1"),
      },
      {
        name: '$expMovingAvg alpha of 0',
        pipeline: ema({ input: '$a', alpha: 0 }),
        expected: failed("'alpha' must be between 0 and 1 (exclusive), found alpha: 0"),
      },
      {
        name: '$expMovingAvg non-numeric alpha',
        pipeline: ema({ input: '$a', alpha: 'x' }),
        expected: failed("'alpha' must be a number"),
      },
      {
        name: '$expMovingAvg fractional N',
        pipeline: ema({ input: '$a', N: 1.5 }),
        expected: failed(
          "'N' field must be an integer, but found  N: 1.5. To use a non-integer, use the 'alpha' argument instead"
        ),
      },
      {
        name: '$expMovingAvg N of zero',
        pipeline: ema({ input: '$a', N: 0 }),
        expected: failed("'N' must be greater than zero. Got 0"),
      },
    ]);
  });

  describe('$merge and $out', () => {
    run([
      {
        name: '$out with a number',
        pipeline: [{ $out: 1 }],
        expected: loc(16990, '$out only supports a string or object argument, but found int'),
      },
      {
        name: 'unsupported mode combination',
        pipeline: [{ $merge: { into: 'zz', whenMatched: 'keepExisting', whenNotMatched: 'fail' } }],
        expected: loc(
          51181,
          "Combination of $merge modes 'whenMatched: keepExisting' and 'whenNotMatched: fail' is not supported"
        ),
      },
      {
        name: 'unknown whenMatched',
        pipeline: [{ $merge: { into: 'zz', whenMatched: 'foo' } }],
        expected: () => ({
          code: 2,
          codeName: 'BadValue',
          message: "Enumeration value 'foo' for field 'whenMatched' is not a valid value.",
        }),
      },
      {
        name: 'unknown whenNotMatched',
        pipeline: [{ $merge: { into: 'zz', whenNotMatched: 'foo' } }],
        expected: () => ({
          code: 2,
          codeName: 'BadValue',
          message:
            "Enumeration value 'foo' for field '$merge.whenNotMatched' is not a valid value.",
        }),
      },
      {
        name: 'whenMatched fail',
        needsNamespace: true,
        pipeline: [{ $match: { _id: 1 } }, { $merge: { into: 'other', whenMatched: 'fail' } }],
        expected: () => ({
          code: 11000,
          codeName: 'DuplicateKey',
          message: executor(
            `$merge with whenMatched: fail found an existing document with the same values for the 'on' fields :: caused by :: E11000 duplicate key error collection: ${dbName}.other index: _id_ dup key: { _id: 1 }`
          ),
        }),
      },
      {
        name: 'whenNotMatched fail',
        pipeline: [
          { $match: { _id: 2 } },
          { $merge: { into: 'other', whenMatched: 'merge', whenNotMatched: 'fail' } },
        ],
        expected: () => ({
          code: 13113,
          codeName: 'MergeStageNoMatchingDocument',
          message: executor(
            '$merge could not find a matching document in the target collection for at least one document in the source collection'
          ),
        }),
      },
    ]);
  });

  describe('$merge needs a unique index on its on fields (MAN-50)', () => {
    let n = 0;
    const NO_INDEX = 'Cannot find index to verify that join fields will be unique';

    /** Merge `c` (documents with `_id` and `a`) into a new target set up by `setup`. */
    async function merge(
      setup: ((target: any) => Promise<void>) | null,
      stage: Record<string, unknown>,
      before: Stage[] = []
    ): Promise<{ target: any; name: string }> {
      const db = client.db(dbName);
      const name = `m50_${n++}`;
      const target = db.collection(name) as any;
      if (setup) await setup(target);
      await db
        .collection('c')
        .aggregate([...before, { $merge: { into: name, ...stage } }])
        .toArray();
      return { target, name };
    }

    const unique =
      (key: Record<string, unknown>, options: Record<string, unknown> = {}) =>
      async (target: any) => {
        await target.createIndex(key, { unique: true, ...options });
      };

    const refused: Array<[string, ((t: any) => Promise<void>) | null, Record<string, unknown>]> = [
      ['a plain index', async (t) => void (await t.createIndex({ a: 1 })), { on: 'a' }],
      [
        'a target without the index',
        async (t) => void (await t.insertOne({ _id: 9 })),
        { on: 'a' },
      ],
      ['a target that does not exist', null, { on: 'a' }],
      [
        'a target that does not exist, whenNotMatched: fail',
        null,
        { on: 'a', whenNotMatched: 'fail' },
      ],
      ['an index with more fields than on', unique({ a: 1, s: 1 }), { on: 'a' }],
      ['an index with fewer fields than on', unique({ a: 1 }), { on: ['a', 's'] }],
      [
        'a partial unique index',
        unique({ a: 1 }, { partialFilterExpression: { s: 'x' } }),
        { on: 'a' },
      ],
      ['a hashed index', async (t) => void (await t.createIndex({ a: 'hashed' })), { on: 'a' }],
      [
        'a unique index with a collation',
        unique({ a: 1 }, { collation: { locale: 'en' } }),
        { on: 'a' },
      ],
      ['a wildcard index', async (t) => void (await t.createIndex({ '$**': 1 })), { on: 'a' }],
    ];
    for (const [label, setup, stage] of refused) {
      it(`refuses ${label}`, async () => {
        await assertServerError(() => merge(setup, stage), {
          code: 51183,
          codeName: 'Location51183',
          message: NO_INDEX,
        });
      });
    }

    const accepted: Array<[string, ((t: any) => Promise<void>) | null, Record<string, unknown>]> = [
      ['the default _id', null, {}],
      ['on _id', null, { on: '_id' }],
      ['on [_id]', null, { on: ['_id'] }],
      ['a unique index', unique({ a: 1 }), { on: 'a' }],
      ['a descending unique index', unique({ a: -1 }), { on: 'a' }],
      ['fields in another order', unique({ s: -1, a: 1 }), { on: ['a', 's'] }],
      ['a sparse unique index', unique({ a: 1 }, { sparse: true }), { on: 'a' }],
      ['a hidden unique index', unique({ a: 1 }, { hidden: true }), { on: 'a' }],
      ['a TTL unique index', unique({ a: 1 }, { expireAfterSeconds: 1000 }), { on: 'a' }],
      [
        'a unique index with the simple collation',
        unique({ a: 1 }, { collation: { locale: 'simple' } }),
        { on: 'a' },
      ],
      ['a unique index on _id and another field', unique({ _id: 1, a: 1 }), { on: ['_id', 'a'] }],
    ];
    for (const [label, setup, stage] of accepted) {
      it(`accepts ${label}`, async () => {
        const { target } = await merge(setup, stage);
        assert.strictEqual(await target.countDocuments({}), 2);
      });
    }

    it('checks before any stage runs: 51183 comes before an upstream failure', async () => {
      await assertServerError(
        () => merge(null, { on: 'a' }, [{ $project: { x: { $divide: [1, 0] } } }]),
        { code: 51183, codeName: 'Location51183', message: NO_INDEX }
      );
    });

    it('writes nothing when the check fails', async () => {
      const db = client.db(dbName);
      const name = `m50_${n++}`;
      await db.collection(name).insertOne({ _id: 100, a: 1 });
      await assert.rejects(
        db
          .collection('c')
          .aggregate([{ $merge: { into: name, on: 'a' } }])
          .toArray()
      );
      assert.strictEqual(await db.collection(name).countDocuments({}), 1);
    });

    it('the modes are checked before the index', async () => {
      await assertServerError(
        () => merge(null, { on: 'a', whenMatched: 'fail', whenNotMatched: 'discard' }),
        {
          code: 51181,
          codeName: 'Location51181',
          message:
            "Combination of $merge modes 'whenMatched: fail' and 'whenNotMatched: discard' is not supported",
        }
      );
    });

    const badOn: Array<[string, unknown, number, string]> = [
      [
        'a number',
        5,
        51186,
        "$merge 'on' field  must be either a string or an array of strings, but found int",
      ],
      [
        'an object',
        {},
        51186,
        "$merge 'on' field  must be either a string or an array of strings, but found object",
      ],
      [
        'null',
        null,
        51186,
        "$merge 'on' field  must be either a string or an array of strings, but found null",
      ],
      [
        'an empty array',
        [],
        51187,
        "If explicitly specifying $merge 'on', must include at least one field",
      ],
      [
        'an array holding a number',
        [5],
        51134,
        "$merge 'on' array elements must be strings, but found int",
      ],
      ['an empty string', '', 40352, 'FieldPath cannot be constructed with empty string'],
      [
        'an empty string in an array',
        [''],
        40352,
        'FieldPath cannot be constructed with empty string',
      ],
      ['a field twice', ['a', 'a'], 31465, "Found a duplicate field 'a'"],
      ['a path ending in a dot', 'a.', 40353, "FieldPath must not end with a '.'."],
    ];
    for (const [label, on, code, message] of badOn) {
      it(`on as ${label}`, async () => {
        await assertServerError(() => merge(unique({ a: 1 }), { on }), {
          code,
          codeName: `Location${code}`,
          message,
        });
      });
    }
  });

  describe('a collection named by an empty string (MAN-50)', () => {
    const empty = (text: string, coll = 'c'): (() => ExpectedServerError) => {
      return () => ({
        code: 73,
        codeName: 'InvalidNamespace',
        message: text.replace('<db>', dbName),
      });
    };
    run([
      {
        name: '$lookup from an empty name',
        pipeline: [{ $lookup: { from: '', localField: 'a', foreignField: 'a', as: 'x' } }],
        expected: empty('invalid $lookup namespace: <db>'),
      },
      {
        name: '$lookup from an empty name, pipeline form',
        pipeline: [{ $lookup: { from: '', pipeline: [], as: 'x' } }],
        expected: empty('invalid $lookup namespace: <db>'),
      },
      {
        name: '$lookup from an empty name, no fields: the namespace first',
        pipeline: [{ $lookup: { from: '', as: 'x' } }],
        expected: empty('invalid $lookup namespace: <db>'),
      },
      {
        name: '$lookup from an empty name, one field only: the namespace first',
        pipeline: [{ $lookup: { from: '', localField: 'a', as: 'x' } }],
        expected: empty('invalid $lookup namespace: <db>'),
      },
      {
        name: '$graphLookup from an empty name',
        pipeline: [
          {
            $graphLookup: {
              from: '',
              startWith: '$a',
              connectFromField: 'a',
              connectToField: 'a',
              as: 'x',
            },
          },
        ],
        expected: empty('invalid $graphLookup namespace: <db>'),
      },
      {
        name: '$unionWith an empty name',
        pipeline: [{ $unionWith: '' }],
        expected: () => ({
          code: 73,
          codeName: 'InvalidNamespace',
          message: executor(`Namespace ${dbName}is not a valid collection name`),
        }),
      },
      {
        name: '$unionWith { coll: empty }',
        pipeline: [{ $unionWith: { coll: '' } }],
        expected: () => ({
          code: 73,
          codeName: 'InvalidNamespace',
          message: executor(`Namespace ${dbName}is not a valid collection name`),
        }),
      },
      {
        name: '$out an empty name',
        pipeline: [{ $out: '' }],
        expected: empty('Invalid $out target namespace, <db>'),
      },
      {
        name: '$merge into an empty name',
        pipeline: [{ $merge: { into: '' } }],
        expected: () => ({
          code: 5786800,
          codeName: 'Location5786800',
          message: "$merge 'into' field cannot be an empty string",
        }),
      },
    ]);
  });

  describe('$facet', () => {
    run([
      {
        name: 'empty',
        pipeline: [{ $facet: {} }],
        expected: loc(
          40169,
          'the $facet specification must be a non-empty object, but found: $facet: {}'
        ),
      },
      {
        name: 'not an object',
        pipeline: [{ $facet: 1 }],
        expected: loc(
          40169,
          'the $facet specification must be a non-empty object, but found: $facet: 1'
        ),
      },
      {
        name: 'facet not an array',
        pipeline: [{ $facet: { f: 1 } }],
        expected: loc(40170, 'arguments to $facet must be arrays, f is type int'),
      },
      {
        name: '$out inside',
        pipeline: [{ $facet: { f: [{ $out: 'zz' }] } }],
        expected: loc(40600, '$out is not allowed to be used within a $facet stage'),
      },
      {
        name: '$merge inside',
        pipeline: [{ $facet: { f: [{ $merge: 'zz' }] } }],
        expected: loc(40600, '$merge is not allowed to be used within a $facet stage'),
      },
      {
        name: '$facet inside',
        pipeline: [{ $facet: { f: [{ $facet: { g: [] } }] } }],
        expected: loc(40600, '$facet is not allowed to be used within a $facet stage'),
      },
    ]);
  });

  describe('$bucket and $bucketAuto', () => {
    run([
      {
        name: '$bucket missing groupBy',
        pipeline: [{ $bucket: { boundaries: [0, 5] } }],
        expected: loc(40198, "$bucket requires 'groupBy' and 'boundaries' to be specified."),
      },
      {
        name: '$bucket missing boundaries',
        pipeline: [{ $bucket: { groupBy: '$a' } }],
        expected: loc(40198, "$bucket requires 'groupBy' and 'boundaries' to be specified."),
      },
      {
        name: '$bucket boundaries not an array',
        pipeline: [{ $bucket: { groupBy: '$a', boundaries: 1 } }],
        expected: loc(
          40200,
          "The $bucket 'boundaries' field must be an array, but found type: int."
        ),
      },
      {
        name: '$bucket one boundary',
        pipeline: [{ $bucket: { groupBy: '$a', boundaries: [0] } }],
        expected: loc(
          40192,
          "The $bucket 'boundaries' field must have at least 2 values, but found 1 value(s)."
        ),
      },
      {
        name: '$bucket descending boundaries',
        pipeline: [{ $bucket: { groupBy: '$a', boundaries: [5, 0] } }],
        expected: loc(
          40194,
          "The 'boundaries' option to $bucket must be sorted, but elements 0 and 1 are not in ascending order (5 is not less than 0)."
        ),
      },
      {
        name: '$bucket mixed boundary types',
        pipeline: [{ $bucket: { groupBy: '$a', boundaries: [0, 'a'] } }],
        expected: loc(
          40193,
          "All values in the the 'boundaries' option to $bucket must have the same type. Found conflicting types int and string."
        ),
      },
      {
        name: '$bucket literal groupBy',
        pipeline: [{ $bucket: { groupBy: 1, boundaries: [0, 5] } }],
        expected: loc(
          40202,
          "The $bucket 'groupBy' field must be defined as a $-prefixed path or an expression, but found: 1."
        ),
      },
      {
        name: '$bucket unknown option',
        pipeline: [{ $bucket: { groupBy: '$a', boundaries: [0, 5], foo: 1 } }],
        expected: loc(40197, 'Unrecognized option to $bucket: foo.'),
      },
      {
        name: '$bucket value outside the boundaries',
        pipeline: [{ $bucket: { groupBy: '$a', boundaries: [10, 20] } }],
        expected: () => ({
          code: 7158303,
          codeName: 'Location7158303',
          message: executor(
            '$switch could not find a matching branch for an input, and no default was specified.'
          ),
        }),
      },
      {
        name: '$bucketAuto missing buckets',
        pipeline: [{ $bucketAuto: { groupBy: '$a' } }],
        expected: loc(40246, "$bucketAuto requires 'groupBy' and 'buckets' to be specified"),
      },
      {
        name: '$bucketAuto missing groupBy',
        pipeline: [{ $bucketAuto: { buckets: 2 } }],
        expected: loc(40246, "$bucketAuto requires 'groupBy' and 'buckets' to be specified"),
      },
      {
        name: '$bucketAuto non-numeric buckets',
        pipeline: [{ $bucketAuto: { groupBy: '$a', buckets: 'a' } }],
        expected: loc(
          40241,
          "The $bucketAuto 'buckets' field must be a numeric value, but found type: string"
        ),
      },
      {
        name: '$bucketAuto fractional buckets',
        pipeline: [{ $bucketAuto: { groupBy: '$a', buckets: 1.5 } }],
        expected: loc(
          40242,
          "The $bucketAuto 'buckets' field must be representable as a 32-bit integer, but found 1.5"
        ),
      },
      {
        name: '$bucketAuto zero buckets',
        pipeline: [{ $bucketAuto: { groupBy: '$a', buckets: 0 } }],
        expected: loc(
          40243,
          "The $bucketAuto 'buckets' field must be greater than 0, but found: 0"
        ),
      },
      {
        name: '$bucketAuto literal groupBy',
        pipeline: [{ $bucketAuto: { groupBy: 1, buckets: 2 } }],
        expected: loc(
          40239,
          "The $bucketAuto 'groupBy' field must be defined as a $-prefixed path or an expression object, but found: 1"
        ),
      },
    ]);
  });

  describe('$unionWith', () => {
    run([
      {
        name: 'not an object or string',
        pipeline: [{ $unionWith: 1 }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message: 'the $unionWith stage specification must be an object or string, but found int',
        }),
      },
      {
        name: 'no collection and no $documents',
        pipeline: [{ $unionWith: { pipeline: [] } }],
        expected: () => ({
          code: 9,
          codeName: 'FailedToParse',
          message:
            '$unionWith stage without explicit collection must have a pipeline with $documents as first stage',
        }),
      },
      {
        name: '$out in sub-pipeline',
        pipeline: [{ $unionWith: { coll: 'other', pipeline: [{ $out: 'z' }] } }],
        expected: loc(31441, "$out is not allowed within a $unionWith's sub-pipeline"),
      },
    ]);
  });

  describe('$geoNear', () => {
    run([
      {
        name: 'not an object',
        coll: 'g',
        pipeline: [{ $geoNear: 1 }],
        expected: loc(10065, 'invalid parameter: expected an object ($geoNear)'),
      },
      {
        name: 'missing near',
        coll: 'g',
        pipeline: [{ $geoNear: { distanceField: 'd' } }],
        expected: loc(5860400, "$geoNear requires a 'near' argument"),
      },
      {
        name: 'near of the wrong type',
        coll: 'g',
        pipeline: [{ $geoNear: { near: 'x', distanceField: 'd' } }],
        expected: loc(
          5860401,
          '$geoNear requires near argument to be a GeoJSON object or a legacy point(array)'
        ),
      },
      {
        name: 'invalid near object',
        coll: 'g',
        pipeline: [{ $geoNear: { near: { foo: 1 }, distanceField: 'd' } }],
        expected: () => ({
          code: 2,
          codeName: 'BadValue',
          message: 'invalid point provided to geo near query: { foo: 1 }',
        }),
      },
      {
        name: 'no geo index',
        pipeline: [{ $geoNear: { near: [0, 0], distanceField: 'd' } }],
        expected: () => ({
          code: 27,
          codeName: 'IndexNotFound',
          message: '$geoNear requires a 2d or 2dsphere index, but none were found',
        }),
      },
      {
        name: 'not the first stage',
        coll: 'g',
        pipeline: [{ $match: { a: 1 } }, { $geoNear: { near: [0, 0] } }],
        expected: loc(
          40603,
          '$geoNear was not the first stage in the pipeline after optimization. Is optimization disabled or inhibited?'
        ),
      },
      {
        name: 'inside $facet',
        coll: 'g',
        pipeline: [{ $facet: { f: [{ $geoNear: { near: [0, 0] } }] } }],
        expected: loc(40600, '$geoNear is not allowed to be used within a $facet stage'),
      },
    ]);
  });
});
