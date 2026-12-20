/**
 * MAN-13 error audit: query filters, find cursors, projections, $jsonSchema
 * and geo query operators.
 *
 * Every expected error below was captured from a real mongod 8.2. Run with
 * MONGODB_URI set to re-check against the server.
 */
import { describe, it, before, after } from 'node:test';
import {
  createTestClient,
  getTestModeName,
  type Document,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { assertServerError, type ExpectedServerError } from './assert-server-error.ts';

const BAD_VALUE = { code: 2, codeName: 'BadValue' };
const FAILED_TO_PARSE = { code: 9, codeName: 'FailedToParse' };
const TYPE_MISMATCH = { code: 14, codeName: 'TypeMismatch' };

type Case = [name: string, filter: Document, expected: ExpectedServerError];

describe(`Query error identity (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let coll: TestCollection<Document>;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    coll = client.db(dbName).collection('query_errors');
    await coll.insertOne({ a: 5, arr: [1, 2], loc: [0, 0], s: 'x' });
  });

  after(async () => {
    await cleanup();
  });

  function runCases(cases: Case[]) {
    for (const [name, filter, expected] of cases) {
      it(name, async () => {
        await assertServerError(() => coll.find(filter).toArray(), expected);
      });
    }
  }

  describe('$type', () => {
    runCases([
      [
        'unknown alias',
        { a: { $type: 'foo' } },
        { ...BAD_VALUE, message: 'Unknown type name alias: foo' },
      ],
      [
        'invalid code',
        { a: { $type: 99 } },
        { ...BAD_VALUE, message: 'Invalid numerical type code: 99' },
      ],
      [
        'fractional code',
        { a: { $type: 2.5 } },
        { ...BAD_VALUE, message: 'Invalid numerical type code: 2.5' },
      ],
      [
        'code 0',
        { a: { $type: 0 } },
        { ...BAD_VALUE, message: 'Invalid numerical type code: 0. Instead use {$exists:false}.' },
      ],
      [
        'non-string, non-number',
        { a: { $type: true } },
        { ...TYPE_MISMATCH, message: 'type must be represented as a number or a string' },
      ],
      [
        'empty array',
        { a: { $type: [] } },
        { ...FAILED_TO_PARSE, message: 'a must match at least one type' },
      ],
      [
        'bad alias in array',
        { a: { $type: ['string', 'foo'] } },
        { ...BAD_VALUE, message: 'Unknown type name alias: foo' },
      ],
    ]);
  });

  describe('bitwise operators', () => {
    runCases([
      [
        'fractional bit position',
        { a: { $bitsAllSet: [1.5] } },
        { ...BAD_VALUE, message: 'Failed to parse bit position. Expected an integer: 0: 1.5' },
      ],
      [
        'non-numeric bit position',
        { a: { $bitsAllSet: [1, 'y'] } },
        { ...BAD_VALUE, message: 'Failed to parse bit position. Expected a number in: 1: "y"' },
      ],
      [
        'negative bit position',
        { a: { $bitsAllSet: [-1] } },
        {
          ...BAD_VALUE,
          message: 'Failed to parse bit position. Expected a non-negative number in: 0: -1',
        },
      ],
      [
        'bit position beyond int',
        { a: { $bitsAllSet: [3e9] } },
        {
          ...BAD_VALUE,
          message: 'Failed to parse bit position. Cannot represent 0: 3000000000.0 in an int',
        },
      ],
      [
        'NaN bitmask',
        { a: { $bitsAllSet: NaN } },
        { ...FAILED_TO_PARSE, message: 'Expected an integer, but found NaN in: $bitsAllSet: nan' },
      ],
      [
        'infinite bitmask',
        { a: { $bitsAllSet: Infinity } },
        { ...FAILED_TO_PARSE, message: 'Cannot represent as a 64-bit integer: $bitsAllSet: inf' },
      ],
      [
        'negative bitmask',
        { a: { $bitsAllClear: -1 } },
        { ...FAILED_TO_PARSE, message: 'Expected a non-negative number in: $bitsAllClear: -1' },
      ],
      [
        'fractional bitmask',
        { a: { $bitsAnySet: 1.5 } },
        { ...FAILED_TO_PARSE, message: 'Expected an integer: $bitsAnySet: 1.5' },
      ],
      [
        'string bitmask',
        { a: { $bitsAnyClear: 'x' } },
        {
          ...BAD_VALUE,
          message: 'a takes an Array, a number, or a BinData but received: $bitsAnyClear: "x"',
        },
      ],
    ]);
  });

  describe('logical operators', () => {
    runCases([
      [
        '$and not an array',
        { $and: 1 },
        { ...BAD_VALUE, message: '$and argument must be an array' },
      ],
      ['$or not an array', { $or: 1 }, { ...BAD_VALUE, message: '$or argument must be an array' }],
      [
        '$nor not an array',
        { $nor: 1 },
        { ...BAD_VALUE, message: '$nor argument must be an array' },
      ],
      [
        'empty $and',
        { $and: [] },
        { ...BAD_VALUE, message: '$and argument must be a non-empty array' },
      ],
      [
        'empty $or',
        { $or: [] },
        { ...BAD_VALUE, message: '$or argument must be a non-empty array' },
      ],
      [
        'empty $nor',
        { $nor: [] },
        { ...BAD_VALUE, message: '$nor argument must be a non-empty array' },
      ],
      [
        '$and inside $elemMatch not an array',
        { arr: { $elemMatch: { $and: 1 } } },
        { ...BAD_VALUE, message: '$and argument must be an array' },
      ],
      [
        '$or inside $elemMatch not an array',
        { arr: { $elemMatch: { $or: 1 } } },
        { ...BAD_VALUE, message: '$or argument must be an array' },
      ],
      [
        '$nor inside $elemMatch not an array',
        { arr: { $elemMatch: { $nor: 1 } } },
        { ...BAD_VALUE, message: '$nor argument must be an array' },
      ],
      [
        'field-level $and',
        { a: { $and: [{ a: 1 }] } },
        { ...BAD_VALUE, message: 'unknown operator: $and' },
      ],
      [
        'field-level $or',
        { a: { $or: [{ a: 1 }] } },
        { ...BAD_VALUE, message: 'unknown operator: $or' },
      ],
      [
        'field-level $nor',
        { a: { $nor: [{ a: 1 }] } },
        { ...BAD_VALUE, message: 'unknown operator: $nor' },
      ],
    ]);
  });

  describe('unknown operators', () => {
    runCases([
      [
        'unknown field operator',
        { a: { $foo: 1 } },
        { ...BAD_VALUE, message: 'unknown operator: $foo' },
      ],
      [
        'unknown top-level operator',
        { $foo: 1 },
        {
          ...BAD_VALUE,
          message:
            "unknown top level operator: $foo. If you have a field name that starts with a '$' symbol, consider using $getField or $setField.",
        },
      ],
      [
        '$where on a field',
        { a: { $where: 'true' } },
        { ...BAD_VALUE, message: '$where cannot be applied to a field' },
      ],
    ]);
  });

  describe('array and membership operators', () => {
    runCases([
      ['$in not an array', { a: { $in: 1 } }, { ...BAD_VALUE, message: '$in needs an array' }],
      ['$nin not an array', { a: { $nin: 1 } }, { ...BAD_VALUE, message: '$nin needs an array' }],
      ['$all not an array', { arr: { $all: 1 } }, { ...BAD_VALUE, message: '$all needs an array' }],
      [
        '$elemMatch not an object',
        { arr: { $elemMatch: 1 } },
        { ...BAD_VALUE, message: '$elemMatch needs an Object' },
      ],
      [
        'fractional $size',
        { arr: { $size: 1.5 } },
        { ...BAD_VALUE, message: 'Failed to parse $size. Expected an integer: $size: 1.5' },
      ],
      [
        'negative $size',
        { arr: { $size: -1 } },
        {
          ...BAD_VALUE,
          message: 'Failed to parse $size. Expected a non-negative number in: $size: -1',
        },
      ],
      [
        'string $size',
        { arr: { $size: 'x' } },
        { ...BAD_VALUE, message: 'Failed to parse $size. Expected a number in: $size: "x"' },
      ],
      [
        'NaN $size',
        { arr: { $size: NaN } },
        {
          ...BAD_VALUE,
          message: 'Failed to parse $size. Expected an integer, but found NaN in: $size: nan',
        },
      ],
      [
        '$geoNear operator inside $elemMatch',
        { arr: { $elemMatch: { $near: [0, 0] } } },
        { ...BAD_VALUE, message: 'geo $near must be top-level expr' },
      ],
      [
        '$near inside $or',
        { $or: [{ loc: { $near: [0, 0] } }, { a: 1 }] },
        { ...BAD_VALUE, message: 'geo $near must be top-level expr' },
      ],
    ]);
  });

  describe('$not', () => {
    runCases([
      [
        'number argument',
        { a: { $not: 1 } },
        { ...BAD_VALUE, message: '$not argument must be a regex or an object' },
      ],
      [
        'empty object',
        { a: { $not: {} } },
        { ...BAD_VALUE, message: '$not argument must be a non-empty object' },
      ],
      ['field name', { a: { $not: { b: 1 } } }, { ...BAD_VALUE, message: 'unknown operator: b' }],
    ]);
  });

  describe('$regex', () => {
    runCases([
      [
        'non-string pattern',
        { s: { $regex: 1 } },
        { ...BAD_VALUE, message: '$regex has to be a string' },
      ],
      [
        'invalid option',
        { s: { $regex: 'x', $options: 'g' } },
        { code: 51108, codeName: 'Location51108', message: ' invalid flag in regex options: g' },
      ],
      [
        'options on both regex and $options',
        { s: { $regex: /x/i, $options: 'm' } },
        {
          code: 51075,
          codeName: 'Location51075',
          message: 'options set in both $regex and $options',
        },
      ],
      [
        'unclosed group',
        { s: { $regex: '(' } },
        {
          code: 51091,
          codeName: 'Location51091',
          message: 'Regular expression is invalid: missing closing parenthesis',
        },
      ],
      [
        'unterminated class',
        { s: { $regex: '[' } },
        {
          code: 51091,
          codeName: 'Location51091',
          message: 'Regular expression is invalid: missing terminating ] for character class',
        },
      ],
      [
        'nothing to repeat',
        { s: { $regex: '*' } },
        {
          code: 51091,
          codeName: 'Location51091',
          message: 'Regular expression is invalid: quantifier does not follow a repeatable item',
        },
      ],
      [
        '$options without $regex',
        { s: { $options: 'i' } },
        { ...BAD_VALUE, message: '$options needs a $regex' },
      ],
    ]);
  });

  describe('$mod', () => {
    runCases([
      [
        'not an array',
        { a: { $mod: 1 } },
        { ...BAD_VALUE, message: 'malformed mod, needs to be an array' },
      ],
      [
        'one element',
        { a: { $mod: [1] } },
        { ...BAD_VALUE, message: 'malformed mod, not enough elements' },
      ],
      [
        'three elements',
        { a: { $mod: [1, 2, 3] } },
        { ...BAD_VALUE, message: 'malformed mod, too many elements' },
      ],
      [
        'string divisor',
        { a: { $mod: ['x', 1] } },
        { ...BAD_VALUE, message: 'malformed mod, divisor not a number' },
      ],
      [
        'NaN divisor',
        { a: { $mod: [NaN, 1] } },
        {
          ...BAD_VALUE,
          message:
            'malformed mod, divisor value is invalid :: caused by :: Unable to coerce NaN/Inf to integral type',
        },
      ],
      [
        'huge divisor',
        { a: { $mod: [1e20, 1] } },
        {
          ...BAD_VALUE,
          message:
            'malformed mod, divisor value is invalid :: caused by :: Out of bounds coercing to integral value',
        },
      ],
      ['zero divisor', { a: { $mod: [0.5, 1] } }, { ...BAD_VALUE, message: 'divisor cannot be 0' }],
      [
        'string remainder',
        { a: { $mod: [2, 'x'] } },
        { ...BAD_VALUE, message: 'malformed mod, remainder not a number' },
      ],
      [
        'infinite remainder',
        { a: { $mod: [2, -Infinity] } },
        {
          ...BAD_VALUE,
          message:
            'malformed mod, remainder value is invalid :: caused by :: Unable to coerce NaN/Inf to integral type',
        },
      ],
    ]);
  });

  describe('$geoWithin / $geoIntersects', () => {
    runCases([
      [
        'non-object $geoWithin',
        { loc: { $geoWithin: 1 } },
        { ...BAD_VALUE, message: 'geometry must be an object' },
      ],
      [
        'empty $geoWithin',
        { loc: { $geoWithin: {} } },
        { ...BAD_VALUE, message: "geo query doesn't have any geometry" },
      ],
      [
        'unknown $geoWithin specifier',
        { loc: { $geoWithin: { foo: 1 } } },
        { ...BAD_VALUE, message: 'unknown geo specifier: foo: 1' },
      ],
      [
        'multiple shapes',
        {
          loc: {
            $geoWithin: {
              $box: [
                [0, 0],
                [1, 1],
              ],
              foo: 1,
            },
          },
        },
        {
          ...BAD_VALUE,
          message:
            "$geoWithin doesn't accept multiple shapes $geoWithin: { $box: [ [ 0, 0 ], [ 1, 1 ] ], foo: 1 }",
        },
      ],
      [
        '$box with one point',
        { loc: { $geoWithin: { $box: [[0, 0]] } } },
        { ...BAD_VALUE, message: 'Point must be an array or object, instead got type missing' },
      ],
      [
        'negative $center radius',
        { loc: { $geoWithin: { $center: [[0, 0], -1] } } },
        { ...BAD_VALUE, message: 'Radius must be a non-negative number: -1' },
      ],
      [
        '$polygon with two points',
        {
          loc: {
            $geoWithin: {
              $polygon: [
                [0, 0],
                [1, 1],
              ],
            },
          },
        },
        { ...BAD_VALUE, message: 'Polygon must have at least 3 points, instead got 2 vertices' },
      ],
      [
        '$geoWithin a Point',
        { loc: { $geoWithin: { $geometry: { type: 'Point', coordinates: [0, 0] } } } },
        {
          ...BAD_VALUE,
          message:
            '$within not supported with provided geometry: { $geoWithin: { $geometry: { type: "Point", coordinates: [ 0, 0 ] } } }',
        },
      ],
      [
        'unclosed polygon loop',
        {
          loc: {
            $geoIntersects: {
              $geometry: {
                type: 'Polygon',
                coordinates: [
                  [
                    [0, 0],
                    [1, 1],
                  ],
                ],
              },
            },
          },
        },
        {
          ...BAD_VALUE,
          message:
            'Loop is not closed, first vertex does not equal last vertex: [ [ 0, 0 ], [ 1, 1 ] ]',
        },
      ],
      [
        'empty polygon',
        { loc: { $geoWithin: { $geometry: { type: 'Polygon', coordinates: [] } } } },
        { ...BAD_VALUE, message: 'Polygon has no loops.' },
      ],
      [
        'non-object $geoIntersects',
        { loc: { $geoIntersects: 1 } },
        { ...BAD_VALUE, message: 'geometry must be an object' },
      ],
      [
        '$geoIntersects without $geometry',
        { loc: { $geoIntersects: { foo: 1 } } },
        { ...BAD_VALUE, message: 'unknown geo specifier: foo: 1' },
      ],
      [
        '$geoIntersects with a legacy shape',
        {
          loc: {
            $geoIntersects: {
              $box: [
                [0, 0],
                [1, 1],
              ],
            },
          },
        },
        {
          ...BAD_VALUE,
          message:
            '$geoIntersect not supported with provided geometry: { $geoIntersects: { $box: [ [ 0, 0 ], [ 1, 1 ] ] } }',
        },
      ],
      [
        'unknown GeoJSON type',
        { loc: { $geoIntersects: { $geometry: { type: 'Foo', coordinates: [0, 0] } } } },
        { ...BAD_VALUE, message: 'unknown GeoJSON type: { type: "Foo", coordinates: [ 0, 0 ] }' },
      ],
      [
        'out-of-bounds point',
        { loc: { $geoIntersects: { $geometry: { type: 'Point', coordinates: [500, 0] } } } },
        { ...BAD_VALUE, message: 'Longitude/latitude is out of bounds, lng: 500 lat: 0' },
      ],
      [
        'non-numeric point',
        { loc: { $geoIntersects: { $geometry: { type: 'Point', coordinates: ['a', 0] } } } },
        {
          ...BAD_VALUE,
          message: 'Point must only contain numeric elements, instead got type string',
        },
      ],
      [
        'one-point LineString',
        { loc: { $geoIntersects: { $geometry: { type: 'LineString', coordinates: [[0, 0]] } } } },
        {
          ...BAD_VALUE,
          message:
            'GeoJSON LineString must have at least 2 vertices, instead got 1 vertices: [ [ 0, 0 ] ]',
        },
      ],
    ]);
  });

  describe('$jsonSchema', () => {
    runCases([
      [
        'unknown bsonType',
        { $jsonSchema: { bsonType: 'foo' } },
        { ...BAD_VALUE, message: 'Unknown type name alias: foo' },
      ],
      [
        'unknown type',
        { $jsonSchema: { type: 'foo' } },
        { ...BAD_VALUE, message: 'Unknown type name alias: foo' },
      ],
      [
        'BSON alias as JSON type',
        { $jsonSchema: { type: 'int' } },
        { ...BAD_VALUE, message: 'Unknown type name alias: int' },
      ],
      [
        "type 'integer'",
        { $jsonSchema: { properties: { a: { type: 'integer' } } } },
        { ...FAILED_TO_PARSE, message: "$jsonSchema type 'integer' is not currently supported." },
      ],
      [
        'non-string bsonType',
        { $jsonSchema: { bsonType: 1 } },
        {
          ...TYPE_MISMATCH,
          message: "$jsonSchema keyword 'bsonType' must be either a string or an array of strings",
        },
      ],
      [
        'empty required',
        { $jsonSchema: { required: [] } },
        { ...FAILED_TO_PARSE, message: "$jsonSchema keyword 'required' cannot be an empty array" },
      ],
      [
        'non-array required',
        { $jsonSchema: { required: 'a' } },
        {
          ...TYPE_MISMATCH,
          message:
            "$jsonSchema keyword 'required' must be an array, but found an element of type string",
        },
      ],
      [
        'both type and bsonType',
        { $jsonSchema: { type: 'object', bsonType: 'object' } },
        {
          ...FAILED_TO_PARSE,
          message: "Cannot specify both $jsonSchema keywords 'type' and 'bsonType'",
        },
      ],
    ]);
  });

  describe('$near argument (with a 2dsphere index)', () => {
    let geo: TestCollection<Document>;
    before(async () => {
      geo = client.db(dbName).collection('query_errors_near');
      await geo.insertOne({ loc: [0, 0] });
      await geo.createIndex({ loc: '2dsphere' });
    });

    it('rejects an argument with an unknown field', async () => {
      await assertServerError(() => geo.find({ loc: { $near: { foo: 1 } } }).toArray(), {
        ...BAD_VALUE,
        message: 'invalid argument in geo near query: foo',
      });
    });

    it('rejects a non-numeric legacy point', async () => {
      await assertServerError(() => geo.find({ loc: { $near: ['a', 'b'] } }).toArray(), {
        ...BAD_VALUE,
        message: 'invalid argument in geo near query: 0',
      });
    });

    it('rejects an argument without $geometry', async () => {
      await assertServerError(() => geo.find({ loc: { $near: { $geometry: 5 } } }).toArray(), {
        ...BAD_VALUE,
        message: '$geometry is required for geo near query',
      });
    });
  });

  describe('find cursor', () => {
    it('rejects a negative skip', async () => {
      await assertServerError(() => coll.find({}).skip(-1).toArray(), {
        ...BAD_VALUE,
        message: "BSON field 'skip' value must be >= 0, actual value '-1'",
      });
    });

    it('rejects a negative skip option', async () => {
      await assertServerError(() => coll.find({}, { skip: -5 }).toArray(), {
        ...BAD_VALUE,
        message: "BSON field 'skip' value must be >= 0, actual value '-5'",
      });
    });

    it('rejects an exclusion in an inclusion projection', async () => {
      await assertServerError(() => coll.find({}, { projection: { a: 1, s: 0 } }).toArray(), {
        code: 31254,
        codeName: 'Location31254',
        message: 'Cannot do exclusion on field s in inclusion projection',
      });
    });

    it('rejects an inclusion in an exclusion projection', async () => {
      await assertServerError(() => coll.find({}, { projection: { s: 0, a: 1 } }).toArray(), {
        code: 31253,
        codeName: 'Location31253',
        message: 'Cannot do inclusion on field a in exclusion projection',
      });
    });

    it('rejects a mixed projection on an empty result', async () => {
      await assertServerError(
        () => coll.find({ a: 'no match' }, { projection: { a: 1, s: 0 } }).toArray(),
        {
          code: 31254,
          codeName: 'Location31254',
          message: 'Cannot do exclusion on field s in inclusion projection',
        }
      );
    });

    it('rejects a hint for a missing index', async () => {
      await assertServerError(() => coll.find({}).hint('nope_1').toArray(), {
        ...BAD_VALUE,
        message:
          `error processing query: ns=${dbName}.query_errorsTree: $and\nSort: {}\nProj: {}\n` +
          ' planner returned error :: caused by :: hint provided does not correspond to an existing index',
      });
    });

    it('rejects a hint for a missing index (filter, skip, limit)', async () => {
      await assertServerError(
        () =>
          coll
            .find({ a: { $gt: 5 }, s: 'x' })
            .skip(2)
            .limit(3)
            .hint({ nope: 1 })
            .toArray(),
        {
          ...BAD_VALUE,
          message:
            `error processing query: ns=${dbName}.query_errors limit=3 skip=2Tree: $and\n` +
            '    s $eq "x"\n    a $gt 5\nSort: {}\nProj: {}\n' +
            ' planner returned error :: caused by :: hint provided does not correspond to an existing index',
        }
      );
    });

    it('rejects $near without a geo index', async () => {
      await assertServerError(() => coll.find({ loc: { $near: [0, 0] } }).toArray(), {
        code: 291,
        codeName: 'NoQueryExecutionPlans',
        message:
          `error processing query: ns=${dbName}.query_errorsTree: GEONEAR  field=loc maxdist=1.79769e+308 isNearSphere=0\n` +
          'Sort: {}\nProj: {}\n planner returned error :: caused by :: unable to find index for $geoNear query',
      });
    });

    it('rejects $nearSphere without a geo index', async () => {
      await assertServerError(
        () =>
          coll
            .find(
              { a: 5, loc: { $nearSphere: [0, 0], $maxDistance: 0.1 } },
              { projection: { a: 1 } }
            )
            .toArray(),
        {
          code: 291,
          codeName: 'NoQueryExecutionPlans',
          message:
            `error processing query: ns=${dbName}.query_errorsTree: $and\n    a $eq 5\n` +
            '    GEONEAR  field=loc maxdist=0.1 isNearSphere=1\n' +
            'Sort: {}\nProj: { a: 1 }\n planner returned error :: caused by :: unable to find index for $geoNear query',
        }
      );
    });
  });

  describe('$geoNear stage', () => {
    it('rejects $geoNear without a geo index', async () => {
      const plain = client.db(dbName).collection('query_errors_geonear');
      await plain.insertOne({ loc: [0, 0] });
      await assertServerError(
        () => plain.aggregate([{ $geoNear: { near: [0, 0], distanceField: 'd' } }]).toArray(),
        {
          code: 27,
          codeName: 'IndexNotFound',
          message: '$geoNear requires a 2d or 2dsphere index, but none were found',
        }
      );
    });
  });
});
