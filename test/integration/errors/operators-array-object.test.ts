/**
 * MAN-13 error audit: array, object and logical expression operators.
 *
 * Every expected error below was taken from a real mongod 8.2. Operands are
 * field paths so the server evaluates them per document (constant operands
 * are folded at optimize time and get a "Failed to optimize pipeline"
 * prefix instead).
 *
 * The server wraps the operator's own message in a stage/command prefix:
 * - runtime errors: "Executor error during aggregate command on namespace:
 *   <db>.<coll> :: caused by :: <message>"
 * - parse errors: "Invalid $project :: caused by :: <message>"
 * The full prefixed text is required in both modes; MangoDB applies the
 * prefix centrally (src/aggregation/stage-errors.ts).
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { assertServerError } from './assert-server-error.ts';

const COLL = 'aoc_errors';

function escapeRegExp(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

describe(`Array/object operator errors (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let col: TestCollection;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    col = client.db(dbName).collection(COLL);
    await col.insertOne({
      s: 'str',
      n: 5,
      neg: -1,
      f: 1.5,
      z: 0,
      big: 1e20,
      nul: null,
      arr: [1, 2, 3],
      o: { a: 1 },
      nest: { a: 'x', b: [1, { c: null }], t: true },
      dt: new Date('2020-01-01T00:00:00Z'),
      pairs3: [[1, 2, 3]],
      intKey: [[1, 2]],
      kvOneKey: [{ k: 'a' }],
      kvWrongKeys: [{ a: 'a', b: 1 }],
      kvIntKey: [{ k: 1, v: 2 }],
      scalars: [5],
      beyondInt32: 1099511627776,
      nullElem: [null],
      arrThenObj: [['a', 1], { k: 'b', v: 2 }],
      objThenArr: [{ k: 'b', v: 2 }, ['a', 1]],
      nulByte: [['a\u0000b', 1]],
      kvNulByte: [{ k: 'a\u0000b', v: 1 }],
    });
  });

  after(async () => {
    await cleanup();
  });

  function expected(prefix: string, message: string): RegExp {
    const p = escapeRegExp(prefix);
    const m = escapeRegExp(message);
    return new RegExp(`^${p}${m}$`);
  }

  /** Error raised while evaluating a document. */
  async function runtime(expr: unknown, code: number, message: string): Promise<void> {
    await assertServerError(() => col.aggregate([{ $project: { _id: 0, r: expr } }]).toArray(), {
      code,
      codeName: `Location${code}`,
      message: expected(
        `Executor error during aggregate command on namespace: ${dbName}.${COLL} :: caused by :: `,
        message
      ),
    });
  }

  /** Error raised while parsing the expression ($project stage). */
  async function parse(expr: unknown, code: number, message: string): Promise<void> {
    await assertServerError(() => col.aggregate([{ $project: { _id: 0, r: expr } }]).toArray(), {
      code,
      codeName: `Location${code}`,
      message: expected('Invalid $project :: caused by :: ', message),
    });
  }

  describe('$size / $arrayElemAt / $first / $last', () => {
    it('$size of a non-array', () =>
      runtime(
        { $size: '$s' },
        17124,
        'The argument to $size must be an array, but was of type: string'
      ));
    it('$size of a missing field', () =>
      runtime(
        { $size: '$missing' },
        17124,
        'The argument to $size must be an array, but was of type: missing'
      ));
    it('$arrayElemAt on a non-array', () =>
      runtime(
        { $arrayElemAt: ['$s', 0] },
        28689,
        "$arrayElemAt's first argument must be an array, but is string"
      ));
    it('$arrayElemAt on an integer outside int32 names the type double', () =>
      runtime(
        { $arrayElemAt: ['$beyondInt32', 0] },
        28689,
        "$arrayElemAt's first argument must be an array, but is double"
      ));
    it('$arrayElemAt with a non-numeric index', () =>
      runtime(
        { $arrayElemAt: ['$arr', '$s'] },
        28690,
        "$arrayElemAt's second argument must be a numeric value, but is string"
      ));
    it('$arrayElemAt with a fractional index', () =>
      runtime(
        { $arrayElemAt: ['$arr', '$f'] },
        28691,
        "$arrayElemAt's second argument must be representable as a 32-bit integer: 1.5"
      ));
    it('$arrayElemAt with an out-of-range index', () =>
      runtime(
        { $arrayElemAt: ['$arr', '$big'] },
        28691,
        "$arrayElemAt's second argument must be representable as a 32-bit integer: 1e+20"
      ));
    it('$first of a non-array', () =>
      runtime({ $first: '$s' }, 28689, "$first's argument must be an array, but is string"));
    it('$last of a non-array', () =>
      runtime({ $last: '$s' }, 28689, "$last's argument must be an array, but is string"));
  });

  describe('$slice', () => {
    it('non-array input', () =>
      runtime(
        { $slice: ['$s', 1] },
        28724,
        'First argument to $slice must be an array, but is of type: string'
      ));
    it('non-numeric second argument', () =>
      runtime(
        { $slice: ['$arr', '$s'] },
        28725,
        'Second argument to $slice must be a numeric value, but is of type: string'
      ));
    it('fractional second argument', () =>
      runtime(
        { $slice: ['$arr', '$f'] },
        28726,
        "Second argument to $slice can't be represented as a 32-bit integer: 1.5"
      ));
    it('non-numeric third argument', () =>
      runtime(
        { $slice: ['$arr', 0, '$s'] },
        28727,
        'Third argument to $slice must be numeric, but is of type: string'
      ));
    it('fractional third argument', () =>
      runtime(
        { $slice: ['$arr', 0, '$f'] },
        28728,
        "Third argument to $slice can't be represented as a 32-bit integer: 1.5"
      ));
    it('negative third argument', () =>
      runtime(
        { $slice: ['$arr', 0, '$neg'] },
        28729,
        'Third argument to $slice must be positive: -1'
      ));
    it('zero third argument', () =>
      runtime(
        { $slice: ['$arr', 0, '$z'] },
        28729,
        'Third argument to $slice must be positive: 0'
      ));
  });

  describe('$concatArrays / $filter / $map / $reduce / $in', () => {
    it('$concatArrays with a non-array', () =>
      runtime(
        { $concatArrays: ['$arr', '$s'] },
        28664,
        '$concatArrays only supports arrays, not string'
      ));
    it('$filter of a non-array', () =>
      runtime(
        { $filter: { input: '$s', cond: true } },
        28651,
        'input to $filter must be an array not string'
      ));
    it('$map of a non-array', () =>
      runtime(
        { $map: { input: '$s', in: 1 } },
        16883,
        'input to $map must be an array not string'
      ));
    it('$reduce of a string', () =>
      runtime(
        { $reduce: { input: '$s', initialValue: 0, in: 1 } },
        40080,
        `$reduce requires that 'input' be an array, found: "str"`
      ));
    it('$reduce of a document', () =>
      runtime(
        { $reduce: { input: '$nest', initialValue: 0, in: 1 } },
        40080,
        `$reduce requires that 'input' be an array, found: {a: "x", b: [1, {c: null}], t: true}`
      ));
    it('$reduce of a double', () =>
      runtime(
        { $reduce: { input: '$big', initialValue: 0, in: 1 } },
        40080,
        "$reduce requires that 'input' be an array, found: 1e+20"
      ));
    it('$in with a non-array', () =>
      runtime(
        { $in: [1, '$s'] },
        40081,
        '$in requires an array as a second argument, found: string'
      ));
    it('$in with a null', () =>
      runtime(
        { $in: [1, '$nul'] },
        40081,
        '$in requires an array as a second argument, found: null'
      ));
  });

  describe('$indexOfArray', () => {
    it('non-array input', () =>
      runtime(
        { $indexOfArray: ['$s', 1] },
        40090,
        '$indexOfArray requires an array as a first argument, found: string'
      ));
    it('non-integral starting index', () =>
      runtime(
        { $indexOfArray: ['$arr', 1, '$f'] },
        9711600,
        '$indexOfArrayrequires an integral starting index, found a value of type: double, with value: 1.5'
      ));
    it('string starting index', () =>
      runtime(
        { $indexOfArray: ['$arr', 1, '$s'] },
        9711600,
        '$indexOfArrayrequires an integral starting index, found a value of type: string, with value: "str"'
      ));
    it('null starting index', () =>
      runtime(
        { $indexOfArray: ['$arr', 1, '$nul'] },
        9711600,
        '$indexOfArrayrequires an integral starting index, found a value of type: null, with value: null'
      ));
    it('negative starting index', () =>
      runtime(
        { $indexOfArray: ['$arr', 1, '$neg'] },
        9711601,
        '$indexOfArray requires a nonnegative starting index, found: -1'
      ));
    it('non-integral ending index', () =>
      runtime(
        { $indexOfArray: ['$arr', 1, 0, '$f'] },
        9711600,
        '$indexOfArrayrequires an integral ending index, found a value of type: double, with value: 1.5'
      ));
    it('negative ending index', () =>
      runtime(
        { $indexOfArray: ['$arr', 1, 0, '$neg'] },
        9711601,
        '$indexOfArray requires a nonnegative ending index, found: -1'
      ));
  });

  describe('$range', () => {
    it('non-numeric start', () =>
      runtime(
        { $range: ['$s', 5] },
        34443,
        '$range requires a numeric starting value, found value of type: string'
      ));
    it('fractional start', () =>
      runtime(
        { $range: ['$f', 5] },
        34444,
        '$range requires a starting value that can be represented as a 32-bit integer, found value: 1.5'
      ));
    it('null end', () =>
      runtime(
        { $range: [0, '$nul'] },
        34445,
        '$range requires a numeric ending value, found value of type: null'
      ));
    it('out-of-range end', () =>
      runtime(
        { $range: [0, '$big'] },
        34446,
        '$range requires an ending value that can be represented as a 32-bit integer, found value: 1e+20'
      ));
    it('non-numeric step', () =>
      runtime(
        { $range: [0, 5, '$s'] },
        34447,
        '$range requires a numeric step value, found value of type:string'
      ));
    it('fractional step', () =>
      runtime(
        { $range: [0, 5, '$f'] },
        34448,
        '$range requires a step value that can be represented as a 32-bit integer, found value: 1.5'
      ));
    it('zero step', () =>
      runtime({ $range: [0, 5, '$z'] }, 34449, '$range requires a non-zero step value'));
  });

  describe('$reverseArray / $sortArray / $zip', () => {
    it('$reverseArray of a non-array', () =>
      runtime(
        { $reverseArray: '$s' },
        34435,
        'The argument to $reverseArray must be an array, but was of type: string'
      ));
    it('$sortArray of a non-array', () =>
      runtime(
        { $sortArray: { input: '$s', sortBy: 1 } },
        2942504,
        'The input argument to $sortArray must be an array, but was of type: string'
      ));
    it('$zip with a non-array input', () =>
      runtime(
        { $zip: { inputs: ['$arr', '$s'] } },
        34468,
        '$zip found a non-array expression in input: "str"'
      ));
    it('$zip with a document input', () =>
      runtime(
        { $zip: { inputs: ['$arr', '$o'] } },
        34468,
        '$zip found a non-array expression in input: {a: 1}'
      ));
  });

  describe('$arrayToObject / $objectToArray', () => {
    it('non-array input', () =>
      runtime(
        { $arrayToObject: '$s' },
        40386,
        '$arrayToObject requires an array input, found: string'
      ));
    it('pair of the wrong size', () =>
      runtime(
        { $arrayToObject: '$pairs3' },
        40397,
        '$arrayToObject requires an array of size 2 arrays,found array of size: 3'
      ));
    it('pair with a non-string key', () =>
      runtime(
        { $arrayToObject: '$intKey' },
        40395,
        '$arrayToObject requires an array of key-value pairs, where the key must be of type string. Found key type: int'
      ));
    it('pair key with a null byte', () =>
      runtime(
        { $arrayToObject: '$nulByte' },
        4940400,
        'Key field cannot contain an embedded null byte'
      ));
    it('k/v document with the wrong number of fields', () =>
      runtime(
        { $arrayToObject: '$kvOneKey' },
        40392,
        "$arrayToObject requires an object keys of 'k' and 'v'. Found incorrect number of keys:1"
      ));
    it('k/v document without k and v', () =>
      runtime(
        { $arrayToObject: '$kvWrongKeys' },
        40393,
        `$arrayToObject requires an object with keys 'k' and 'v'. Missing either or both keys from: {a: "a", b: 1}`
      ));
    it('k/v document with a non-string k', () =>
      runtime(
        { $arrayToObject: '$kvIntKey' },
        40394,
        "$arrayToObject requires an object with keys 'k' and 'v', where the value of 'k' must be of type string. Found type: int"
      ));
    it('k/v key with a null byte', () =>
      runtime(
        { $arrayToObject: '$kvNulByte' },
        4940401,
        'Key field cannot contain an embedded null byte'
      ));
    it('scalar elements', () =>
      runtime(
        { $arrayToObject: '$scalars' },
        40398,
        'Unrecognised input type format for $arrayToObject: int'
      ));
    it('null elements', () =>
      runtime(
        { $arrayToObject: '$nullElem' },
        40398,
        'Unrecognised input type format for $arrayToObject: null'
      ));
    it('arrays then a document', () =>
      runtime(
        { $arrayToObject: '$arrThenObj' },
        40396,
        '$arrayToObject requires a consistent input format. Elements mustall be arrays or all be objects. Array was detected, now found: object'
      ));
    it('documents then an array', () =>
      runtime(
        { $arrayToObject: '$objThenArr' },
        40391,
        '$arrayToObject requires a consistent input format. Elements mustall be arrays or all be objects. Object was detected, now found: array'
      ));
    it('$objectToArray of a string', () =>
      runtime(
        { $objectToArray: '$s' },
        40390,
        '$objectToArray requires a document input, found: string'
      ));
    it('$objectToArray of an array', () =>
      runtime(
        { $objectToArray: '$arr' },
        40390,
        '$objectToArray requires a document input, found: array'
      ));
    it('$objectToArray of a date', () =>
      runtime(
        { $objectToArray: '$dt' },
        40390,
        '$objectToArray requires a document input, found: date'
      ));
  });

  describe('set operators', () => {
    it('$setUnion with a non-array', () =>
      runtime(
        { $setUnion: ['$arr', '$s'] },
        17043,
        'All operands of $setUnion must be arrays. One argument is of type: string'
      ));
    it('$setIntersection with a non-array', () =>
      runtime(
        { $setIntersection: ['$arr', '$s'] },
        17047,
        'All operands of $setIntersection must be arrays. One argument is of type: string'
      ));
    it('$setDifference with one argument', () =>
      parse(
        { $setDifference: ['$arr'] },
        16020,
        'Expression $setDifference takes exactly 2 arguments. 1 were passed in.'
      ));
    it('$setDifference with a bare operand', () =>
      parse(
        { $setDifference: '$arr' },
        16020,
        'Expression $setDifference takes exactly 2 arguments. 1 were passed in.'
      ));
    it('$setDifference with a non-array first operand', () =>
      runtime(
        { $setDifference: ['$s', '$arr'] },
        17048,
        'both operands of $setDifference must be arrays. First argument is of type: string'
      ));
    it('$setDifference with a non-array second operand', () =>
      runtime(
        { $setDifference: ['$arr', '$s'] },
        17049,
        'both operands of $setDifference must be arrays. Second argument is of type: string'
      ));
    it('$setEquals with one argument', () =>
      parse({ $setEquals: ['$arr'] }, 17045, '$setEquals needs at least two arguments had: 1'));
    it('$setEquals with a null operand', () =>
      runtime(
        { $setEquals: ['$arr', '$nul'] },
        17044,
        'All operands of $setEquals must be arrays. 2-th argument is of type: null'
      ));
    it('$setEquals with a missing operand', () =>
      runtime(
        { $setEquals: ['$arr', '$missing'] },
        17044,
        'All operands of $setEquals must be arrays. 2-th argument is of type: missing'
      ));
    it('$setIsSubset with one argument', () =>
      parse(
        { $setIsSubset: ['$arr'] },
        16020,
        'Expression $setIsSubset takes exactly 2 arguments. 1 were passed in.'
      ));
    it('$setIsSubset with a null first operand', () =>
      runtime(
        { $setIsSubset: ['$nul', '$arr'] },
        17046,
        'both operands of $setIsSubset must be arrays. First argument is of type: null'
      ));
    it('$setIsSubset with a non-array second operand', () =>
      runtime(
        { $setIsSubset: ['$arr', '$s'] },
        17042,
        'both operands of $setIsSubset must be arrays. Second argument is of type: string'
      ));
    it('$allElementsTrue with two arguments', () =>
      parse(
        { $allElementsTrue: ['$arr', '$arr'] },
        16020,
        'Expression $allElementsTrue takes exactly 1 arguments. 2 were passed in.'
      ));
    it('$allElementsTrue of a non-array', () =>
      runtime(
        { $allElementsTrue: ['$s'] },
        17040,
        "$allElementsTrue's argument must be an array, but is string"
      ));
    it('$anyElementTrue with two arguments', () =>
      parse(
        { $anyElementTrue: ['$arr', '$arr'] },
        16020,
        'Expression $anyElementTrue takes exactly 1 arguments. 2 were passed in.'
      ));
    it('$anyElementTrue of null', () =>
      runtime(
        { $anyElementTrue: ['$nul'] },
        17041,
        "$anyElementTrue's argument must be an array, but is null"
      ));
  });

  describe('$firstN / $lastN / $minN / $maxN', () => {
    it('$firstN with a non-object spec', () =>
      parse(
        { $firstN: '$arr' },
        5787801,
        'specification must be an object; found $firstN: "$arr"'
      ));
    it('$maxN with a non-object spec', () =>
      parse({ $maxN: '$arr' }, 5787900, 'specification must be an object; found $maxN: "$arr"'));
    it('unknown argument', () =>
      parse(
        { $lastN: { n: 1, input: '$arr', x: 1 } },
        5787901,
        "Unknown argument for 'n' operator: x"
      ));
    it('missing n', () => parse({ $minN: { input: '$arr' } }, 5787906, "Missing value for 'n'"));
    it('missing input', () => parse({ $firstN: { n: 1 } }, 5787907, "Missing value for 'input'"));
    it('string n', () =>
      runtime(
        { $firstN: { n: '$s', input: '$arr' } },
        5787902,
        `Value for 'n' must be of integral type, but found "str"`
      ));
    it('null n', () =>
      runtime(
        { $lastN: { n: '$nul', input: '$arr' } },
        5787902,
        "Value for 'n' must be of integral type, but found null"
      ));
    it('fractional n', () =>
      runtime(
        { $minN: { n: '$f', input: '$arr' } },
        5787903,
        "Value for 'n' must be of integral type, but found 1.5"
      ));
    it('n out of long range', () =>
      runtime(
        { $maxN: { n: '$big', input: '$arr' } },
        31109,
        "Can't coerce out of range value 1e+20 to long"
      ));
    it('negative n', () =>
      runtime(
        { $firstN: { n: '$neg', input: '$arr' } },
        5787908,
        "'n' must be greater than 0, found -1"
      ));
    it('zero n', () =>
      runtime(
        { $maxN: { n: '$z', input: '$arr' } },
        5787908,
        "'n' must be greater than 0, found 0"
      ));
    it('non-array input', () =>
      runtime({ $lastN: { n: 1, input: '$s' } }, 5788200, 'Input must be an array'));
    it('null input', () =>
      runtime({ $minN: { n: 1, input: '$nul' } }, 5788200, 'Input must be an array'));
  });

  describe('$getField', () => {
    it('missing field', () =>
      parse({ $getField: { input: '$o' } }, 3041702, "$getField requires 'field' to be specified"));
    it('unknown argument', () =>
      parse(
        { $getField: { field: 'a', input: '$o', x: 1 } },
        3041701,
        '$getField found an unknown argument: x'
      ));
    it('field evaluating to an int', () =>
      runtime(
        { $getField: { field: '$n', input: '$o' } },
        3041704,
        "$getField requires 'field' to evaluate to type String, but got int"
      ));
    it('field evaluating to missing', () =>
      runtime(
        { $getField: { field: '$missing', input: '$o' } },
        3041704,
        "$getField requires 'field' to evaluate to type String, but got missing"
      ));
    it('short form field path', () =>
      runtime(
        { $getField: '$n' },
        3041704,
        "$getField requires 'field' to evaluate to type String, but got int"
      ));
  });

  describe('$setField', () => {
    it('non-object argument', () =>
      parse({ $setField: 'a' }, 4161100, '$setField only supports an object as its argument'));
    it('unknown argument', () =>
      parse(
        { $setField: { field: 'a', input: '$o', value: 1, x: 1 } },
        4161101,
        '$setField found an unknown argument: x'
      ));
    it('missing field', () =>
      parse(
        { $setField: { input: '$o', value: 1 } },
        4161102,
        "$setField requires 'field' to be specified"
      ));
    it('missing input', () =>
      parse(
        { $setField: { field: 'a', value: 1 } },
        4161109,
        "$setField requires 'input' to be specified"
      ));
    it('missing value', () =>
      parse(
        { $setField: { field: 'a', input: '$o' } },
        4161103,
        "$setField requires 'value' to be specified"
      ));
    it('non-constant field', () =>
      parse(
        { $setField: { field: { $concat: ['$s', 'b'] }, input: '$o', value: 1 } },
        4161106,
        "$setField requires 'field' to evaluate to a constant, but got a non-constant argument"
      ));
    it('non-string field', () =>
      parse(
        { $setField: { field: 5, input: '$o', value: 1 } },
        4161107,
        "$setField requires 'field' to evaluate to type String, but got int"
      ));
    it('field path as field', () =>
      parse(
        { $setField: { field: '$a.b', input: '$o', value: 1 } },
        4161108,
        "'$CURRENT.a.b' is a field path reference which is not allowed in this context. Did you mean {$literal: '$CURRENT.a.b'}?"
      ));
    it('non-document input', () =>
      runtime(
        { $setField: { field: 'a', input: '$s', value: 1 } },
        4161105,
        "$setField requires 'input' to evaluate to type Object"
      ));
  });

  describe('operands the server accepts without error', () => {
    async function project(expr: unknown): Promise<unknown> {
      const [row] = await col.aggregate([{ $project: { _id: 0, r: expr } }]).toArray();
      return (row as { r?: unknown }).r;
    }
    it('$and / $or with a non-array operand', async () => {
      assert.strictEqual(await project({ $and: '$s' }), true);
      assert.strictEqual(await project({ $or: '$z' }), false);
    });
    it('$getField with a non-document input yields missing', async () => {
      assert.strictEqual(await project({ $getField: { field: 'a', input: '$s' } }), undefined);
      assert.strictEqual(await project({ $getField: { field: 'a', input: '$arr' } }), undefined);
    });
    it('$setField with a $literal field', async () => {
      assert.deepStrictEqual(
        await project({ $setField: { field: { $literal: '$x' }, input: '$o', value: 1 } }),
        { a: 1, $x: 1 }
      );
    });
    it('$allElementsTrue with a bare operand', async () => {
      assert.strictEqual(await project({ $allElementsTrue: '$arr' }), true);
    });
    it('null operands short-circuit to null', async () => {
      assert.strictEqual(await project({ $arrayElemAt: ['$arr', '$nul'] }), null);
      assert.strictEqual(await project({ $slice: ['$arr', 0, '$nul'] }), null);
      assert.strictEqual(await project({ $setDifference: ['$s', '$nul'] }), null);
      assert.strictEqual(await project({ $setUnion: ['$nul', '$s'] }), null);
    });
  });

  describe('$mergeObjects', () => {
    it('string operand', () =>
      runtime(
        { $mergeObjects: ['$o', '$s'] },
        40400,
        '$mergeObjects requires object inputs, but input "str" is of type string'
      ));
    it('array operand', () =>
      runtime(
        { $mergeObjects: ['$o', '$arr'] },
        40400,
        '$mergeObjects requires object inputs, but input [1, 2, 3] is of type array'
      ));
    it('date operand', () =>
      runtime(
        { $mergeObjects: '$dt' },
        40400,
        '$mergeObjects requires object inputs, but input 2020-01-01T00:00:00.000Z is of type date'
      ));
  });
});
