/**
 * Three things MongoDB 8.3 does that 8.2 did not (MAN-70, the move to 8.3). Dual-target; every
 * expected value was read from mongod 8.3.18.
 *
 * - `$split` takes a regular expression as its separator: the text before each match, then the
 *   match's capture groups, then the rest. An empty match splits too.
 * - `$replaceOne` and `$replaceAll` take a regular expression as `find`; the replacement is
 *   literal (`$1` is not a back-reference) and `$replaceAll` replaces an empty match too.
 * - `$toString` and `$convert` to 'string' turn an object or an array into JSON text.
 *
 * Not matched: the text of a PCRE error (a regex that does not compile is 51111 on both, with
 * different wording), and a stored `undefined`, which MangoDB drops where the driver sends null.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { ownBson } from '../bson/bson-helpers.ts';

describe(`$split, $replaceOne and $replaceAll with a regex, and object to string (${getTestModeName()})`, () => {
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

  /** Evaluate `expr` over one document and return its value, or the error code and message. */
  async function evaluate(
    expr: unknown,
    doc: Record<string, unknown> = {}
  ): Promise<{ value?: unknown; error?: { code?: number; message: string } }> {
    const coll = client.db(dbName).collection(`regex_json_${counter++}`);
    await coll.insertOne({ _id: 1, ...doc });
    try {
      const out = await coll.aggregate([{ $project: { _id: 0, r: expr } }]).toArray();
      return { value: (out[0] as { r: unknown }).r };
    } catch (err) {
      const e = err as { code?: number; message: string };
      return { error: { code: e.code, message: e.message } };
    }
  }

  const lit = (v: unknown) => ({ $literal: v });

  describe('$split with a regular expression', () => {
    const ROWS: Array<[string, unknown, unknown, string[]]> = [
      ['one digit', 'a1b22c', /\d/, ['a', 'b', '', 'c']],
      ['a run of digits (BSONRegExp)', 'a1b22c', new ownBson.BSONRegExp('\\d+'), ['a', 'b', 'c']],
      ['capture groups follow the piece', 'a1b2c', /(\d)/, ['a', '1', 'b', '2', 'c']],
      ['an empty match splits everywhere', 'abc', /x*/, ['', 'a', 'b', 'c', '']],
      ['a match at the start and the end', '1a2', /\d/, ['', 'a', '']],
      ['no match', 'abc', /\d/, ['abc']],
      ['the i flag', 'aXbxc', /x/i, ['a', 'b', 'c']],
      ['the m flag and ^', 'ab\nab', /^a/m, ['', 'b\n', 'b']],
      ['a capture group that did not take part', 'a1b', /(x)?\d/, ['a', '', 'b']],
    ];
    for (const [name, input, re, expected] of ROWS) {
      it(name, async () => {
        const { value, error } = await evaluate({ $split: [input, lit(re)] });
        assert.strictEqual(error, undefined, error?.message);
        assert.deepStrictEqual(value, expected);
      });
    }

    it('a regex held in a field', async () => {
      const { value } = await evaluate({ $split: ['$s', '$re'] }, { s: 'a1b', re: /\d/ });
      assert.deepStrictEqual(value, ['a', 'b']);
    });

    it('null input or null separator is null', async () => {
      assert.strictEqual((await evaluate({ $split: [null, lit(/a/)] })).value, null);
      assert.strictEqual((await evaluate({ $split: ['a1', null] })).value, null);
    });

    it('a string separator is still a literal (a dot is not a wildcard)', async () => {
      assert.deepStrictEqual((await evaluate({ $split: ['a.b', '.'] })).value, ['a', 'b']);
    });
  });

  describe('$replaceOne and $replaceAll with a regular expression', () => {
    const ROWS: Array<[string, 'one' | 'all', string, unknown, string, string | null]> = [
      ['one: the first digit', 'one', 'a1b2', /\d/, '-', 'a-b2'],
      ['one: the replacement is literal', 'one', 'a1b2', /(\d)/, '<$1>', 'a<$1>b2'],
      ['one: no match leaves the input', 'one', 'abc', /z/, '-', 'abc'],
      ['one: & is not special', 'one', 'abc', /b/, '<$&$1>', 'a<$&$1>c'],
      ['all: every run of digits', 'all', 'a1b22', /\d+/, '-', 'a-b-'],
      ['all: an empty match is replaced too', 'all', 'abc', /x*/, '-', '-a-b-c-'],
      ['all: the i flag', 'all', 'aAbB', /a/i, '_', '__bB'],
      ['all: a BSONRegExp', 'all', 'a-b', new ownBson.BSONRegExp('-'), '+', 'a+b'],
      ['one: a null replacement is null', 'one', 'abc', /a/, null as never, null],
    ];
    for (const [name, which, input, re, replacement, expected] of ROWS) {
      it(name, async () => {
        const op = which === 'one' ? '$replaceOne' : '$replaceAll';
        const { value, error } = await evaluate({ [op]: { input, find: lit(re), replacement } });
        assert.strictEqual(error, undefined, error?.message);
        assert.strictEqual(value, expected);
      });
    }

    it('a plain string find gets the same literal replacement', async () => {
      for (const op of ['$replaceOne', '$replaceAll'] as const) {
        const { value, error } = await evaluate({
          [op]: { input: 'a-b-', find: '-', replacement: '<$&$1>' },
        });
        assert.strictEqual(error, undefined, error?.message);
        assert.strictEqual(value, op === '$replaceOne' ? 'a<$&$1>b-' : 'a<$&$1>b<$&$1>');
      }
    });

    it('a null input is null', async () => {
      const { value } = await evaluate({
        $replaceOne: { input: null, find: lit(/a/), replacement: '-' },
      });
      assert.strictEqual(value, null);
    });

    it('a regex held in a field', async () => {
      const { value } = await evaluate(
        { $replaceAll: { input: 'a1', find: '$re', replacement: '-' } },
        { re: /\d/ }
      );
      assert.strictEqual(value, 'a-');
    });

    it("'find' of another type is 10503903, naming both types", async () => {
      for (const op of ['$replaceOne', '$replaceAll']) {
        const { error } = await evaluate({ [op]: { input: 'a', find: 5, replacement: 'b' } });
        assert.strictEqual(error?.code, 10503903);
        assert.match(
          error?.message ?? '',
          new RegExp(
            `${op.replace('$', '\\$')} requires that 'find' be a string or regular expression, found: 5$`
          )
        );
      }
    });
  });

  describe('$toString and $convert of an object or an array', () => {
    const { Int32, Double, Long, Decimal128, ObjectId, Timestamp, MinKey, MaxKey, Binary } =
      ownBson;
    const ROWS: Array<[string, unknown, string]> = [
      ['scalars', { a: 1, b: 'x', c: true, d: null }, '{"a":1,"b":"x","c":true,"d":null}'],
      ['nesting', { a: { b: [1, { c: 2 }] } }, '{"a":{"b":[1,{"c":2}]}}'],
      ['empty containers', { a: {}, b: [] }, '{"a":{},"b":[]}'],
      ['arrays of arrays', { a: [[1, 2], [3]] }, '{"a":[[1,2],[3]]}'],
      [
        'doubles: shortest digits, e+16 and e-05 forms',
        { a: 1.0, b: 1.5, c: 0.1 + 0.2, d: 1e15, e: 1e16, f: 1e21, g: 1e-5, h: 1e-7, i: 5e-324 },
        '{"a":1,"b":1.5,"c":0.30000000000000004,"d":1000000000000000,"e":1e+16,"f":1e+21,"g":1e-05,"h":1e-07,"i":5e-324}',
      ],
      ['-0 and a long fraction', { a: -0, b: 123456789.123 }, '{"a":-0,"b":123456789.123}'],
      [
        'NaN and the infinities are strings',
        { a: NaN, b: Infinity, c: -Infinity },
        '{"a":"NaN","b":"Infinity","c":"-Infinity"}',
      ],
      [
        'int, double, long and decimal',
        {
          a: new Int32(5),
          b: Long.fromNumber(7),
          c: new Double(2),
          d: Decimal128.fromString('1.50'),
          e: Decimal128.fromString('1E+3'),
        },
        '{"a":5,"b":7,"c":2,"d":1.50,"e":1E+3}',
      ],
      [
        'dates are ISO text',
        { a: new Date(0), b: new Date('2024-05-06T07:08:09.123Z') },
        '{"a":"1970-01-01T00:00:00.000Z","b":"2024-05-06T07:08:09.123Z"}',
      ],
      [
        'an ObjectId is its hex',
        { a: new ObjectId('507f1f77bcf86cd799439011') },
        '{"a":"507f1f77bcf86cd799439011"}',
      ],
      [
        'strings are escaped, field names are not',
        { a: 'he said "hi"\\ \n\t é ☃', 'k"ey': 1 },
        '{"a":"he said \\"hi\\"\\\\ \\n\\t é ☃","k"ey":1}',
      ],
      [
        'regular expressions',
        { a: /ab+c/i, b: new ownBson.BSONRegExp('x\\d', 'm') },
        '{"a":"/ab+c/i","b":"/x\\\\d/m"}',
      ],
      ['binary is base64', { a: new Binary(Buffer.from('abc')) }, '{"a":"YWJj"}'],
      ['a timestamp', { a: new Timestamp({ t: 1, i: 2 }) }, '{"a":"Timestamp(1, 2)"}'],
      ['MinKey and MaxKey', { a: new MinKey(), b: new MaxKey() }, '{"a":"MinKey","b":"MaxKey"}'],
    ];
    for (const [name, value, expected] of ROWS) {
      it(`${name}`, async () => {
        const viaToString = await evaluate({ $toString: '$o' }, { o: value });
        assert.strictEqual(viaToString.error, undefined, viaToString.error?.message);
        assert.strictEqual(viaToString.value, expected);
        const viaConvert = await evaluate(
          { $convert: { input: '$o', to: 'string' } },
          { o: value }
        );
        assert.strictEqual(viaConvert.value, expected);
      });
    }

    it('a top-level array', async () => {
      const { value } = await evaluate({ $toString: '$a' }, { a: ['x', 'y'] });
      assert.strictEqual(value, '["x","y"]');
    });

    it('an array literal with a null in it', async () => {
      const { value } = await evaluate({ $toString: lit([1, 'a', null, { x: 1 }]) });
      assert.strictEqual(value, '[1,"a",null,{"x":1}]');
    });

    it('null and a missing field are still null', async () => {
      const { value } = await evaluate({ $toString: '$nope' });
      assert.strictEqual(value, null);
    });
  });
});
