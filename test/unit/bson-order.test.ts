/**
 * The one BSON order (`compare` in `src/bson-types.ts`, MAN-69). Plain unit tests, no server.
 *
 * The integration tables pin the order against what mongod answers; these pin its algebra (a
 * total order: antisymmetric, transitive, consistent with `valuesEqual`) and the exact numeric
 * bracket, which no table of ids can show on its own.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Decimal128, Double, Int32, Long } from 'bson';
import { compare, typeRank } from '../../src/bson-types.ts';
import { valuesEqual } from '../../src/document-utils.ts';
import { KINDS } from '../integration/bson/order-fixtures.ts';

const dec = (s: string) => Decimal128.fromString(s);
const long = (s: string) => Long.fromString(s);

describe('numbers are one bracket, compared exactly', () => {
  it('a Long above 2^53 is above the double 2^53', () => {
    assert.strictEqual(compare(long('9007199254740993'), 9007199254740992), 1);
    assert.strictEqual(compare(9007199254740992, long('9007199254740993')), -1);
    assert.strictEqual(compare(long('9007199254740992'), 9007199254740992), 0);
  });

  it('Decimal128 1.50 equals the double 1.5', () => {
    assert.strictEqual(compare(dec('1.50'), 1.5), 0);
    assert.strictEqual(compare(1.5, dec('1.5')), 0);
    assert.ok(valuesEqual(dec('1.50'), 1.5));
    assert.ok(valuesEqual(long('5'), 5));
  });

  it('a double is its exact value, not rounded: 0.1 is above Decimal128 0.1 (as on the server)', () => {
    assert.strictEqual(compare(0.1, dec('0.1')), 1);
    assert.strictEqual(compare(dec('0.1000000000000000055511151231257827'), 0.1), -1);
    assert.strictEqual(compare(1e300, dec('1E+300')), 1);
  });

  it('NaN is first and equal to NaN; infinities bracket the finite numbers; -0 equals 0', () => {
    assert.strictEqual(compare(NaN, -Infinity), -1);
    assert.strictEqual(compare(NaN, dec('NaN')), 0);
    assert.strictEqual(compare(dec('NaN'), dec('-Infinity')), -1);
    assert.strictEqual(compare(Infinity, dec('9E+6000')), 1);
    assert.strictEqual(compare(-0, 0), 0);
    assert.strictEqual(compare(dec('-0'), 0), 0);
    assert.strictEqual(compare(dec('-1E-6000'), 0), -1);
    assert.ok(valuesEqual(NaN, NaN));
  });

  it('Int32 and Double wrappers are their numbers', () => {
    assert.strictEqual(compare(new Int32(5), 5), 0);
    assert.strictEqual(compare(new Double(1.5), dec('1.50')), 0);
    assert.strictEqual(typeRank(new Int32(5)), typeRank(1.5));
  });

  it('negative numbers order by magnitude the other way round', () => {
    assert.strictEqual(compare(-3, -2), -1);
    assert.strictEqual(compare(long('-9007199254740993'), -9007199254740992), -1);
    assert.strictEqual(compare(dec('-2.5'), -2.4), -1);
  });
});

describe('every value has a place in one total order', () => {
  const values = KINDS.filter((k) => k.make).flatMap((k) => [k.make!(), k.make!()]);
  values.push(0, -0, long('-5'), dec('NaN'), 'a', 'b', {}, { a: 1, b: 2 }, { b: 1 }, [], [1]);

  it('is antisymmetric and reflexive', () => {
    for (const a of values) {
      assert.strictEqual(compare(a, a), 0);
      for (const b of values) assert.strictEqual(compare(a, b) + compare(b, a), 0);
    }
  });

  it('is transitive', () => {
    for (const a of values) {
      for (const b of values) {
        for (const c of values) {
          if (compare(a, b) <= 0 && compare(b, c) <= 0) assert.ok(compare(a, c) <= 0);
        }
      }
    }
  });

  it('orders the types as MongoDB does', () => {
    const ranks = [
      KINDS.find((k) => k.name === 'minKey')!,
      KINDS.find((k) => k.name === 'null')!,
      KINDS.find((k) => k.name === 'int')!,
      KINDS.find((k) => k.name === 'string')!,
      KINDS.find((k) => k.name === 'object9')!,
      KINDS.find((k) => k.name === 'array')!,
      KINDS.find((k) => k.name === 'binary1')!,
      KINDS.find((k) => k.name === 'objectId')!,
      KINDS.find((k) => k.name === 'true')!,
      KINDS.find((k) => k.name === 'date')!,
      KINDS.find((k) => k.name === 'timestamp')!,
      KINDS.find((k) => k.name === 'regex')!,
      KINDS.find((k) => k.name === 'maxKey')!,
    ].map((k) => k.make!());
    for (let i = 1; i < ranks.length; i++) assert.strictEqual(compare(ranks[i - 1], ranks[i]), -1);
  });

  it('is consistent with valuesEqual', () => {
    for (const a of values) {
      for (const b of values) {
        if (Array.isArray(a) || Array.isArray(b)) continue;
        if (typeRank(a) === 5 && typeRank(b) === 5) continue; // documents ignore key order there
        assert.strictEqual(valuesEqual(a, b), typeRank(a) === typeRank(b) && compare(a, b) === 0);
      }
    }
  });

  it('orders embedded documents field by field, not by their JSON text', () => {
    assert.strictEqual(compare({ a: 9 }, { a: 10 }), -1);
    assert.strictEqual(compare({ a: 1 }, { a: 1, b: 1 }), -1);
    assert.strictEqual(compare({ a: 'x' }, { a: 1 }), 1); // the value's type first
    assert.strictEqual(compare({ a: 1 }, { b: 1 }), -1); // then the field name
  });

  it('orders Binary by length, then subtype, then bytes', () => {
    assert.strictEqual(compare(Buffer.from([9]), Buffer.from([0, 0])), -1);
    assert.strictEqual(compare(Buffer.from([1]), Buffer.from([2])), -1);
  });
});

describe('there is one owner of the order', () => {
  const srcDir = fileURLToPath(new URL('../../src/', import.meta.url));
  const files = (dir: string): string[] =>
    readdirSync(dir).flatMap((name) => {
      const path = join(dir, name);
      return statSync(path).isDirectory() ? files(path) : path.endsWith('.ts') ? [path] : [];
    });

  it('the old tables and comparators are gone', () => {
    const gone = [
      'keyTypeRank',
      'compareKeyValues',
      'getTypeOrder',
      'compareScalarValues',
      '_getBSONTypeOrder',
      'typedValuesEqual',
    ];
    const hits: string[] = [];
    for (const file of files(srcDir)) {
      const text = readFileSync(file, 'utf8');
      for (const name of gone)
        if (new RegExp(`\\b${name}\\b`).test(text)) hits.push(`${file}: ${name}`);
    }
    assert.deepStrictEqual(hits, []);
  });
});
