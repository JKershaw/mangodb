/**
 * Strings compare in the server's order: UTF-8 bytes, which is code point order (MAN-64,
 * finding-34502c3a). JS `<` compares UTF-16 code units, which puts a supplementary character
 * (a surrogate pair) below a BMP character in U+E000-U+FFFF. Plain unit tests, no server.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { compare } from '../../src/bson-types.ts';
import { compareValuesForSort } from '../../src/utils.ts';

const sign = (n: number) => (n < 0 ? -1 : n > 0 ? 1 : 0);
const bytes = (a: string, b: string) => sign(Buffer.compare(Buffer.from(a), Buffer.from(b)));

describe('string order is the UTF-8 byte order', () => {
  it('a supplementary character is above a BMP character above the surrogate range', () => {
    // The fuzz counterexample of seed 1287086865: U+10000 against U+F900
    assert.strictEqual(compare('\u{10000}', '豈'), 1);
    assert.strictEqual(compare('豈', '\u{10000}'), -1);
    assert.strictEqual(compare('\u{10000}', '豈'), 1);
    assert.strictEqual(compare('豈', '\u{10000}'), -1);
    assert.strictEqual(compare('\u{10000}', '퟿'), 1);
    assert.strictEqual(compare('\u{10FFFF}', '￿'), 1);
  });

  it('equal strings, prefixes and the empty string', () => {
    assert.strictEqual(compare('abc', 'abc'), 0);
    assert.strictEqual(compare('\u{10000}', '\u{10000}'), 0);
    assert.strictEqual(compare('ab', 'abc'), -1);
    assert.strictEqual(compare('abc', 'ab'), 1);
    assert.strictEqual(compare('', 'a'), -1);
    assert.strictEqual(compare('', ''), 0);
    assert.strictEqual(compare('a\u{10000}', 'a\u{10000}b'), -1);
  });

  it('supplementary characters order by code point among themselves', () => {
    assert.strictEqual(compare('\u{10000}', '\u{10001}'), -1);
    assert.strictEqual(compare('\u{1F600}', '\u{10000}'), 1);
    assert.strictEqual(compare('\u{1F600}', '\u{1F601}'), -1);
  });

  it('agrees with the byte order of the UTF-8 encoding on well-formed strings', () => {
    const pieces = ['a', 'z', 'é', '߿', 'ࠀ', '퟿', '', '豈', '￿'];
    pieces.push('\u{10000}', '\u{10FFFF}', '\u{1F600}', '');
    for (const a of pieces) {
      for (const b of pieces) {
        for (const suffix of ['', 'x', '\u{10000}']) {
          assert.strictEqual(
            compare(a + suffix, b),
            bytes(a + suffix, b),
            JSON.stringify([a + suffix, b])
          );
          assert.strictEqual(
            compare(a, b + suffix),
            bytes(a, b + suffix),
            JSON.stringify([a, b + suffix])
          );
        }
      }
    }
  });

  it('sorts a mixed list as the server does', () => {
    const names = ['豈', '\u{10000}', 'z', '￿', '퟿', '\u{1F600}', ''];
    const sorted = [...names].sort((a, b) => compareValuesForSort(a, b, 1));
    assert.deepStrictEqual(
      sorted,
      [...names].sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)))
    );
    assert.deepStrictEqual(sorted, ['z', '퟿', '', '豈', '￿', '\u{10000}', '\u{1F600}']);
  });
});
