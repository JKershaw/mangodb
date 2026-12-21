/**
 * The regex guard's rule (MAN-60, finding-3ee5bf5a): refuse a pattern with a group that
 * contains an unbounded quantifier and is itself followed by an unbounded quantifier.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { hasNestedUnboundedQuantifier, assertSafeRegex } from '../../src/regex-guard.ts';
import { MongoServerError, UnsafeRegexError } from '../../src/errors.ts';

describe('hasNestedUnboundedQuantifier', () => {
  const refused = [
    '^(a+)+$',
    '(a*)*',
    '(a+)*',
    '(a*)+',
    '(a+){2,}',
    '(a{2,})+',
    '(x+x+)+y',
    '((a+)b)*',
    '(?:a+)+',
    '(?<name>a+)+',
    '(?=(a+)+)',
    '^([a-z]+)*$',
    '^(\\w+\\s?)*$',
    'x(y(z+)w)+',
    '(a+|b)+',
  ];
  for (const pattern of refused) {
    it(`refuses ${pattern}`, () => {
      assert.strictEqual(hasNestedUnboundedQuantifier(pattern), true);
    });
  }

  const allowed = [
    '^a+b+$',
    'a+',
    '(ab){1,3}',
    '(ab)?',
    '(a+)?',
    '(a+){2}',
    '(a+){1,3}',
    '(ab)+',
    '(foo|bar)+',
    '^\\d{3}-\\d{4}$',
    '[(a+)+]',
    '[+*]+',
    '[\\]](a+)',
    '\\(a+\\)+',
    '\\(a+\\)*',
    '(a\\+)+',
    '(a\\*)*',
    '^(?:ab|cd)$',
    '(a+)b+',
    '(a+)(b+)',
    '(a+)\\+',
    '',
  ];
  for (const pattern of allowed) {
    it(`allows ${JSON.stringify(pattern)}`, () => {
      assert.strictEqual(hasNestedUnboundedQuantifier(pattern), false);
    });
  }

  it('does not mistake an escaped backslash before a paren for an escaped paren', () => {
    // `\\` is a literal backslash, so `(a+)` below is a real group, followed by `+`.
    assert.strictEqual(hasNestedUnboundedQuantifier('\\\\(a+)+'), true);
  });

  it('treats a brace that is not a quantifier as a literal', () => {
    assert.strictEqual(hasNestedUnboundedQuantifier('(a+){,}'), false);
    assert.strictEqual(hasNestedUnboundedQuantifier('(a+){x}'), false);
  });

  it('copes with an unterminated group or class', () => {
    assert.strictEqual(hasNestedUnboundedQuantifier('(a+'), false);
    assert.strictEqual(hasNestedUnboundedQuantifier('a)+'), false);
    assert.strictEqual(hasNestedUnboundedQuantifier('[a+'), false);
    assert.strictEqual(hasNestedUnboundedQuantifier('a\\'), false);
  });
});

describe('assertSafeRegex', () => {
  it('throws UnsafeRegexError, a MongoServerError, with the code and prefix it is given', () => {
    assert.throws(
      () => assertSafeRegex('^(a+)+$', 51091),
      (err: unknown) => {
        assert.ok(err instanceof UnsafeRegexError);
        assert.ok(err instanceof MongoServerError);
        assert.strictEqual(err.name, 'UnsafeRegexError');
        assert.strictEqual(err.code, 51091);
        assert.match(err.message, /nested unbounded quantifier/);
        return true;
      }
    );
    assert.throws(
      () => assertSafeRegex('^(a+)+$', 51111, 'Invalid Regex in $regexMatch: '),
      (err: unknown) => {
        assert.ok(err instanceof UnsafeRegexError);
        assert.strictEqual(err.code, 51111);
        assert.match(err.message, /^Invalid Regex in \$regexMatch: /);
        return true;
      }
    );
  });

  it('returns for a safe pattern', () => {
    assert.doesNotThrow(() => assertSafeRegex('^a+b+$', 51091));
  });

  it('keeps a very long pattern out of the message', () => {
    const long = '(a+)+' + 'b'.repeat(5000);
    assert.throws(
      () => assertSafeRegex(long, 51091),
      (err: unknown) => (err as Error).message.length < 400
    );
  });
});
