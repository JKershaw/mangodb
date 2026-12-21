/**
 * A narrow guard against catastrophic regex backtracking (MAN-60, finding-3ee5bf5a).
 *
 * MangoDB runs a caller's `$regex`, `$regexMatch`/`$regexFind`/`$regexFindAll` and
 * `$jsonSchema` `pattern`/`patternProperties` on the event loop with JavaScript's regex engine,
 * which cannot be timed out. `^(a+)+$` on thirty `a`s and a `!` did not finish in 25 s, and
 * the whole process waits for it. mongod accepts the pattern and fails only if PCRE's match
 * limit trips, so this refusal is a MangoDB-only deviation (docs/COMPATIBILITY.md).
 *
 * The rule: refuse a pattern with a group that contains an unbounded quantifier (`*`, `+`,
 * `{n,}`) at any depth, where that group is itself followed by an unbounded quantifier:
 * `(a+)+`, `(a*)*`, `(x+x+)+y`, `((a+)b)*`. It is a heuristic and not a sandbox. It does not
 * catch alternation overlap such as `(a|a)+$` or `(a|aa)+$`, nor polynomial cases such as
 * `a*a*a*b`, and it refuses some safe patterns of the same shape, such as `(\d+,)*`.
 *
 * A pattern length cap is deliberately not offered: a ten-character pattern hangs, so a cap
 * would suggest a protection that is not there.
 */
import { UnsafeRegexError } from './errors.ts';

/** `{n,}` at `index`: the length of the quantifier, or 0 when there is none. */
function openBraceQuantifierLength(pattern: string, index: number): number {
  const match = /^\{\d+,\}/.exec(pattern.slice(index, index + 24));
  return match ? match[0].length : 0;
}

/**
 * Whether `pattern` has a group that holds an unbounded quantifier and is itself followed by
 * one. Escapes (`\(`, `\+`) and character classes (`[+*]`, `[(a+)+]`) are skipped.
 */
export function hasNestedUnboundedQuantifier(pattern: string): boolean {
  // One entry per open group (the first is the whole pattern): does it hold an unbounded
  // quantifier, directly or in a group nested inside it?
  const holdsUnbounded: boolean[] = [false];
  let i = 0;

  while (i < pattern.length) {
    const ch = pattern[i];

    if (ch === '\\') {
      i += 2;
    } else if (ch === '[') {
      i++;
      while (i < pattern.length && pattern[i] !== ']') {
        i += pattern[i] === '\\' ? 2 : 1;
      }
      i++;
    } else if (ch === '(') {
      holdsUnbounded.push(false);
      i++;
    } else if (ch === ')') {
      i++;
      if (holdsUnbounded.length > 1) {
        const inner = holdsUnbounded.pop()!;
        const repeated =
          pattern[i] === '*' || pattern[i] === '+' || openBraceQuantifierLength(pattern, i) > 0;
        if (inner && repeated) return true;
        // The quantifier after the group is read on the next turn and marks the parent. A
        // group that holds one makes its parent hold one too ("at any depth").
        if (inner) holdsUnbounded[holdsUnbounded.length - 1] = true;
      }
    } else if (ch === '*' || ch === '+') {
      holdsUnbounded[holdsUnbounded.length - 1] = true;
      i++;
    } else if (ch === '{') {
      const length = openBraceQuantifierLength(pattern, i);
      if (length > 0) holdsUnbounded[holdsUnbounded.length - 1] = true;
      i += length || 1;
    } else {
      i++;
    }
  }

  return false;
}

/**
 * Refuse a pattern that `hasNestedUnboundedQuantifier` flags.
 * @param pattern - The caller's pattern source
 * @param code - The code the call site uses for an invalid pattern (51091 or 51111)
 * @param messagePrefix - The call site's own message prefix, if it has one
 * @throws UnsafeRegexError
 */
export function assertSafeRegex(pattern: string, code: number, messagePrefix = ''): void {
  if (!hasNestedUnboundedQuantifier(pattern)) return;
  const shown = pattern.length > 100 ? `${pattern.slice(0, 100)}...` : pattern;
  throw new UnsafeRegexError(
    `${messagePrefix}Regular expression refused by MangoDB: it has a group with an unbounded ` +
      'quantifier (*, + or {n,}) that is itself repeated without bound, a nested unbounded ' +
      'quantifier, which can take exponential time to match and block the process. ' +
      `Pattern: ${shown}`,
    code
  );
}
