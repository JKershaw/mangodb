/**
 * Field paths inside aggregation expressions: `'$a.b'`, `'$$var.a.b'`, `'$$ROOT.a.b'` (MAN-76).
 *
 * This is NOT `getValueByPath`. That helper is the query rule ("the first value a path reaches,
 * and a numeric segment may be an array index") and stays for stage arguments and query paths
 * (`$sort` keys, `$unwind`, `$lookup` fields, `$project: {'a.b': 1}`, ...). An expression walks a
 * path the way mongod's expression evaluator does:
 *
 * - The path is walked one segment at a time.
 * - On a document, take the field. A field the document does not have is missing (`undefined`),
 *   and so is any segment below a scalar or `null`.
 * - On an array, map over the elements and keep one result per element that is a document having
 *   the field. A `null` value is kept. A missing field, a scalar, a `null` element and a nested
 *   array element give nothing: nested arrays are NOT entered.
 * - A segment that names an array-valued field keeps that array as ONE nested element, so
 *   `$a.b.c` over `{a: [{b: [{c: 1}, {c: 2}]}, {b: [{c: 3}]}]}` is `[[1, 2], [3]]`.
 * - Once any array was traversed the answer is an array, possibly `[]`; if none was, it is the
 *   plain value, or missing. So `{a: [{b: 1}, {b: 2}]}` gives `[1, 2]`, `{a: []}` gives `[]`,
 *   and a document without `a` gives missing, which is not the same as `[]` (`$type` tells them
 *   apart, `$ifNull` and `$cond` too).
 * - A numeric segment is a field name, never an index: `'$a.0'` over an array of documents is
 *   `[]` (no element has a field called "0"), over a document without that field it is missing.
 *
 * Every step reads own properties only (`hasOwn` / `getOwn`), so `'$__proto__.a'` and
 * `'$constructor.x'` are ordinary field names that a document either has or lacks.
 */
import { getOwn, hasOwn } from '../document-utils.ts';
import { isLeafValue } from '../bson-types.ts';

/** A document for path purposes: a plain object, not an array and not a typed BSON value. */
function isDocument(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === 'object' && value !== null && !Array.isArray(value) && !isLeafValue(value)
  );
}

function walk(value: unknown, segments: string[], index: number): unknown {
  if (index === segments.length) return value;
  const segment = segments[index];

  if (Array.isArray(value)) {
    const out: unknown[] = [];
    for (const element of value) {
      if (!isDocument(element) || !hasOwn(element, segment)) continue;
      const found = walk(getOwn(element, segment), segments, index + 1);
      if (found !== undefined) out.push(found);
    }
    return out;
  }

  if (!isDocument(value) || !hasOwn(value, segment)) return undefined;
  return walk(getOwn(value, segment), segments, index + 1);
}

/**
 * Resolve a dotted expression field path (without its `$` / `$$var` prefix) against a value.
 * Returns `undefined` when the field is missing. See the file comment for the rule.
 */
export function resolveFieldPath(value: unknown, path: string): unknown {
  return walk(value, path.split('.'), 0);
}
