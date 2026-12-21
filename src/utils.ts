import { compare, isObjectIdLike, typeRank } from './bson-types.ts';
import {
  getValueByPath,
  setValueByPath,
  deleteValueByPath,
  setOwn,
  cloneValue,
} from './document-utils.ts';
import {
  type ProjectionSpec,
  type ProjectionSlice,
  type ProjectionElemMatch,
  type ProjectionMeta,
} from './types.ts';
import { matchesFilter } from './query-matcher.ts';
import { MongoServerError } from './errors.ts';

type Document = Record<string, unknown>;

// Re-export ProjectionSpec for backward compatibility
export type { ProjectionSpec };

/**
 * Get a value from a document using dot notation path.
 * Re-exported from document-utils for backward compatibility.
 *
 * @param doc - The document to retrieve the value from
 * @param path - The dot-notation path to the field (e.g., "user.address.city")
 * @returns The value at the specified path, or undefined if not found
 */
export { getValueByPath };

/**
 * Set a value in a document using dot notation path.
 * Re-exported from document-utils for backward compatibility.
 *
 * @param doc - The document to modify
 * @param path - The dot-notation path to the field (e.g., "user.address.city")
 * @param value - The value to set at the specified path
 */
export { setValueByPath };

/**
 * Create a deep clone of a value.
 * Re-exported from document-utils for backward compatibility.
 *
 * @param value - The value to clone (can be any type)
 * @returns A deep copy of the value
 */
export { cloneValue };

/**
 * Special marker symbol used to represent empty arrays in sorting operations.
 *
 * @description
 * In MongoDB's sort order, empty arrays are sorted before null values.
 * This symbol is used internally to represent empty arrays during comparisons
 * to ensure they sort correctly according to MongoDB's BSON type ordering.
 *
 * @example
 * // Empty arrays are converted to EMPTY_ARRAY_MARKER for sorting
 * const arr = [];
 * const sortKey = getArraySortKey(arr, 1); // Returns EMPTY_ARRAY_MARKER
 */
export const EMPTY_ARRAY_MARKER = Symbol('emptyArray');

/**
 * Compare two sort keys (non-array values, or the element an array stands for): the BSON
 * order of `compare` in `src/bson-types.ts`, plus the one rule that belongs to sorting only:
 * an empty array sorts after MinKey and before null.
 */
function compareSortKeys(a: unknown, b: unknown): number {
  if (a === EMPTY_ARRAY_MARKER || b === EMPTY_ARRAY_MARKER) {
    // 1.5 sits between MinKey (1) and null (2)
    const ra = a === EMPTY_ARRAY_MARKER ? 1.5 : typeRank(a);
    const rb = b === EMPTY_ARRAY_MARKER ? 1.5 : typeRank(b);
    return ra === rb ? 0 : ra < rb ? -1 : 1;
  }
  return compare(a, b);
}

/**
 * Extract the sort key from an array based on sort direction.
 *
 * @description
 * In MongoDB, when sorting by a field that contains arrays, the array's sort key
 * depends on the sort direction:
 * - Ascending (1): use the minimum (smallest) element in the array
 * - Descending (-1): use the maximum (largest) element in the array
 * Empty arrays return a special EMPTY_ARRAY_MARKER that sorts before null.
 *
 * @param arr - The array to extract the sort key from
 * @param direction - Sort direction: 1 for ascending, -1 for descending
 * @returns The minimum element (ascending) or maximum element (descending),
 *          or EMPTY_ARRAY_MARKER if the array is empty
 *
 * @example
 * // Ascending: get minimum element
 * getArraySortKey([5, 2, 8, 1], 1);  // Returns 1
 *
 * @example
 * // Descending: get maximum element
 * getArraySortKey([5, 2, 8, 1], -1); // Returns 8
 *
 * @example
 * // Empty arrays return special marker
 * getArraySortKey([], 1);  // Returns EMPTY_ARRAY_MARKER
 *
 * @example
 * // Works with mixed types (uses BSON type ordering)
 * getArraySortKey([null, 42, "text"], 1);  // Returns null (lowest type order)
 * getArraySortKey([null, 42, "text"], -1); // Returns "text" (highest type order)
 */
export function getArraySortKey(arr: unknown[], direction: 1 | -1): unknown {
  if (arr.length === 0) {
    // Empty array sorts before null in MongoDB
    return EMPTY_ARRAY_MARKER;
  }

  // Find min (ascending) or max (descending) element
  let result = arr[0];
  for (let i = 1; i < arr.length; i++) {
    const cmp = compareSortKeys(arr[i], result);
    if (direction === 1 && cmp < 0) {
      result = arr[i]; // Found smaller element for ascending
    } else if (direction === -1 && cmp > 0) {
      result = arr[i]; // Found larger element for descending
    }
  }
  return result;
}

/**
 * Compare two values for sorting with proper MongoDB array handling.
 *
 * @description
 * Compares two values according to MongoDB sort semantics, including special
 * handling for arrays. Arrays are compared using their minimum element (for
 * ascending sorts) or maximum element (for descending sorts). Non-array values
 * are compared directly using BSON type ordering rules.
 *
 * This is the main comparison function used for sorting documents by field values.
 *
 * @param a - The first value to compare
 * @param b - The second value to compare
 * @param direction - Sort direction: 1 for ascending, -1 for descending
 * @returns Negative number if a < b, positive if a > b, 0 if equal
 *
 * @example
 * // Scalar values work like normal comparison
 * compareValuesForSort(1, 2, 1);        // Returns negative (1 < 2)
 * compareValuesForSort("b", "a", 1);    // Returns positive (b > a)
 *
 * @example
 * // Ascending: arrays use minimum element
 * compareValuesForSort([5, 2, 8], 3, 1);  // Compares 2 (min) vs 3, returns negative
 * compareValuesForSort([5, 2, 8], 1, 1);  // Compares 2 (min) vs 1, returns positive
 *
 * @example
 * // Descending: arrays use maximum element
 * compareValuesForSort([5, 2, 8], 7, -1); // Compares 8 (max) vs 7, returns positive
 * compareValuesForSort([5, 2, 8], 9, -1); // Compares 8 (max) vs 9, returns negative
 *
 * @example
 * // Empty arrays sort before null
 * compareValuesForSort([], null, 1);      // Returns negative
 * compareValuesForSort([], 0, 1);         // Returns negative (empty array < number)
 */
export function compareValuesForSort(a: unknown, b: unknown, direction: 1 | -1): number {
  // Handle arrays specially - extract sort key based on direction
  const aKey = Array.isArray(a) ? getArraySortKey(a, direction) : a;
  const bKey = Array.isArray(b) ? getArraySortKey(b, direction) : b;

  return compareSortKeys(aKey, bKey);
}

/**
 * Apply a MongoDB-style projection to a document, selecting or excluding fields.
 *
 * @description
 * Applies a projection specification to filter which fields are included in the
 * returned document. Supports two modes:
 *
 * 1. Inclusion mode (field: 1): Only specified fields are included
 *    - The _id field is included by default unless explicitly excluded
 *    - Example: { name: 1, age: 1 } returns only name and age (plus _id)
 *
 * 2. Exclusion mode (field: 0): All fields except specified ones are included
 *    - All fields are included except those marked with 0
 *    - Example: { password: 0 } returns all fields except password
 *
 * Supports dot notation for nested fields (e.g., "address.city").
 * Cannot mix inclusion and exclusion modes (except _id can be excluded in inclusion mode).
 *
 * @template T - The document type
 * @param doc - The document to apply projection to
 * @param projection - The projection specification (field names to 1 or 0)
 * @returns A new document with only the projected fields (does not modify original)
 *
 * @throws {MongoServerError} If projection mixes inclusion and exclusion modes (except for _id)
 *
 * @example
 * // Inclusion projection - only include specified fields
 * const user = { _id: 1, name: "Alice", age: 30, password: "secret" };
 * applyProjection(user, { name: 1, age: 1 });
 * // Returns: { _id: 1, name: "Alice", age: 30 }
 *
 * @example
 * // Exclude _id in inclusion mode
 * applyProjection(user, { _id: 0, name: 1 });
 * // Returns: { name: "Alice" }
 *
 * @example
 * // Exclusion projection - exclude specified fields
 * applyProjection(user, { password: 0 });
 * // Returns: { _id: 1, name: "Alice", age: 30 }
 *
 * @example
 * // Nested field projection with dot notation
 * const doc = { name: "Bob", address: { city: "NYC", zip: "10001" } };
 * applyProjection(doc, { "address.city": 1 });
 * // Returns: { _id: undefined, address: { city: "NYC" } }
 *
 * @example
 * // Empty projection returns original document
 * applyProjection(user, {});
 * // Returns: { _id: 1, name: "Alice", age: 30, password: "secret" }
 *
 * @example
 * // Mixing inclusion and exclusion throws error
 * applyProjection(user, { name: 1, password: 0 });
 * // Throws: MongoServerError("Cannot do exclusion on field password in inclusion projection")
 */
/**
 * Check if a projection value is $slice operator.
 */
function isSliceProjection(value: unknown): value is ProjectionSlice {
  return (
    typeof value === 'object' &&
    value !== null &&
    '$slice' in value &&
    (typeof (value as ProjectionSlice).$slice === 'number' ||
      Array.isArray((value as ProjectionSlice).$slice))
  );
}

/**
 * Check if a projection value is $elemMatch operator.
 */
function isElemMatchProjection(value: unknown): value is ProjectionElemMatch {
  return (
    typeof value === 'object' &&
    value !== null &&
    '$elemMatch' in value &&
    typeof (value as ProjectionElemMatch).$elemMatch === 'object'
  );
}

/**
 * Check if a projection value is $meta operator.
 */
function isMetaProjection(value: unknown): value is ProjectionMeta {
  return (
    typeof value === 'object' &&
    value !== null &&
    '$meta' in value &&
    typeof (value as ProjectionMeta).$meta === 'string'
  );
}

/**
 * Check if a projection value is a projection operator (not 0 or 1).
 */
function isProjectionOperator(value: unknown): boolean {
  return isSliceProjection(value) || isElemMatchProjection(value) || isMetaProjection(value);
}

/**
 * Apply $slice projection to an array.
 */
function applySliceProjection(arr: unknown[], sliceSpec: number | [number, number]): unknown[] {
  if (typeof sliceSpec === 'number') {
    if (sliceSpec >= 0) {
      return arr.slice(0, sliceSpec);
    } else {
      return arr.slice(sliceSpec);
    }
  } else if (Array.isArray(sliceSpec) && sliceSpec.length === 2) {
    const [skip, limit] = sliceSpec;
    let startIdx = skip;
    if (skip < 0) {
      startIdx = Math.max(0, arr.length + skip);
    }
    return arr.slice(startIdx, startIdx + limit);
  }
  return arr;
}

/**
 * Apply $elemMatch projection to an array.
 */
function applyElemMatchProjection(
  arr: unknown[],
  elemMatchQuery: Record<string, unknown>
): unknown[] {
  for (const elem of arr) {
    if (
      typeof elem === 'object' &&
      elem !== null &&
      matchesFilter(elem as Document, elemMatchQuery)
    ) {
      return [elem];
    }
  }
  return [];
}

/**
 * Determine a find projection's mode from its plain 1/0 fields (projection
 * operators and `_id` don't take part), rejecting a mix the way the server does.
 *
 * @throws {MongoServerError} If the projection mixes inclusion and exclusion
 */
export function projectionMode(projection: ProjectionSpec): 'inclusion' | 'exclusion' | null {
  let mode: 'inclusion' | 'exclusion' | null = null;
  for (const key of Object.keys(projection)) {
    if (key === '_id') continue;
    const value = projection[key];
    if (value !== 0 && value !== 1) continue;
    const fieldMode = value === 1 ? 'inclusion' : 'exclusion';
    if (mode === null) {
      mode = fieldMode;
    } else if (fieldMode !== mode) {
      throw fieldMode === 'exclusion'
        ? new MongoServerError(`Cannot do exclusion on field ${key} in inclusion projection`, 31254)
        : new MongoServerError(
            `Cannot do inclusion on field ${key} in exclusion projection`,
            31253
          );
    }
  }
  return mode;
}

export function applyProjection<T extends Document>(
  doc: T,
  projection: ProjectionSpec,
  metadata?: { textScore?: number }
): T {
  const keys = Object.keys(projection);
  if (keys.length === 0) return doc;

  // Determine if this is inclusion or exclusion mode
  // _id: 0 doesn't count for determining mode
  // Projection operators ($slice, $elemMatch, $meta) alone are treated as inclusion
  const nonIdKeys = keys.filter((k) => k !== '_id');

  const mode = projectionMode(projection);
  const hasInclusion =
    mode === 'inclusion' ||
    (mode === null && nonIdKeys.some((k) => isProjectionOperator(projection[k])));

  const result: Record<string, unknown> = {};

  if (hasInclusion) {
    // Inclusion mode: only include specified fields
    // Always include _id unless explicitly excluded
    if (projection._id !== 0) {
      result._id = (doc as Record<string, unknown>)._id;
    }

    for (const key of nonIdKeys) {
      const projValue = projection[key];

      if (projValue === 1) {
        // Simple inclusion
        const value = getValueByPath(doc, key);
        if (value !== undefined) {
          setValueByPath(result, key, value);
        }
      } else if (isSliceProjection(projValue)) {
        // $slice projection
        const value = getValueByPath(doc, key);
        if (Array.isArray(value)) {
          setOwn(result, key, applySliceProjection(value, projValue.$slice));
        } else if (value !== undefined) {
          setOwn(result, key, value);
        }
      } else if (isElemMatchProjection(projValue)) {
        // $elemMatch projection
        const value = getValueByPath(doc, key);
        if (Array.isArray(value)) {
          const matched = applyElemMatchProjection(value, projValue.$elemMatch);
          if (matched.length > 0) {
            setOwn(result, key, matched);
          }
        }
      } else if (isMetaProjection(projValue)) {
        // $meta projection
        if (projValue.$meta === 'textScore' && metadata?.textScore !== undefined) {
          setOwn(result, key, metadata.textScore);
        }
        // indexKey not implemented
      }
    }
  } else {
    // Exclusion mode: include all fields except specified
    // Deep copy all fields first to avoid mutating original
    for (const [key, value] of Object.entries(doc)) {
      setOwn(result, key, cloneValue(value));
    }

    // Remove excluded fields
    for (const key of keys) {
      if (projection[key] === 0) {
        // Own fields only: `__proto__.hasOwnProperty` must not reach the built-in (MAN-60).
        deleteValueByPath(result, key);
      }
    }
  }

  return result as T;
}

// ---------------------------------------------------------------------------
// Server-style value rendering for error messages
// ---------------------------------------------------------------------------

const INT32_MAX = 2147483647;

/**
 * Render a number the way C's `%.<precision>g` does (the server formats
 * doubles in error messages this way): shortest of fixed/exponent notation,
 * trailing zeros removed, exponent with at least two digits.
 */
export function formatServerNumber(n: number, precision = 16): string {
  if (Number.isNaN(n)) return 'nan';
  if (n === Infinity) return 'inf';
  if (n === -Infinity) return '-inf';
  if (n === 0) return '0';
  const [mantissa, expStr] = n.toExponential(precision - 1).split('e');
  const exp = Number(expStr);
  const strip = (s: string) => (s.includes('.') ? s.replace(/\.?0+$/, '') : s);
  if (exp < -4 || exp >= precision) {
    const sign = exp < 0 ? '-' : '+';
    return `${strip(mantissa)}e${sign}${String(Math.abs(exp)).padStart(2, '0')}`;
  }
  return strip(n.toFixed(Math.max(0, precision - 1 - exp)));
}

/**
 * True when the driver would send this JS number as a BSON int32.
 */
function isInt32(n: number): boolean {
  return Number.isInteger(n) && Math.abs(n) <= INT32_MAX && !Object.is(n, -0);
}

/**
 * Render a value the way the server prints BSON in error messages,
 * e.g. `{ a: [ 1, "x" ] }`, `1.5`, `2.0`, `nan`.
 */
export function formatServerValue(value: unknown): string {
  if (value === undefined) return 'undefined';
  if (value === null) return 'null';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'boolean') return String(value);
  if (typeof value === 'number') {
    if (isInt32(value)) return String(value);
    const s = formatServerNumber(value);
    return /^-?\d+$/.test(s) ? `${s}.0` : s;
  }
  if (Array.isArray(value)) {
    return value.length === 0 ? '[]' : `[ ${value.map(formatServerValue).join(', ')} ]`;
  }
  if (value instanceof Date) return `new Date(${value.getTime()})`;
  if (value instanceof RegExp) return `/${value.source}/${value.flags}`;
  if (isObjectIdLike(value)) return `ObjectId('${value.toHexString()}')`;
  if (typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>);
    if (entries.length === 0) return '{}';
    return `{ ${entries.map(([k, v]) => formatServerElement(k, v)).join(', ')} }`;
  }
  return String(value);
}

/**
 * Render a BSON element (`key: value`) the way the server prints it.
 */
export function formatServerElement(key: string, value: unknown): string {
  return `${key}: ${formatServerValue(value)}`;
}

/**
 * The server's type name for a value (as in "instead got type string").
 * A missing value is reported as `missing`.
 */
export function serverTypeName(value: unknown): string {
  if (value === undefined) return 'missing';
  if (value === null) return 'null';
  if (typeof value === 'string') return 'string';
  if (typeof value === 'boolean') return 'bool';
  if (typeof value === 'number') return isInt32(value) ? 'int' : 'double';
  if (Array.isArray(value)) return 'array';
  if (value instanceof Date) return 'date';
  if (value instanceof RegExp) return 'regex';
  if (isObjectIdLike(value)) return 'objectId';
  return 'object';
}

/** Planner match-type order used to sort predicates in a canonical query tree. */
const PREDICATE_ORDER: Record<string, number> = {
  $size: 4,
  $eq: 5,
  $lte: 6,
  $lt: 7,
  $gt: 8,
  $gte: 9,
  $regex: 10,
  $mod: 11,
  $exists: 12,
  $in: 13,
  $near: 100,
  $nearSphere: 100,
};

/**
 * Render a filter as the server's canonical query tree (as printed in
 * planner errors). Covers equality, comparison and $near predicates; other
 * operators are printed in the same `path $op value` form.
 */
function describeQueryTree(filter: Record<string, unknown>): string {
  const leaves: { rank: number; path: string; text: string }[] = [];
  for (const [path, value] of Object.entries(filter)) {
    if (path.startsWith('$')) continue;
    const isOps =
      value !== null &&
      typeof value === 'object' &&
      !Array.isArray(value) &&
      !(value instanceof Date) &&
      !(value instanceof RegExp) &&
      !isObjectIdLike(value) &&
      Object.keys(value).length > 0 &&
      Object.keys(value).every((k) => k.startsWith('$'));
    if (!isOps) {
      leaves.push({ rank: 5, path, text: `${path} $eq ${formatServerValue(value)}` });
      continue;
    }
    const ops = value as Record<string, unknown>;
    for (const [op, arg] of Object.entries(ops)) {
      if (op === '$maxDistance' || op === '$minDistance') continue;
      if (op === '$near' || op === '$nearSphere') {
        const spec = arg as Record<string, unknown> | null;
        const max =
          ops.$maxDistance ??
          (spec && !Array.isArray(spec) && typeof spec === 'object'
            ? spec.$maxDistance
            : undefined);
        const maxdist = typeof max === 'number' ? max : Number.MAX_VALUE;
        leaves.push({
          rank: 100,
          path,
          text: `GEONEAR  field=${path} maxdist=${formatServerNumber(maxdist, 6)} isNearSphere=${
            op === '$nearSphere' ? 1 : 0
          }`,
        });
        continue;
      }
      const rendered =
        op === '$in' && Array.isArray(arg)
          ? `[ ${arg.map(formatServerValue).join(' ')}]`
          : formatServerValue(arg);
      leaves.push({ rank: PREDICATE_ORDER[op] ?? 50, path, text: `${path} ${op} ${rendered}` });
    }
  }
  leaves.sort((a, b) => a.rank - b.rank || (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
  if (leaves.length === 0) return '$and';
  if (leaves.length === 1) return leaves[0].text;
  return ['$and', ...leaves.map((l) => `    ${l.text}`)].join('\n');
}

/**
 * Details of a find operation, as the server prints them in planner errors.
 */
export interface PlannerQueryDescription {
  namespace?: string;
  filter?: Record<string, unknown>;
  sort?: Record<string, unknown> | null;
  projection?: Record<string, unknown> | null;
  limit?: number | null;
  skip?: number | null;
  /** count and aggregate print the collation they ran with: `Collation: { locale: "simple" }`. */
  simpleCollation?: boolean;
}

/**
 * Build the server's "error processing query" planner error message.
 */
export function plannerErrorMessage(query: PlannerQueryDescription, cause: string): string {
  const limit = query.limit ? ` limit=${query.limit}` : '';
  const skip = query.skip ? ` skip=${query.skip}` : '';
  return (
    `error processing query: ns=${query.namespace ?? 'unknown'}${limit}${skip}` +
    `Tree: ${describeQueryTree(query.filter ?? {})}\n` +
    `Sort: ${formatServerValue(query.sort ?? {})}\n` +
    `Proj: ${formatServerValue(query.projection ?? {})}\n` +
    (query.simpleCollation ? 'Collation: { locale: "simple" }\n' : '') +
    ` planner returned error :: caused by :: ${cause}`
  );
}
