/**
 * Query Analyzer for MangoDB index utilization.
 *
 * Analyzes query filters to determine if they can use an index,
 * and generates execution plans for index-based queries.
 */

import type { Filter, IndexInfo, Document } from './types.ts';

/**
 * Bounds for a range query on a single field.
 */
export interface RangeBounds {
  lower?: { value: unknown; inclusive: boolean };
  upper?: { value: unknown; inclusive: boolean };
}

/**
 * Plan for executing a query using an index.
 *
 * The index only narrows the candidates: the executor re-applies the whole
 * original filter to every candidate, exactly as a scan does. So a plan never
 * says what the index "already applied"; it only has to guarantee that the
 * lookup returns every document the filter could match (a superset).
 */
export interface IndexScanPlan {
  /** Name of the index to use */
  indexName: string;

  /**
   * Equality on a leading prefix of the index fields, in index order. May be
   * empty when the plan is a range on the first field.
   */
  equalityValues: unknown[];

  /** The index field right after the equality prefix, when the plan has a range */
  rangeField?: string;

  /** Bounds on `rangeField`; either side may be absent */
  rangeBounds?: RangeBounds;
}

/**
 * Non-indexable operators that force a full collection scan.
 */
const NON_INDEXABLE_OPERATORS = new Set([
  '$or',
  '$nor',
  '$not',
  '$text',
  '$where',
  '$expr',
  '$jsonSchema',
]);

/**
 * Range operators that can use index range scans.
 */
const RANGE_OPERATORS = new Set(['$gt', '$gte', '$lt', '$lte']);

/**
 * Whether a filter operand is a scalar the index can answer exactly.
 *
 * The index orders keys with one comparator and the matcher decides equality
 * and ranges its own way, so an operand is only planned where the index cannot
 * miss a document the matcher accepts: strings, numbers (not NaN), booleans,
 * valid dates and ObjectIds.
 * Not planned (left to the matcher on a scan): arrays and embedded documents
 * (whole-value and element-wise matching differ from key order), NaN, Binary,
 * regexes (a pattern, not a value; MAN-51), `undefined`, and anything else.
 * `null` is an equality operand only: `{ k: null }` also matches a missing
 * field, which the index stores as null, but `{ k: { $gt: null } }` is not
 * a range over a type bracket.
 */
function isIndexableOperand(value: unknown, allowNull: boolean): boolean {
  if (value === null) return allowNull;
  switch (typeof value) {
    case 'string':
    case 'boolean':
      return true;
    case 'number':
      return !Number.isNaN(value);
    case 'object':
      if (value instanceof Date) return !Number.isNaN(value.getTime());
      return isObjectIdLike(value);
    default:
      return false;
  }
}

/** An ObjectId from any bson copy. */
function isObjectIdLike(value: object): boolean {
  return (
    (value as { _bsontype?: unknown })._bsontype === 'ObjectId' ||
    (value as { _bsontype?: unknown })._bsontype === 'ObjectID'
  );
}

/** Whether a filter value is an operator object such as `{ $gt: 1 }`. */
function isOperatorObject(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === 'object' &&
    value !== null &&
    !Array.isArray(value) &&
    !(value instanceof Date) &&
    Object.keys(value).some((k) => k.startsWith('$'))
  );
}

/**
 * Extract range bounds from an operator object holding only range operators
 * with indexable operands, or null.
 *
 * `$gt` and `$gte` (or `$lt` and `$lte`) may both be given; the lookup uses one
 * of them. That is safe because the executor re-applies the full filter, which
 * enforces the other.
 */
function extractRangeBounds(value: Record<string, unknown>): RangeBounds | null {
  const keys = Object.keys(value);
  if (!keys.every((k) => RANGE_OPERATORS.has(k))) return null;
  if (!keys.every((k) => isIndexableOperand(value[k], false))) return null;

  const bounds: RangeBounds = {};
  if ('$gt' in value) {
    bounds.lower = { value: value.$gt, inclusive: false };
  } else if ('$gte' in value) {
    bounds.lower = { value: value.$gte, inclusive: true };
  }
  if ('$lt' in value) {
    bounds.upper = { value: value.$lt, inclusive: false };
  } else if ('$lte' in value) {
    bounds.upper = { value: value.$lte, inclusive: true };
  }
  return bounds.lower || bounds.upper ? bounds : null;
}

type FieldUsage = { type: 'equality'; value: unknown } | { type: 'range'; bounds: RangeBounds };

/**
 * How a field condition can use an index: equality on one exact value, a range
 * over one type, or null when it cannot.
 */
function getFieldIndexUsage(condition: unknown): FieldUsage | null {
  if (!isOperatorObject(condition)) {
    return isIndexableOperand(condition, true) ? { type: 'equality', value: condition } : null;
  }

  const keys = Object.keys(condition);
  if (keys.length === 1 && keys[0] === '$eq' && isIndexableOperand(condition.$eq, true)) {
    return { type: 'equality', value: condition.$eq };
  }
  // `$in` with one value is equality; longer lists stay a scan
  if (keys.length === 1 && keys[0] === '$in') {
    const list = condition.$in;
    if (Array.isArray(list) && list.length === 1 && isIndexableOperand(list[0], true)) {
      return { type: 'equality', value: list[0] };
    }
    return null;
  }

  const bounds = extractRangeBounds(condition);
  return bounds ? { type: 'range', bounds } : null;
}

/** The longest plan an index gives for these field conditions, or null. */
function planIndex(
  indexInfo: IndexInfo,
  fieldConditions: Map<string, unknown>
): { plan: IndexScanPlan; score: number } | null {
  const equalityValues: unknown[] = [];
  let rangeField: string | undefined;
  let rangeBounds: RangeBounds | undefined;
  let score = 0;

  // Equality on a prefix of the index fields, then optionally one range
  for (const field of Object.keys(indexInfo.key)) {
    if (!fieldConditions.has(field)) break;
    const usage = getFieldIndexUsage(fieldConditions.get(field));
    if (!usage) break;
    if (usage.type === 'equality') {
      equalityValues.push(usage.value);
      score += 10; // Equality is highly selective
    } else {
      rangeField = field;
      rangeBounds = usage.bounds;
      score += 5;
      break; // Fields after a range are not narrowed by it
    }
  }

  if (equalityValues.length === 0 && !rangeField) return null;

  // A unique `_id` match is the best one there is
  if (indexInfo.name === '_id_') score += 2;

  return {
    plan: { indexName: indexInfo.name, equalityValues, rangeField, rangeBounds },
    score,
  };
}

/**
 * Analyze a query filter and determine the best index to use.
 *
 * Only top-level field conditions are planned. A plan is chosen only when its
 * lookup is a superset of what the filter matches; the executor then applies
 * the whole filter to the candidates (see IndexScanPlan).
 *
 * @param filter - The query filter
 * @param indexes - Indexes whose data is usable (see IndexManager.builtIndexInfos)
 * @returns An execution plan if an index can be used, null for full scan
 */
export function analyzeQuery(filter: Filter<Document>, indexes: IndexInfo[]): IndexScanPlan | null {
  // Empty filter = full scan (need all documents anyway)
  if (!filter || Object.keys(filter).length === 0) {
    return null;
  }

  // Check for non-indexable operators at top level
  for (const key of Object.keys(filter)) {
    if (NON_INDEXABLE_OPERATORS.has(key)) {
      return null;
    }
  }

  // Field conditions are ANDed with everything else in the filter, so each
  // can narrow candidates on its own. `$and` and other `$` keys are left to
  // the full filter the executor applies.
  const fieldConditions = new Map<string, unknown>();
  for (const [key, value] of Object.entries(filter)) {
    if (!key.startsWith('$')) fieldConditions.set(key, value);
  }

  if (fieldConditions.size === 0) {
    return null;
  }

  let best: { plan: IndexScanPlan; score: number } | null = null;

  for (const indexInfo of indexes) {
    // Skip special index types for now
    const indexValues = Object.values(indexInfo.key);
    if (indexValues.some((v) => v === 'text' || v === '2d' || v === '2dsphere' || v === 'hashed')) {
      continue;
    }

    // Skip hidden indexes
    if (indexInfo.hidden) {
      continue;
    }

    // Skip sparse indexes - they exclude documents missing the indexed field,
    // so using them for general queries could return incomplete results
    if (indexInfo.sparse) {
      continue;
    }

    // Skip partial indexes - they only include documents matching the filter expression,
    // so using them for general queries could return incomplete results
    if (indexInfo.partialFilterExpression) {
      continue;
    }

    const candidate = planIndex(indexInfo, fieldConditions);
    if (candidate && (!best || candidate.score > best.score)) {
      best = candidate;
    }
  }

  return best ? best.plan : null;
}
