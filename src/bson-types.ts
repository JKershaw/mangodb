/**
 * The one place that decides what kind of BSON value something is.
 *
 * A value is classified by its `_bsontype` tag, with `instanceof` only as the fast path for
 * our own copy of the `bson` package. The `mongodb` driver (and any app dependency) may load
 * another copy of `bson`: its `ObjectId` is a different class with the same tag, so
 * `value instanceof ObjectId` is false for it. Nothing outside this file may test
 * `instanceof ObjectId`, `instanceof Binary` or duck-type on `toHexString`; a guard test
 * (`test/unit/bson-predicates.test.ts`) fails on it (MAN-68).
 *
 * This module imports only `bson`, so any other module can use it without a cycle.
 */
import {
  Binary,
  BSONRegExp,
  Decimal128,
  Double,
  Int32,
  Long,
  MaxKey,
  MinKey,
  ObjectId,
  Timestamp,
  deserialize,
  serialize,
} from 'bson';

/** The `_bsontype` tag of a value, or undefined if it has none. */
export function bsonTag(value: unknown): string | undefined {
  if (typeof value !== 'object' || value === null) return undefined;
  const tag = (value as { _bsontype?: unknown })._bsontype;
  return typeof tag === 'string' ? tag : undefined;
}

/** An ObjectId from any bson copy. The only ObjectId predicate: do not add another. */
export function isObjectIdLike(value: unknown): value is ObjectId {
  if (value instanceof ObjectId) return true;
  const tag = bsonTag(value);
  return tag === 'ObjectId' || tag === 'ObjectID';
}

/** A bson `Binary` (or `UUID`) from any bson copy. Does not include `Uint8Array`/`Buffer`. */
export function isBinaryLike(value: unknown): value is Binary {
  return value instanceof Binary || bsonTag(value) === 'Binary';
}

export function isDecimal128Like(value: unknown): value is Decimal128 {
  return value instanceof Decimal128 || bsonTag(value) === 'Decimal128';
}

export function isLongLike(value: unknown): value is Long {
  // Tag only: our own `Timestamp` is an `instanceof Long` too.
  return bsonTag(value) === 'Long';
}

export function isTimestampLike(value: unknown): value is Timestamp {
  return value instanceof Timestamp || bsonTag(value) === 'Timestamp';
}

export function isBSONRegExpLike(value: unknown): value is BSONRegExp {
  return value instanceof BSONRegExp || bsonTag(value) === 'BSONRegExp';
}

export function isMinKeyLike(value: unknown): value is MinKey {
  return value instanceof MinKey || bsonTag(value) === 'MinKey';
}

export function isMaxKeyLike(value: unknown): value is MaxKey {
  return value instanceof MaxKey || bsonTag(value) === 'MaxKey';
}

export function isInt32Like(value: unknown): value is Int32 {
  return value instanceof Int32 || bsonTag(value) === 'Int32';
}

export function isDoubleLike(value: unknown): value is Double {
  return value instanceof Double || bsonTag(value) === 'Double';
}

/**
 * Check whether a value is BSON binary data: a bson `Binary` from any copy, or a
 * `Uint8Array` (which includes Node's `Buffer`). The driver stores all of them as binData
 * and reads them back as a `Binary`.
 */
export function isBinaryValue(value: unknown): value is Binary | Uint8Array {
  return value instanceof Uint8Array || isBinaryLike(value);
}

/**
 * A value that has its own BSON type and no fields of its own that matter: it is a leaf
 * wherever code walks "objects". It is not a plain object, so it is never copied key by key.
 * Dates and RegExps are leaves too.
 */
export function isLeafValue(value: unknown): boolean {
  if (typeof value !== 'object' || value === null) return false;
  return (
    value instanceof Date ||
    value instanceof RegExp ||
    isBinaryValue(value) ||
    isObjectIdLike(value) ||
    isDecimal128Like(value) ||
    isLongLike(value) ||
    isTimestampLike(value) ||
    isBSONRegExpLike(value) ||
    isMinKeyLike(value) ||
    isMaxKeyLike(value) ||
    isInt32Like(value) ||
    isDoubleLike(value)
  );
}

/** The driver's `promoteLongs` bound: a Long within +-2^53 is returned as a number. */
const MAX_SAFE_LONG = Long.fromString('9007199254740992');
const MIN_SAFE_LONG = Long.fromString('-9007199254740992');

/** A Long as the driver returns it: a number when it fits in 2^53, else a `Long`. */
export function longToDriverValue(value: Long): number | Long {
  if (value.lessThanOrEqual(MAX_SAFE_LONG) && value.greaterThanOrEqual(MIN_SAFE_LONG)) {
    return value.toNumber();
  }
  // Always our own copy's class.
  return new Long(value.low, value.high, value.unsigned);
}

/** The BSON regex options the driver writes for a native RegExp (`i`, `s` for global, `m`). */
export function regExpOptions(value: RegExp): string {
  return (value.ignoreCase ? 'i' : '') + (value.global ? 's' : '') + (value.multiline ? 'm' : '');
}

/** A BSON regex as the driver reads it: a native RegExp, with the driver's flag mapping. */
export function regExpFromBson(pattern: string, options: string): RegExp {
  const out = deserialize(serialize({ v: new BSONRegExp(pattern, options) })).v;
  return out as RegExp;
}

/**
 * A copy of a leaf value as our own copy of bson's class, so the result never depends on
 * which copy the caller used. Int32, Double and a Long within 2^53 become numbers (what the
 * driver returns for them). Not for Date, Binary or ObjectId, which `cloneValue` copies itself.
 */
export function cloneTypedValue(value: unknown): unknown {
  if (isDecimal128Like(value)) return new Decimal128(Uint8Array.from(value.bytes));
  if (isLongLike(value) && !isTimestampLike(value)) return longToDriverValue(value);
  if (isTimestampLike(value)) return new Timestamp({ t: value.t, i: value.i });
  if (isBSONRegExpLike(value)) return regExpFromBson(value.pattern, value.options);
  if (value instanceof RegExp) return new RegExp(value.source, value.flags);
  if (isMinKeyLike(value)) return new MinKey();
  if (isMaxKeyLike(value)) return new MaxKey();
  if (isInt32Like(value) || isDoubleLike(value)) return value.value;
  return value;
}

/** A JS number, or an Int32/Double/Long that the driver would return as one; else undefined. */
function plainNumber(value: unknown): number | undefined {
  if (typeof value === 'number') return value;
  if (isInt32Like(value) || isDoubleLike(value)) return value.value;
  if (isLongLike(value)) {
    const out = longToDriverValue(value);
    return typeof out === 'number' ? out : undefined;
  }
  return undefined;
}

/**
 * Whether two values are the same value when at least one is a typed leaf (anything but a
 * plain scalar). Int32, Double and a Long within 2^53 equal the number they stand for, as
 * they do on the server; the other classes equal only their own kind. Ordering across the
 * numeric classes is the next change's (MAN-69).
 */
export function typedValuesEqual(a: unknown, b: unknown): boolean {
  const na = plainNumber(a);
  const nb = plainNumber(b);
  if (na !== undefined && nb !== undefined) return na === nb || (na !== na && nb !== nb);
  if (isDecimal128Like(a) && isDecimal128Like(b)) return a.toString() === b.toString();
  if (isTimestampLike(a) || isTimestampLike(b)) {
    return isTimestampLike(a) && isTimestampLike(b) && a.t === b.t && a.i === b.i;
  }
  if (isLongLike(a) && isLongLike(b)) {
    return a.low === b.low && a.high === b.high && a.unsigned === b.unsigned;
  }
  if (isBSONRegExpLike(a) && isBSONRegExpLike(b)) {
    return a.pattern === b.pattern && a.options === b.options;
  }
  if (a instanceof RegExp && b instanceof RegExp) {
    return a.source === b.source && a.flags === b.flags;
  }
  if (isMinKeyLike(a) && isMinKeyLike(b)) return true;
  if (isMaxKeyLike(a) && isMaxKeyLike(b)) return true;
  return false;
}
