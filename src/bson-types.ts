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

/** A bson `Code` (JavaScript, with or without scope) from any bson copy. */
export function isCodeLike(value: unknown): boolean {
  return bsonTag(value) === 'Code';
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

/**
 * Normalise binary data to its bytes and BSON subtype.
 * A plain `Uint8Array`/`Buffer` is subtype 0 (generic), as in the driver.
 */
export function binaryParts(value: Binary | Uint8Array): { bytes: Uint8Array; subType: number } {
  if (value instanceof Uint8Array) {
    return { bytes: value, subType: Binary.SUBTYPE_DEFAULT };
  }
  // Binary.buffer can be larger than the payload; `position` is its length.
  return { bytes: value.buffer.subarray(0, value.position), subType: value.sub_type };
}

// ---------------------------------------------------------------------------------------
// The one BSON order (MAN-69)
//
// Index keys, sort, the matcher's range operators, aggregation comparisons and the update
// operators `$min`/`$max` all order values through `compare` below. There is no second table:
// a new value type gets a rank in `typeRank` and a branch in `compare`, and every caller
// follows. The order is MongoDB's, see
// https://www.mongodb.com/docs/manual/reference/bson-type-comparison-order/
// ---------------------------------------------------------------------------------------

/** MinKey, below everything. */
export const MIN_KEY_RANK = 1;
/** Rank of null and a missing value, which share one place in the order. */
export const NULL_RANK = 2;
/** Rank of the numbers: JS numbers, Int32, Double, Long and Decimal128 are one bracket. */
const NUMBER_RANK = 3;
const STRING_RANK = 4;
const OBJECT_RANK = 5;
export const ARRAY_RANK = 6;
const BINARY_RANK = 7;
const OBJECT_ID_RANK = 8;
const BOOLEAN_RANK = 9;
const DATE_RANK = 10;
const TIMESTAMP_RANK = 11;
/** A regex: a native RegExp or a BSONRegExp. */
export const REGEX_RANK = 12;
/** MaxKey, above everything. */
export const MAX_KEY_RANK = 13;

/**
 * A value's place in the BSON type order: MinKey 1, null 2, numbers 3, string 4, object 5,
 * array 6, BinData 7, ObjectId 8, boolean 9, Date 10, Timestamp 11, regex 12, MaxKey 13.
 * Two values are comparable (by range operators) exactly when their ranks are equal.
 */
export function typeRank(value: unknown): number {
  if (value === null || value === undefined) return NULL_RANK;
  switch (typeof value) {
    case 'number':
    case 'bigint':
      return NUMBER_RANK;
    case 'string':
      return STRING_RANK;
    case 'boolean':
      return BOOLEAN_RANK;
    case 'object':
      break;
    default:
      return MAX_KEY_RANK;
  }
  if (Array.isArray(value)) return ARRAY_RANK;
  if (value instanceof Date) return DATE_RANK;
  if (value instanceof RegExp) return REGEX_RANK;
  if (value instanceof Uint8Array) return BINARY_RANK;
  switch (bsonTag(value)) {
    case 'ObjectId':
    case 'ObjectID':
      return OBJECT_ID_RANK;
    case 'Binary':
      return BINARY_RANK;
    case 'Decimal128':
    case 'Long':
    case 'Int32':
    case 'Double':
      return NUMBER_RANK;
    case 'Timestamp':
      return TIMESTAMP_RANK;
    case 'BSONRegExp':
      return REGEX_RANK;
    case 'MinKey':
      return MIN_KEY_RANK;
    case 'MaxKey':
      return MAX_KEY_RANK;
    default:
      return OBJECT_RANK; // an embedded document
  }
}

/** Binary data in MongoDB's order: length first, then subtype, then the bytes. */
export function compareBinary(a: Binary | Uint8Array, b: Binary | Uint8Array): number {
  const pa = binaryParts(a);
  const pb = binaryParts(b);
  if (pa.bytes.length !== pb.bytes.length) return pa.bytes.length < pb.bytes.length ? -1 : 1;
  if (pa.subType !== pb.subType) return pa.subType < pb.subType ? -1 : 1;
  const cmp = Buffer.compare(pa.bytes, pb.bytes);
  return cmp < 0 ? -1 : cmp > 0 ? 1 : 0;
}

/** A number as an exact decimal: `sign * coef * 10^exp`, or NaN, or an infinity. */
interface ExactNumber {
  nan: boolean;
  /** -1 or 1 for an infinity, else 0 */
  inf: number;
  /** -1, 0 (zero, either sign) or 1 */
  sign: number;
  coef: bigint;
  exp: number;
}

const NAN_EXACT: ExactNumber = { nan: true, inf: 0, sign: 0, coef: 0n, exp: 0 };
const bitsView = new DataView(new ArrayBuffer(8));

/** The exact value of a double: every double is a finite decimal (`m * 5^k * 10^-k`). */
function exactDouble(d: number): ExactNumber {
  if (d !== d) return NAN_EXACT;
  if (d === Infinity || d === -Infinity) {
    return { nan: false, inf: d > 0 ? 1 : -1, sign: d > 0 ? 1 : -1, coef: 0n, exp: 0 };
  }
  if (d === 0) return { nan: false, inf: 0, sign: 0, coef: 0n, exp: 0 };
  const sign = d < 0 ? -1 : 1;
  if (Number.isSafeInteger(d)) {
    return { nan: false, inf: 0, sign, coef: BigInt(Math.abs(d)), exp: 0 };
  }
  bitsView.setFloat64(0, Math.abs(d));
  const bits = bitsView.getBigUint64(0);
  const biased = Number((bits >> 52n) & 0x7ffn);
  let mantissa = bits & ((1n << 52n) - 1n);
  let exp2: number;
  if (biased === 0) {
    exp2 = -1074;
  } else {
    mantissa |= 1n << 52n;
    exp2 = biased - 1075;
  }
  if (exp2 >= 0) return { nan: false, inf: 0, sign, coef: mantissa << BigInt(exp2), exp: 0 };
  return { nan: false, inf: 0, sign, coef: mantissa * 5n ** BigInt(-exp2), exp: exp2 };
}

const DECIMAL_TEXT = /^(-)?(\d+)(?:\.(\d+))?(?:E([+-]?\d+))?$/;

function exactNumber(value: unknown): ExactNumber {
  if (typeof value === 'number') return exactDouble(value);
  if (typeof value === 'bigint') return exactBigInt(value);
  if (isInt32Like(value) || isDoubleLike(value)) return exactDouble(value.value);
  if (isLongLike(value)) return exactBigInt(BigInt(value.toString()));
  // Decimal128: its canonical text is an exact decimal
  const text = (value as Decimal128).toString();
  if (text === 'NaN' || text === '-NaN') return NAN_EXACT;
  if (text === 'Infinity' || text === '-Infinity') {
    const inf = text[0] === '-' ? -1 : 1;
    return { nan: false, inf, sign: inf, coef: 0n, exp: 0 };
  }
  const m = DECIMAL_TEXT.exec(text);
  if (!m) return NAN_EXACT;
  const frac = m[3] ?? '';
  const coef = BigInt(m[2] + frac);
  const exp = (m[4] === undefined ? 0 : Number(m[4])) - frac.length;
  return { nan: false, inf: 0, sign: coef === 0n ? 0 : m[1] ? -1 : 1, coef, exp };
}

function exactBigInt(n: bigint): ExactNumber {
  if (n === 0n) return { nan: false, inf: 0, sign: 0, coef: 0n, exp: 0 };
  return { nan: false, inf: 0, sign: n < 0n ? -1 : 1, coef: n < 0n ? -n : n, exp: 0 };
}

/**
 * Exact order of two numbers of any class. NaN is below every number (and equal to NaN),
 * `-0` equals `0`, and `Long 2^53+1` is above the double `2^53`: nothing is rounded to a
 * double or to 15 digits, as on the server.
 */
function compareNumbers(a: unknown, b: unknown): number {
  const x = exactNumber(a);
  const y = exactNumber(b);
  if (x.nan || y.nan) return x.nan === y.nan ? 0 : x.nan ? -1 : 1;
  if (x.inf !== 0 || y.inf !== 0) return x.inf === y.inf ? 0 : x.inf < y.inf ? -1 : 1;
  if (x.sign !== y.sign) return x.sign < y.sign ? -1 : 1;
  if (x.sign === 0) return 0;
  // Same sign, finite and non-zero: compare magnitudes, then flip for negatives.
  const magnitude = compareMagnitude(x, y);
  return x.sign < 0 ? 0 - magnitude : magnitude;
}

function compareMagnitude(x: ExactNumber, y: ExactNumber): number {
  const xd = x.coef.toString().length + x.exp;
  const yd = y.coef.toString().length + y.exp;
  if (xd !== yd) return xd < yd ? -1 : 1;
  let cx = x.coef;
  let cy = y.coef;
  if (x.exp > y.exp) cx *= 10n ** BigInt(x.exp - y.exp);
  else if (y.exp > x.exp) cy *= 10n ** BigInt(y.exp - x.exp);
  return cx < cy ? -1 : cx > cy ? 1 : 0;
}

function sign(n: number): number {
  return n < 0 ? -1 : n > 0 ? 1 : 0;
}

/** A regex as `[pattern, options]`: a BSON regex, or a native RegExp with the driver's flags. */
function regexParts(value: unknown): [string, string] {
  if (value instanceof RegExp) return [value.source, regExpOptions(value)];
  const re = value as BSONRegExp;
  return [re.pattern, re.options];
}

/**
 * Strings in the server's order: UTF-8 bytes, which is code point order. JS `<` compares UTF-16
 * code units, which puts a supplementary character (a surrogate pair, 0xD800-0xDFFF) below a
 * BMP character in 0xE000-0xFFFF. Shift the surrogates above them for the first difference.
 */
function compareStrings(a: string, b: string): number {
  if (a === b) return 0;
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    let ca = a.charCodeAt(i);
    let cb = b.charCodeAt(i);
    if (ca === cb) continue;
    if (ca >= 0xd800 && cb >= 0xd800) {
      ca = ca >= 0xe000 ? ca - 0x800 : ca + 0x2000;
      cb = cb >= 0xe000 ? cb - 0x800 : cb + 0x2000;
    }
    return ca < cb ? -1 : 1;
  }
  return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
}

function compareDocuments(a: object, b: object): number {
  // Field by field: the value's type, then the field name, then the value; the shorter
  // document is first when one is a prefix of the other.
  const ka = Object.keys(a);
  const kb = Object.keys(b);
  const n = Math.min(ka.length, kb.length);
  for (let i = 0; i < n; i++) {
    const va = (a as Record<string, unknown>)[ka[i]];
    const vb = (b as Record<string, unknown>)[kb[i]];
    const ra = typeRank(va);
    const rb = typeRank(vb);
    if (ra !== rb) return ra < rb ? -1 : 1;
    const byName = compareStrings(ka[i], kb[i]);
    if (byName !== 0) return byName;
    const byValue = compare(va, vb);
    if (byValue !== 0) return byValue;
  }
  return ka.length === kb.length ? 0 : ka.length < kb.length ? -1 : 1;
}

function compareArrays(a: unknown[], b: unknown[]): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const cmp = compare(a[i], b[i]);
    if (cmp !== 0) return cmp;
  }
  return a.length === b.length ? 0 : a.length < b.length ? -1 : 1;
}

/**
 * The BSON order: -1, 0 or 1. A total order over every value (NaN first among the numbers,
 * null and undefined equal), so a sort or a binary search over mixed keys is sound.
 * Different ranks order by rank; the same rank by value.
 */
export function compare(a: unknown, b: unknown): number {
  // The fast path: every index build and binary search runs through it.
  if (typeof a === 'number' && typeof b === 'number') {
    if (a < b) return -1;
    if (a > b) return 1;
    if (a === b) return 0;
    return a !== a ? (b !== b ? 0 : -1) : 1; // NaN is below every number
  }
  if (typeof a === 'string' && typeof b === 'string') return compareStrings(a, b);

  const ra = typeRank(a);
  const rb = typeRank(b);
  if (ra !== rb) return ra < rb ? -1 : 1;

  switch (ra) {
    case NUMBER_RANK:
      return compareNumbers(a, b);
    case STRING_RANK:
      return compareStrings(a as string, b as string);
    case OBJECT_RANK:
      return compareDocuments(a as object, b as object);
    case ARRAY_RANK:
      return compareArrays(a as unknown[], b as unknown[]);
    case BINARY_RANK:
      return compareBinary(a as Binary | Uint8Array, b as Binary | Uint8Array);
    case OBJECT_ID_RANK:
      return compareStrings((a as ObjectId).toHexString(), (b as ObjectId).toHexString());
    case BOOLEAN_RANK:
      return a === b ? 0 : a ? 1 : -1;
    case DATE_RANK: {
      // An invalid Date is before every Date, as the index has always put it
      const ta = (a as Date).getTime();
      const tb = (b as Date).getTime();
      if (ta !== ta || tb !== tb) return ta !== ta ? (tb !== tb ? 0 : -1) : 1;
      return ta < tb ? -1 : ta > tb ? 1 : 0;
    }
    case TIMESTAMP_RANK: {
      const ta = a as Timestamp;
      const tb = b as Timestamp;
      return ta.t !== tb.t ? (ta.t < tb.t ? -1 : 1) : sign(ta.i - tb.i);
    }
    case REGEX_RANK: {
      const [pa, oa] = regexParts(a);
      const [pb, ob] = regexParts(b);
      return compareStrings(pa, pb) || compareStrings(oa, ob);
    }
    default:
      // null/undefined, MinKey, MaxKey: one value per rank
      return 0;
  }
}

/** Whether a value is NaN, as a JS number or a Decimal128 (the Int32/Double/Long cannot be). */
export function isNaNValue(value: unknown): boolean {
  if (typeof value === 'number') return value !== value;
  if (isDoubleLike(value)) return value.value !== value.value;
  if (isDecimal128Like(value)) return exactNumber(value).nan;
  return false;
}
