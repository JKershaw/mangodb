/**
 * Query matching logic for MongoDB-compatible filters.
 */
import {
  isBinaryValue,
  isBSONRegExpLike,
  isCodeLike,
  isDecimal128Like,
  isDoubleLike,
  isInt32Like,
  isLongLike,
  isMaxKeyLike,
  isMinKeyLike,
  isNaNValue,
  isObjectIdLike,
  isTimestampLike,
  compare,
  typeRank,
  MAX_KEY_RANK,
  MIN_KEY_RANK,
  REGEX_RANK,
} from './bson-types.ts';
import type { BSONRegExp } from 'bson';
import type { Document, Filter, QueryOperators } from './types.ts';
import { getOwn, getValuesByPath, getValueByPath, valuesEqual } from './document-utils.ts';
import { evaluateExpression } from './aggregation/index.ts';
import { EXPRESSION_SCOPE, prepareExpression, type Scope } from './aggregation/parse.ts';
import {
  evaluateGeoWithin,
  evaluateGeoIntersects,
  extractNearQuery,
  parseNearSpec,
  validateGeoWithinShape,
  validateGeoIntersectsShape,
} from './geo/index.ts';
import { validateDocument, checkJsonSchema } from './schema/index.ts';
import type { MongoJSONSchema } from './schema/types.ts';
import { MongoServerError } from './errors.ts';
import { assertPrepared, markPrepared } from './parse-tripwire.ts';
import { assertSafeRegex } from './regex-guard.ts';
import { formatServerElement, formatServerNumber, serverTypeName } from './utils.ts';
import { formatBsonDocument } from './bson-format.ts';

// BSON type name to numeric code mapping (exported for schema validation)
export const BSON_TYPE_ALIASES: Record<string, number> = {
  double: 1,
  string: 2,
  object: 3,
  array: 4,
  binData: 5,
  undefined: 6,
  objectId: 7,
  bool: 8,
  date: 9,
  null: 10,
  regex: 11,
  dbPointer: 12,
  javascript: 13,
  symbol: 14,
  javascriptWithScope: 15,
  int: 16,
  timestamp: 17,
  long: 18,
  decimal: 19,
  minKey: -1,
  maxKey: 127,
};

// Special "number" alias matches these types (exported for schema validation)
export const NUMBER_TYPE_CODES = new Set([
  BSON_TYPE_ALIASES.double,
  BSON_TYPE_ALIASES.int,
  BSON_TYPE_ALIASES.long,
  BSON_TYPE_ALIASES.decimal,
]);

// Valid numeric type codes (exported for schema validation)
export const VALID_TYPE_CODES = new Set(Object.values(BSON_TYPE_ALIASES));

/**
 * Get the BSON type code for a JavaScript value.
 */
export function getBSONTypeCode(value: unknown): number {
  if (value === undefined) return BSON_TYPE_ALIASES.undefined;
  if (value === null) return BSON_TYPE_ALIASES.null;
  if (typeof value === 'string') return BSON_TYPE_ALIASES.string;
  if (typeof value === 'boolean') return BSON_TYPE_ALIASES.bool;
  if (typeof value === 'number') {
    // In JavaScript, we can distinguish integers from floats
    return Number.isInteger(value) ? BSON_TYPE_ALIASES.int : BSON_TYPE_ALIASES.double;
  }
  if (Array.isArray(value)) return BSON_TYPE_ALIASES.array;
  if (value instanceof Date) return BSON_TYPE_ALIASES.date;
  if (value instanceof RegExp) return BSON_TYPE_ALIASES.regex;
  if (isBinaryValue(value)) return BSON_TYPE_ALIASES.binData;
  if (isObjectIdLike(value)) return BSON_TYPE_ALIASES.objectId;
  if (isDecimal128Like(value)) return BSON_TYPE_ALIASES.decimal;
  if (isLongLike(value)) return BSON_TYPE_ALIASES.long;
  if (isTimestampLike(value)) return BSON_TYPE_ALIASES.timestamp;
  if (isBSONRegExpLike(value)) return BSON_TYPE_ALIASES.regex;
  if (isMinKeyLike(value)) return BSON_TYPE_ALIASES.minKey;
  if (isMaxKeyLike(value)) return BSON_TYPE_ALIASES.maxKey;
  if (isInt32Like(value)) return BSON_TYPE_ALIASES.int;
  if (isDoubleLike(value)) return BSON_TYPE_ALIASES.double;
  if (typeof value === 'object') return BSON_TYPE_ALIASES.object;
  return -999; // unknown type (should not happen)
}

/**
 * Resolve a $type / bsonType specifier to a numeric BSON type code,
 * rejecting it the way the server does.
 */
function parseTypeSpec(typeSpec: unknown): number {
  // "number" is a valid alias without a single type code (handled by callers)
  if (typeSpec === 'number') return NaN;
  if (typeof typeSpec === 'string') {
    if (!Object.hasOwn(BSON_TYPE_ALIASES, typeSpec)) {
      throw new MongoServerError(`Unknown type name alias: ${typeSpec}`, 2);
    }
    return BSON_TYPE_ALIASES[typeSpec];
  }
  if (typeof typeSpec === 'number') {
    if (typeSpec === 0) {
      throw new MongoServerError('Invalid numerical type code: 0. Instead use {$exists:false}.', 2);
    }
    if (!VALID_TYPE_CODES.has(typeSpec)) {
      throw new MongoServerError(`Invalid numerical type code: ${formatServerNumber(typeSpec)}`, 2);
    }
    return typeSpec;
  }
  throw new MongoServerError('type must be represented as a number or a string', 14);
}

/**
 * Check if a value matches a BSON type specification.
 */
export function matchesBSONType(value: unknown, typeSpec: string | number): boolean {
  // Handle "number" alias specially
  if (typeSpec === 'number') {
    const valueType = getBSONTypeCode(value);
    return NUMBER_TYPE_CODES.has(valueType);
  }

  // Convert string alias to numeric code
  const targetCode = parseTypeSpec(typeSpec);

  const valueType = getBSONTypeCode(value);

  return valueType === targetCode;
}

/**
 * Check if a value is valid for bitwise operations.
 * Only numbers (int, double) are valid.
 */
function isValidBitwiseValue(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value);
}

const TWO_POW_63 = 2 ** 63;
const INT32_MAX = 2147483647;

/**
 * Check that a numeric argument is a usable non-negative integer, returning
 * the server's complaint (about the rendered element) when it isn't.
 */
function nonNegativeIntegerError(n: number, element: string, int32: boolean): string | null {
  if (Number.isNaN(n)) return `Expected an integer, but found NaN in: ${element}`;
  if (!Number.isFinite(n) || n >= TWO_POW_63 || n < -TWO_POW_63) {
    return `Cannot represent as a 64-bit integer: ${element}`;
  }
  if (!Number.isInteger(n)) return `Expected an integer: ${element}`;
  if (n < 0) return `Expected a non-negative number in: ${element}`;
  if (int32 && n > INT32_MAX) return `Cannot represent ${element} in an int`;
  return null;
}

/**
 * Parse a bitwise operator argument into an array of bit positions.
 * Supports:
 * - Position array: [0, 2, 5] - bit positions to check
 * - Numeric bitmask: 50 - converts to bit positions based on set bits
 */
function parseBitOperatorArgument(value: unknown, opName: string, path: string): number[] {
  // Handle position array
  if (Array.isArray(value)) {
    const positions: number[] = [];
    value.forEach((item, i) => {
      const element = formatServerElement(String(i), item);
      if (typeof item !== 'number') {
        throw new MongoServerError(
          `Failed to parse bit position. Expected a number in: ${element}`,
          2
        );
      }
      const error = nonNegativeIntegerError(item, element, true);
      if (error) {
        throw new MongoServerError(`Failed to parse bit position. ${error}`, 2);
      }
      positions.push(item);
    });
    return positions;
  }

  // Handle numeric bitmask
  if (typeof value === 'number') {
    const error = nonNegativeIntegerError(value, formatServerElement(opName, value), false);
    if (error) {
      throw new MongoServerError(error, 9);
    }
    // Convert bitmask to array of bit positions
    const positions: number[] = [];
    let mask = value;
    let pos = 0;
    while (mask > 0) {
      if (mask % 2 === 1) {
        positions.push(pos);
      }
      mask = Math.floor(mask / 2);
      pos++;
    }
    return positions;
  }

  throw new MongoServerError(
    `${path || '(None)'} takes an Array, a number, or a BinData but received: ${formatServerElement(opName, value)}`,
    2
  );
}

/**
 * Check if a specific bit is set in a number.
 * Uses BigInt for accurate bit operations on large numbers and handles negative numbers.
 */
function isBitSet(value: number, position: number): boolean {
  // For JavaScript numbers, we need to handle both positive and negative numbers
  // Negative numbers use two's complement representation
  // JavaScript bitwise operators work on 32-bit integers, so we use BigInt for positions > 30

  if (position < 31) {
    // Use standard bitwise operations for positions within 32-bit range
    // For negative numbers, JavaScript automatically uses two's complement
    const intValue = Math.trunc(value);
    return ((intValue >> position) & 1) === 1;
  } else {
    // Use BigInt for larger bit positions
    // BigInt properly handles two's complement for negative numbers
    const bigValue = BigInt(Math.trunc(value));
    const bigPos = BigInt(position);
    return ((bigValue >> bigPos) & 1n) === 1n;
  }
}

/**
 * Bitwise operator modes for evaluateBitwiseOperator.
 */
type BitwiseMode = 'allSet' | 'allClear' | 'anySet' | 'anyClear';

/**
 * Evaluate a bitwise operator against a document value.
 * Consolidates the shared logic for $bitsAllSet, $bitsAllClear, $bitsAnySet, $bitsAnyClear.
 */
function evaluateBitwiseOperator(
  docValue: unknown,
  opValue: unknown,
  opName: string,
  mode: BitwiseMode,
  path: string
): boolean {
  const bitPositions = parseBitOperatorArgument(opValue, opName, path);

  // For "any" modes, empty bit positions means no match
  if ((mode === 'anySet' || mode === 'anyClear') && bitPositions.length === 0) {
    return false;
  }

  // For arrays, check if any element matches
  const valuesToCheck = Array.isArray(docValue) ? docValue : [docValue];

  for (const val of valuesToCheck) {
    if (!isValidBitwiseValue(val)) continue;

    const numValue = val as number;
    let matches: boolean;

    switch (mode) {
      case 'allSet':
        matches = bitPositions.every((pos) => isBitSet(numValue, pos));
        break;
      case 'allClear':
        matches = bitPositions.every((pos) => !isBitSet(numValue, pos));
        break;
      case 'anySet':
        matches = bitPositions.some((pos) => isBitSet(numValue, pos));
        break;
      case 'anyClear':
        matches = bitPositions.some((pos) => !isBitSet(numValue, pos));
        break;
    }

    if (matches) return true;
  }

  return false;
}

/**
 * Check if an object contains query operators (keys starting with $).
 *
 * @description Determines whether a value is an object where all keys are MongoDB query operators.
 * Query operators are identified by keys that start with a dollar sign ($).
 * Returns false for null, arrays, or non-object values.
 *
 * @param value - The value to check
 * @returns True if the value is an object with all keys starting with $, false otherwise
 *
 * @example
 * isOperatorObject({ $gt: 5, $lt: 10 }) // true
 * isOperatorObject({ age: 25 }) // false
 * isOperatorObject(null) // false
 * isOperatorObject([1, 2, 3]) // false
 */
export function isOperatorObject(value: unknown): value is QueryOperators {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return false;
  }
  const keys = Object.keys(value as object);
  return keys.length > 0 && keys.every((k) => k.startsWith('$'));
}

/** A RegExp filter value against one document value: a pattern for a string, equal to a regex. */
function regexMatchesValue(
  value: unknown,
  filter: RegExp | BSONRegExp,
  regexIsValue: boolean
): boolean {
  if (typeRank(value) === REGEX_RANK) return valuesEqual(value, filter);
  return !regexIsValue && typeof value === 'string' && toRegExp(filter).test(value);
}

/** A filter operand that is a regex: a native RegExp or a BSONRegExp from any bson copy. */
function isRegexOperand(value: unknown): value is RegExp | BSONRegExp {
  return value instanceof RegExp || isBSONRegExpLike(value);
}

/** The RegExp that tests strings for a regex operand (a BSONRegExp's options are the server's). */
function toRegExp(value: RegExp | BSONRegExp): RegExp {
  return value instanceof RegExp ? value : compileRegex(value.pattern, value.options);
}

/**
 * The values a filter operand is tested against: the field value itself and, when it is an
 * array, each of its elements (the server's "the value or any element" rule). A value met as an
 * `$elemMatch` element (or `$pull` condition target) is one value: no descent into it.
 */
function candidatesOf(docValue: unknown, asElement: boolean): unknown[] {
  return asElement || !Array.isArray(docValue) ? [docValue] : [docValue, ...docValue];
}

/**
 * Check if a document value matches any value in the $in array.
 * Supports RegExp objects in the $in array for pattern matching.
 */
function matchesIn(docValue: unknown, inValues: unknown[], asElement = false): boolean {
  const testValue = (dv: unknown, iv: unknown): boolean => {
    // Handle RegExp in $in array
    if (isRegexOperand(iv)) {
      return regexMatchesValue(dv, iv, false);
    }
    // Handle null in $in array - should match null OR undefined (missing fields)
    // This matches MongoDB behavior where { field: { $in: [null] } } matches
    // both documents with field: null AND documents where field is missing
    if (iv === null) {
      return dv === null || dv === undefined;
    }
    return valuesEqual(dv, iv);
  };

  return candidatesOf(docValue, asElement).some((dv) => inValues.some((iv) => testValue(dv, iv)));
}

/**
 * Check if a document value matches a single filter value: the value, or any element of an
 * array value, equals it (an array operand equals the whole array or an array element).
 * Handles RegExp filter values for pattern matching.
 */
function matchesSingleValue(
  docValue: unknown,
  filterValue: unknown,
  regexIsValue = false,
  asElement = false
): boolean {
  return candidatesOf(docValue, asElement).some((dv) => {
    if (filterValue === null) return dv === null || dv === undefined;
    // A RegExp filter value is a pattern for strings, and equal to a stored regex.
    // `$eq` takes it as the value only (as the server does).
    if (isRegexOperand(filterValue)) return regexMatchesValue(dv, filterValue, regexIsValue);
    return valuesEqual(dv, filterValue);
  });
}

/**
 * Check if an array element matches an $elemMatch condition.
 * The condition can contain field queries (for objects) or operators (for primitives).
 * Also supports logical operators ($and, $or, $nor) at the element level.
 */
function matchesElemMatchCondition(element: unknown, condition: Record<string, unknown>): boolean {
  // The `$` operators of one condition are one operator object (`{$regex, $options}` is one
  // test, not two), evaluated together once the logical operators and fields have passed.
  const operators: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(condition)) {
    if (key === '$and') {
      // Handle $and inside $elemMatch
      checkLogicalArgument('$and', value);
      for (const subCondition of value) {
        if (!matchesElemMatchCondition(element, subCondition as Record<string, unknown>)) {
          return false;
        }
      }
    } else if (key === '$or') {
      // Handle $or inside $elemMatch
      checkLogicalArgument('$or', value);
      let anyMatch = false;
      for (const subCondition of value) {
        if (matchesElemMatchCondition(element, subCondition as Record<string, unknown>)) {
          anyMatch = true;
          break;
        }
      }
      if (!anyMatch) return false;
    } else if (key === '$nor') {
      // Handle $nor inside $elemMatch
      checkLogicalArgument('$nor', value);
      for (const subCondition of value) {
        if (matchesElemMatchCondition(element, subCondition as Record<string, unknown>)) {
          return false;
        }
      }
    } else if (key.startsWith('$')) {
      checkElemMatchKey(key);
      operators[key] = value;
    } else {
      if (element === null || typeof element !== 'object' || Array.isArray(element)) {
        return false;
      }
      const elemObj = element as Record<string, unknown>;
      const fieldValue = getValueByPath(elemObj, key);

      if (isOperatorObject(value)) {
        if (!matchesOperators(fieldValue, value as QueryOperators, key)) {
          return false;
        }
      } else {
        if (!matchesSingleValue(fieldValue, value)) {
          return false;
        }
      }
    }
  }
  if (
    Object.keys(operators).length > 0 &&
    !matchesOperators(element, operators as QueryOperators, '', true)
  ) {
    return false;
  }
  return true;
}

/**
 * Order of a document value against the operand of `$gt`/`$gte`/`$lt`/`$lte`: NaN when they
 * cannot match, as on the server.
 */
function compareRange(docValue: unknown, opValue: unknown): number {
  // MinKey and MaxKey are not bracketed: `$lt: MaxKey` matches every other type
  const opRank = typeRank(opValue);
  if (opRank === MIN_KEY_RANK || opRank === MAX_KEY_RANK) return compare(docValue, opValue);
  // NaN is comparable only with NaN here, though it has a place in the order (below every number)
  const docNaN = isNaNValue(docValue);
  const opNaN = isNaNValue(opValue);
  if (docNaN || opNaN) return docNaN && opNaN ? 0 : NaN;
  // Type-bracketed: only a value of the operand's rank is comparable (null and missing share a rank)
  if (typeRank(docValue) !== opRank) return NaN;
  return compare(docValue, opValue);
}

/**
 * One range operator against a document value, with the server's array rule: a scalar operand
 * matches an array field when any element does; an array operand matches the whole array or an
 * element that is itself an array.
 */
function matchesRange(
  docValue: unknown,
  opValue: unknown,
  test: (cmp: number) => boolean,
  asElement = false
): boolean {
  const one = (v: unknown): boolean => {
    const cmp = compareRange(v, opValue);
    return !isNaN(cmp) && test(cmp);
  };
  if (asElement || !Array.isArray(docValue)) return one(docValue);
  if (Array.isArray(opValue)) {
    return one(docValue) || docValue.some((e) => Array.isArray(e) && one(e));
  }
  return docValue.some(one);
}

/**
 * Check if a value matches query operators.
 *
 * @description Evaluates whether a document value satisfies all specified MongoDB query operators.
 * Supports comparison operators ($eq, $ne, $gt, $gte, $lt, $lte), array operators
 * ($in, $nin, $all, $elemMatch), existence checks ($exists), size checks ($size),
 * and negation ($not). Logical operators ($and, $or, $nor) are not supported at this level
 * and will throw an error.
 *
 * @param docValue - The value from the document to test
 * @param operators - An object containing MongoDB query operators
 * @param path - The field path the operators apply to (used in error messages)
 * @returns True if the value matches all operators, false otherwise
 *
 * @throws {MongoServerError} If an operator argument is invalid (e.g., $size with non-integer),
 *   the operator is unknown, or a logical operator ($and, $or, $nor) is used at this level
 *
 * @example
 * matchesOperators(25, { $gte: 18, $lt: 65 }) // true
 * matchesOperators(15, { $gte: 18 }) // false
 * matchesOperators([1, 2, 3], { $size: 3 }) // true
 * matchesOperators('hello', { $in: ['hello', 'world'] }) // true
 * matchesOperators(10, { $not: { $lt: 5 } }) // true
 */
export function matchesOperators(
  docValue: unknown,
  operators: QueryOperators,
  path = '',
  asElement = false
): boolean {
  for (const [rawOp, opValue] of Object.entries(operators)) {
    // $within is the deprecated spelling of $geoWithin
    const op = rawOp === '$within' ? '$geoWithin' : rawOp;
    switch (op) {
      case '$eq':
        if (!matchesSingleValue(docValue, opValue, true, asElement)) return false;
        break;

      case '$ne':
        checkNeArgument(opValue);
        if (matchesSingleValue(docValue, opValue, false, asElement)) return false;
        break;

      case '$gt': {
        checkRangeArgument(opValue, path);
        if (!matchesRange(docValue, opValue, (cmp) => cmp > 0, asElement)) return false;
        break;
      }

      case '$gte': {
        checkRangeArgument(opValue, path);
        if (!matchesRange(docValue, opValue, (cmp) => cmp >= 0, asElement)) return false;
        break;
      }

      case '$lt': {
        checkRangeArgument(opValue, path);
        if (!matchesRange(docValue, opValue, (cmp) => cmp < 0, asElement)) return false;
        break;
      }

      case '$lte': {
        checkRangeArgument(opValue, path);
        if (!matchesRange(docValue, opValue, (cmp) => cmp <= 0, asElement)) return false;
        break;
      }

      case '$in': {
        checkInArgument('$in', opValue);
        if (!matchesIn(docValue, opValue, asElement)) return false;
        break;
      }

      case '$nin': {
        checkInArgument('$nin', opValue);
        if (matchesIn(docValue, opValue, asElement)) return false;
        break;
      }

      case '$exists': {
        const shouldExist = opValue as boolean;
        const exists = docValue !== undefined;
        if (shouldExist !== exists) return false;
        break;
      }

      case '$not': {
        const notArgument = parseNotArgument(opValue);
        // Handle RegExp directly in $not
        if (isRegexOperand(notArgument)) {
          if (docValue === undefined) break;
          const notRegex = toRegExp(notArgument);
          if (typeof docValue === 'string' && notRegex.test(docValue)) {
            return false;
          }
          // For arrays, check if any string element matches
          if (Array.isArray(docValue)) {
            const anyMatch = docValue.some(
              (elem) => typeof elem === 'string' && notRegex.test(elem)
            );
            if (anyMatch) return false;
          }
          break;
        }

        // No shortcut for a missing field: `{$gte: null}` matches it, so its `$not` does not
        if (matchesOperators(docValue, notArgument, path, asElement)) {
          return false;
        }
        break;
      }

      case '$size': {
        const size = parseSizeArgument(opValue);
        if (!Array.isArray(docValue)) return false;
        if (docValue.length !== size) return false;
        break;
      }

      case '$all': {
        const allValues = checkAllArgument(opValue);
        // Empty $all matches nothing (MongoDB behavior)
        if (allValues.length === 0) return false;
        const valueArray = Array.isArray(docValue) ? docValue : [docValue];
        for (const val of allValues) {
          if (isElemMatchEntry(val)) {
            const elemMatchCond = val.$elemMatch as Record<string, unknown>;
            const hasMatch = valueArray.some((elem) =>
              matchesElemMatchCondition(elem, elemMatchCond)
            );
            if (!hasMatch) return false;
          } else {
            const found = valueArray.some((elem) => valuesEqual(elem, val));
            if (!found) return false;
          }
        }
        break;
      }

      case '$elemMatch': {
        checkElemMatchArgument(opValue);
        if (!Array.isArray(docValue)) return false;
        if (docValue.length === 0) return false;
        const elemMatchCond = opValue as Record<string, unknown>;
        if (Object.keys(elemMatchCond).length === 0) return false;
        const hasMatchingElement = docValue.some((elem) =>
          matchesElemMatchCondition(elem, elemMatchCond)
        );
        if (!hasMatchingElement) return false;
        break;
      }

      case '$regex': {
        const regex = parseRegexOperand(opValue, (operators as QueryOperators).$options);

        // For string values
        if (typeof docValue === 'string') {
          if (!regex.test(docValue)) return false;
        } else if (Array.isArray(docValue)) {
          // For arrays, match if any string element matches
          const anyMatch = docValue.some((elem) => typeof elem === 'string' && regex.test(elem));
          if (!anyMatch) return false;
        } else {
          // Non-string, non-array values don't match
          return false;
        }
        break;
      }

      case '$options': {
        // $options is handled in $regex case
        // If we get here without $regex, it's an error
        checkOptionsOperator(operators);
        // Otherwise, it was already handled in $regex case
        break;
      }

      case '$type': {
        const typeSpec = opValue as string | number | (string | number)[];
        checkTypeArgument(typeSpec, path);

        // Missing fields (undefined) don't match any type
        if (docValue === undefined) return false;

        // Helper to check if a single type spec matches
        const matchesType = (val: unknown, spec: string | number): boolean => {
          // For array fields: check if any element matches the type
          // Exception: $type: "array" (4) checks if the field itself is an array
          if (Array.isArray(val)) {
            const isArrayTypeCheck = spec === 'array' || spec === 4;
            if (isArrayTypeCheck) {
              return true; // The field IS an array
            }
            // Check if any array element matches the type
            return val.some((elem) => matchesBSONType(elem, spec));
          }
          return matchesBSONType(val, spec);
        };

        // Handle array of type specs (match if any type matches)
        if (Array.isArray(typeSpec)) {
          const matches = typeSpec.some((t) => matchesType(docValue, t));
          if (!matches) return false;
        } else {
          if (!matchesType(docValue, typeSpec)) return false;
        }
        break;
      }

      case '$mod': {
        const [divisor, remainder] = parseModArgument(opValue);

        // Non-numeric document values don't match
        if (typeof docValue !== 'number' || !Number.isFinite(docValue)) {
          return false;
        }

        // Perform modulo with truncation toward zero
        const truncDivisor = Math.trunc(divisor);
        const truncRemainder = Math.trunc(remainder);
        const truncDocValue = Math.trunc(docValue);

        if (truncDocValue % truncDivisor !== truncRemainder) {
          return false;
        }
        break;
      }

      case '$bitsAllSet':
        if (!evaluateBitwiseOperator(docValue, opValue, '$bitsAllSet', 'allSet', path))
          return false;
        break;

      case '$bitsAllClear':
        if (!evaluateBitwiseOperator(docValue, opValue, '$bitsAllClear', 'allClear', path))
          return false;
        break;

      case '$bitsAnySet':
        if (!evaluateBitwiseOperator(docValue, opValue, '$bitsAnySet', 'anySet', path))
          return false;
        break;

      case '$bitsAnyClear':
        if (!evaluateBitwiseOperator(docValue, opValue, '$bitsAnyClear', 'anyClear', path))
          return false;
        break;

      case '$and':
      case '$or':
      case '$nor':
        throw operatorError(op);

      case '$geoWithin': {
        // Note: Index validation happens at collection level, not here
        // This just evaluates whether the document matches
        if (!evaluateGeoWithin(docValue, opValue)) return false;
        break;
      }

      case '$geoIntersects': {
        // Note: Index validation happens at collection level, not here
        if (!evaluateGeoIntersects(docValue, opValue)) return false;
        break;
      }

      case '$near':
      case '$nearSphere':
        // $near and $nearSphere are handled at collection level because they
        // require sorting by distance; anywhere else they aren't allowed.
        throw operatorError(op);

      case '$where':
        throw operatorError(op);

      default:
        throw operatorError(op);
    }
  }
  return true;
}

/**
 * Check if ANY of the values matches a filter condition.
 * Special case: $exists: false requires ALL values to be undefined.
 */
function anyValueMatches(
  values: unknown[],
  filterValue: unknown,
  isOperator: boolean,
  path: string
): boolean {
  if (isOperator) {
    const ops = filterValue as QueryOperators;

    if (ops.$exists === false && Object.keys(ops).length === 1) {
      return values.every((v) => v === undefined);
    }

    return values.some((v) => matchesOperators(v, filterValue as QueryOperators, path));
  } else {
    return values.some((v) => matchesSingleValue(v, filterValue));
  }
}

/**
 * Top-level operators the server accepts that the matcher doesn't evaluate
 * itself ($text is handled by the collection; the rest are not implemented).
 */
const TOP_LEVEL_PASSTHROUGH = new Set([
  '$text',
  '$where',
  '$sampleRate',
  '$alwaysTrue',
  '$alwaysFalse',
]);

/**
 * Validate the argument of a logical operator ($and, $or, $nor).
 */
function checkLogicalArgument(
  operator: string,
  conditions: unknown
): asserts conditions is unknown[] {
  if (!Array.isArray(conditions)) {
    throw new MongoServerError(`${operator} argument must be an array`, 2);
  }
  if (conditions.length === 0) {
    throw new MongoServerError(`${operator} argument must be a non-empty array`, 2);
  }
  for (const condition of conditions) {
    if (condition === null || typeof condition !== 'object' || Array.isArray(condition)) {
      throw new MongoServerError(`${operator} argument's entries must be objects`, 2);
    }
  }
}

/**
 * Validate a $mod divisor or remainder that is a number.
 */
function checkModArgument(name: 'divisor' | 'remainder', n: number): void {
  let cause: string | null = null;
  if (!Number.isFinite(n)) {
    cause = 'Unable to coerce NaN/Inf to integral type';
  } else if (n >= TWO_POW_63 || n < -TWO_POW_63) {
    cause = 'Out of bounds coercing to integral value';
  }
  if (cause) {
    throw new MongoServerError(
      `malformed mod, ${name} value is invalid :: caused by :: ${cause}`,
      2
    );
  }
}

/** Regex options the server accepts. */
const VALID_REGEX_OPTIONS = new Set(['i', 'm', 's', 'x', 'u']);

/**
 * Reject regex options the server doesn't accept.
 */
function validateRegexOptions(options: string): void {
  for (const char of options) {
    if (!VALID_REGEX_OPTIONS.has(char)) {
      throw new MongoServerError(` invalid flag in regex options: ${char}`, 51108);
    }
  }
}

/**
 * PCRE wording (used by the server) for the JavaScript regex syntax errors.
 */
const REGEX_ERROR_TEXT: [RegExp, string][] = [
  [/Unterminated group/, 'missing closing parenthesis'],
  [/Unmatched '\)'/, 'unmatched closing parenthesis'],
  [/Unterminated character class/, 'missing terminating ] for character class'],
  [/Nothing to repeat/, 'quantifier does not follow a repeatable item'],
  [/\\ at end of pattern/, '\\ at end of pattern'],
  [/Range out of order in character class/, 'range out of order in character class'],
  [/numbers out of order in \{\} quantifier/, 'numbers out of order in {} quantifier'],
];

/**
 * Remove whitespace and `#` comments outside character classes (PCRE's
 * extended mode, the `x` option), which JavaScript regexes don't support.
 */
function stripExtendedPattern(pattern: string): string {
  let out = '';
  let inClass = false;
  for (let i = 0; i < pattern.length; i++) {
    const ch = pattern[i];
    if (ch === '\\') {
      out += ch + (pattern[i + 1] ?? '');
      i++;
    } else if (inClass) {
      if (ch === ']') inClass = false;
      out += ch;
    } else if (ch === '[') {
      inClass = true;
      out += ch;
    } else if (ch === '#') {
      while (i < pattern.length && pattern[i] !== '\n') i++;
    } else if (!/\s/.test(ch)) {
      out += ch;
    }
  }
  return out;
}

/**
 * Compile a $regex pattern with server options into a JavaScript RegExp. A pattern with a
 * nested unbounded quantifier is refused first (UnsafeRegexError, see src/regex-guard.ts).
 */
function compileRegex(pattern: string, options: string): RegExp {
  const source = options.includes('x') ? stripExtendedPattern(pattern) : pattern;
  const flags = options.replace(/[xu]/g, '');
  assertSafeRegex(source, 51091);
  try {
    return new RegExp(source, flags);
  } catch (e) {
    const jsMessage = (e as Error).message;
    const reason =
      REGEX_ERROR_TEXT.find(([re]) => re.test(jsMessage))?.[1] ??
      jsMessage.replace(/^Invalid regular expression: \/.*\/[a-z]*: /, '');
    throw new MongoServerError(`Regular expression is invalid: ${reason}`, 51091);
  }
}

// ---- Argument checks: one definition of each rule -------------------------------------------
//
// The server rejects an operator's argument when it parses the command, with or without a
// document to test. MangoDB's evaluator and `prepareFilter` (below) call the same small
// functions for the same rules, so a rule has one text and one place. The evaluator still
// calls them per document, which keeps `matchesFilter` raising what it always did where no
// command prepared the filter (an aggregation `$match`, an index's partial filter).

/** The error for an operator the filter position does not allow (or does not know). */
function operatorError(op: string): MongoServerError {
  switch (op) {
    case '$and':
    case '$or':
    case '$nor':
    default:
      return new MongoServerError(`unknown operator: ${op}`, 2);
    case '$near':
    case '$nearSphere':
      return new MongoServerError('geo $near must be top-level expr', 2);
    case '$where':
      return new MongoServerError('$where cannot be applied to a field', 2);
  }
}

/** Keys that only make sense at the top of a query, and say so inside `$elemMatch`. */
function checkElemMatchKey(key: string): void {
  if (key === '$text' || key === '$where' || key === '$expr') {
    throw new MongoServerError(`${key} can only be applied to the top-level document`, 2);
  }
}

/** `$ne` takes any value but a regex. */
function checkNeArgument(value: unknown): void {
  if (isRegexOperand(value)) throw new MongoServerError("Can't have regex as arg to $ne.", 2);
}

/** `$gt`, `$gte`, `$lt`, `$lte` order values: a regex has no place in that order. */
function checkRangeArgument(value: unknown, path: string): void {
  if (isRegexOperand(value)) {
    throw new MongoServerError(
      `Can't have RegEx as arg to non-equality predicate over field '${path || '(None)'}'.`,
      2
    );
  }
}

/** `$in` / `$nin`: an array with no operator document in it, and every regex in it valid. */
function checkInArgument(op: '$in' | '$nin', value: unknown): asserts value is unknown[] {
  if (!Array.isArray(value)) {
    throw new MongoServerError(`${op} needs an array`, 2);
  }
  for (const entry of value) {
    if (isRegexOperand(entry)) {
      toRegExp(entry);
    } else if (entry !== null && typeof entry === 'object' && !Array.isArray(entry)) {
      if (Object.keys(entry)[0]?.startsWith('$')) {
        throw new MongoServerError('cannot nest $ under $in', 2);
      }
    }
  }
}

/** `$not` takes a regex or a non-empty object of operators; returns it. */
function parseNotArgument(value: unknown): RegExp | BSONRegExp | QueryOperators {
  if (isRegexOperand(value)) return value;
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new MongoServerError('$not argument must be a regex or an object', 2);
  }
  const keys = Object.keys(value);
  if (keys.length === 0) {
    throw new MongoServerError('$not argument must be a non-empty object', 2);
  }
  const notField = keys.find((k) => !k.startsWith('$'));
  if (notField !== undefined) {
    throw new MongoServerError(`unknown operator: ${notField}`, 2);
  }
  return value as QueryOperators;
}

/** `$size` takes a non-negative integer that fits an int; returns it. */
function parseSizeArgument(value: unknown): number {
  const element = formatServerElement('$size', value);
  if (typeof value !== 'number') {
    throw new MongoServerError(`Failed to parse $size. Expected a number in: ${element}`, 2);
  }
  const error = nonNegativeIntegerError(value, element, true);
  if (error) {
    throw new MongoServerError(`Failed to parse $size. ${error}`, 2);
  }
  return value;
}

/** An `$all` entry of the `{$elemMatch: ...}` form. */
function isElemMatchEntry(entry: unknown): entry is { $elemMatch: unknown } {
  return (
    entry !== null && typeof entry === 'object' && !Array.isArray(entry) && '$elemMatch' in entry
  );
}

/**
 * `$all` takes an array that is all `$elemMatch` documents or none, and no operator
 * document otherwise; the `$elemMatch` bodies are `prepareFilter`'s to descend into.
 */
function checkAllArgument(value: unknown): unknown[] {
  if (!Array.isArray(value)) {
    throw new MongoServerError('$all needs an array', 2);
  }
  let elemMatches = 0;
  for (const entry of value) {
    if (isElemMatchEntry(entry)) {
      checkElemMatchArgument(entry.$elemMatch);
      elemMatches++;
    } else if (entry !== null && typeof entry === 'object' && !Array.isArray(entry)) {
      if (Object.keys(entry)[0]?.startsWith('$')) {
        throw new MongoServerError('no $ expressions in $all', 2);
      }
    }
  }
  if (elemMatches > 0 && elemMatches < value.length) {
    throw new MongoServerError('$all/$elemMatch has to be consistent', 2);
  }
  return value;
}

/** `$elemMatch` takes an object (its body is `prepareFilter`'s to descend into). */
function checkElemMatchArgument(value: unknown): void {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new MongoServerError('$elemMatch needs an Object', 2);
  }
}

/**
 * `$regex` takes a string or a regex, and `$options` (a string of valid flags, not set on
 * both); returns the RegExp to test with.
 */
function parseRegexOperand(opValue: unknown, options: unknown): RegExp {
  const pattern = isBSONRegExpLike(opValue) ? toRegExp(opValue) : opValue;

  if (!(pattern instanceof RegExp) && typeof pattern !== 'string') {
    throw new MongoServerError('$regex has to be a string', 2);
  }
  if (options !== undefined) {
    if (typeof options !== 'string') {
      throw new MongoServerError('$options has to be a string', 2);
    }
    validateRegexOptions(options);
    if (pattern instanceof RegExp && pattern.flags !== '') {
      throw new MongoServerError('options set in both $regex and $options', 51075);
    }
  }

  return pattern instanceof RegExp && options === undefined
    ? pattern
    : compileRegex(pattern instanceof RegExp ? pattern.source : pattern, String(options ?? ''));
}

/** `$options` only means something beside a `$regex`. */
function checkOptionsOperator(operators: object): void {
  if (!('$regex' in operators)) {
    throw new MongoServerError('$options needs a $regex', 2);
  }
}

/** `$type` takes a type alias or code, or a non-empty array of them. */
function checkTypeArgument(typeSpec: unknown, path: string): void {
  if (Array.isArray(typeSpec)) {
    if (typeSpec.length === 0) {
      throw new MongoServerError(`${path || '(None)'} must match at least one type`, 9);
    }
    typeSpec.forEach(parseTypeSpec);
  } else {
    parseTypeSpec(typeSpec);
  }
}

/** `$mod` takes `[divisor, remainder]`, numbers the server can truncate; returns them. */
function parseModArgument(opValue: unknown): [number, number] {
  if (!Array.isArray(opValue)) {
    throw new MongoServerError('malformed mod, needs to be an array', 2);
  }
  if (opValue.length < 2) {
    throw new MongoServerError('malformed mod, not enough elements', 2);
  }
  if (opValue.length > 2) {
    throw new MongoServerError('malformed mod, too many elements', 2);
  }

  const [divisor, remainder] = opValue as [unknown, unknown];

  if (typeof divisor !== 'number') {
    throw new MongoServerError('malformed mod, divisor not a number', 2);
  }
  checkModArgument('divisor', divisor);
  if (Math.trunc(divisor) === 0) {
    throw new MongoServerError('divisor cannot be 0', 2);
  }

  if (typeof remainder !== 'number') {
    throw new MongoServerError('malformed mod, remainder not a number', 2);
  }
  checkModArgument('remainder', remainder);
  return [divisor, remainder];
}

/** The number a BSON numeric value holds, or undefined for anything else. */
function numberOf(value: unknown): number | undefined {
  if (typeof value === 'number') return value;
  if (isInt32Like(value) || isDoubleLike(value)) return Number(value.valueOf());
  if (isLongLike(value)) return value.toNumber();
  return undefined;
}

/** `$alwaysTrue` / `$alwaysFalse` take the integer 1. */
function checkAlwaysArgument(op: string, value: unknown): void {
  const n = numberOf(value);
  if (n === undefined) {
    throw new MongoServerError(`Expected a number in: ${formatServerElement(op, value)}`, 9);
  }
  if (n !== 1) {
    throw new MongoServerError(`${op} must be an integer value of 1`, 9);
  }
}

/** `$sampleRate` takes a number in [0, 1]. */
function checkSampleRateArgument(value: unknown): void {
  const n = numberOf(value);
  if (n === undefined) {
    throw new MongoServerError('argument to $sampleRate must be a numeric type', 2);
  }
  if (!(n >= 0 && n <= 1)) {
    throw new MongoServerError('numeric argument to $sampleRate must be in [0, 1]', 2);
  }
}

/**
 * Where a filter is parsed: `listCollections` refuses the operators that need a collection
 * scan (`$where`, `$text`, `$near`). `$graphLookup.restrictSearchWithMatch` is parsed in the same
 * context, since the server refuses the same operators there (MAN-95).
 */
export type FilterContext = 'query' | 'listCollections';

/** `$where` takes JavaScript: a string or code (it is not run here: see COMPATIBILITY). */
function checkWhereArgument(value: unknown, context: FilterContext): void {
  if (context === 'listCollections') {
    throw new MongoServerError('$where is not allowed in this context', 2);
  }
  if (typeof value !== 'string' && typeof value !== 'function' && !isCodeLike(value)) {
    throw new MongoServerError('$where got bad type', 2);
  }
}

/** The field types `$text` takes. */
const TEXT_FIELDS: [string, string][] = [
  ['$search', 'string'],
  ['$language', 'string'],
  ['$caseSensitive', 'bool'],
  ['$diacriticSensitive', 'bool'],
];

/** `$text` takes `{$search: <string>, $language?, $caseSensitive?, $diacriticSensitive?}`. */
function checkTextArgument(value: unknown, context: FilterContext): void {
  if (context === 'listCollections') {
    throw new MongoServerError('$text is not allowed in this context', 2);
  }
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new MongoServerError('$text expects an object', 2);
  }
  const text = value as Record<string, unknown>;
  for (const [name, expected] of TEXT_FIELDS) {
    if (text[name] === undefined) continue;
    const found = serverTypeName(text[name]);
    if (found !== expected) {
      throw new MongoServerError(
        `"${name}" had the wrong type. Expected ${expected}, found ${found}`,
        14
      );
    }
  }
  if (text.$search === undefined) {
    throw new MongoServerError('Missing expected field "$search"', 4);
  }
  if (Object.keys(text).some((key) => !TEXT_FIELDS.some(([name]) => name === key))) {
    throw new MongoServerError('extra fields in $text', 2);
  }
}

/** The error for a top-level `$` key that is no operator. */
function unknownTopLevelOperator(key: string): MongoServerError {
  return new MongoServerError(
    `unknown top level operator: ${key}. If you have a field name that starts with a '$' symbol, consider using $getField or $setField.`,
    2
  );
}

// ---- Filter preparation ---------------------------------------------------------------------

/** How many times `prepareFilter` has walked a filter (the walk-once test reads it). */
let filterWalks = 0;

/** @internal The number of filter walks so far, for the test that a command walks once. */
export function filterWalkCount(): number {
  return filterWalks;
}

/**
 * Parse a filter the way the server does when it receives the command: descend into every
 * operator, every branch of `$and`/`$or`/`$nor` and every `$elemMatch` body, and raise the
 * first malformed argument, whether or not any document would reach it. Valid filters pass
 * untouched; nothing is evaluated.
 *
 * Every non-aggregate entry point calls this once, at the command, before it plans, streams
 * or reads an index (see `MangoCollection`); an aggregation prepares each `$match` once, with
 * the pipeline (`prepareStages` in `aggregation/cursor.ts`, MAN-95). The checks are the
 * evaluator's own (above): this adds only the descent.
 *
 * `scope` is the variables a `$expr` in the filter may read: the system variables, plus the
 * names a `$lookup` `let` bound around a `$match` in its pipeline.
 */
export function prepareFilter(
  filter: unknown,
  context: FilterContext = 'query',
  scope: Scope = EXPRESSION_SCOPE
): void {
  filterWalks++;
  const outer = exprScope;
  exprScope = scope;
  try {
    walkFilter(filter, context, true);
  } finally {
    exprScope = outer;
  }
}

/** The scope `walkFilter` hands a `$expr`; set by `prepareFilter` for the length of one walk. */
let exprScope: Scope = EXPRESSION_SCOPE;

/**
 * Prepare the body of an `$elemMatch` (the `$elemMatch` projection and `$pull` conditions
 * are parsed like it): fields, logical operators and bare operators.
 */
export function prepareElemMatchBody(body: unknown): void {
  checkElemMatchArgument(body);
  walkElemMatchBody(body as Record<string, unknown>, 'query');
}

/**
 * How a `$pull` condition is read: the one rule `applyUpdateOperators` (per element) and
 * `preparePullCondition` (at the command) both follow.
 *  - `logical`: operators with a top-level `$and`/`$or`/`$nor` among them, a whole filter;
 *  - `operators`: operators on the element itself;
 *  - `document`: any other object, an `$elemMatch` body;
 *  - `value`: anything else, compared for equality.
 */
export function pullConditionKind(
  condition: unknown
): 'logical' | 'operators' | 'document' | 'value' {
  if (isOperatorObject(condition)) {
    return '$and' in condition || '$or' in condition || '$nor' in condition
      ? 'logical'
      : 'operators';
  }
  if (condition !== null && typeof condition === 'object' && !Array.isArray(condition)) {
    return 'document';
  }
  return 'value';
}

/** Prepare a `$pull` condition (see `pullConditionKind`). */
export function preparePullCondition(condition: unknown): void {
  switch (pullConditionKind(condition)) {
    case 'logical':
      walkFilter(condition, 'query', false);
      break;
    case 'operators':
      walkOperators(condition as QueryOperators, '', 'query', false);
      break;
    case 'document':
      walkElemMatchBody(condition as Record<string, unknown>, 'query');
      break;
    case 'value':
      if (isRegexOperand(condition)) toRegExp(condition);
  }
}

/** Parse the keys of a filter document: `topLevel` is the command's own filter. */
function walkFilter(filter: unknown, context: FilterContext, topLevel: boolean): void {
  if (filter === null || typeof filter !== 'object' || Array.isArray(filter)) return;
  markPrepared(filter);
  for (const [key, value] of Object.entries(filter)) {
    switch (key) {
      case '$and':
      case '$or':
      case '$nor':
        checkLogicalArgument(key, value);
        for (const branch of value) walkFilter(branch, context, false);
        break;
      case '$expr':
        prepareExpression(value, exprScope);
        break;
      case '$comment':
        break;
      case '$jsonSchema':
        checkJsonSchema(value);
        break;
      case '$text':
        checkTextArgument(value, context);
        break;
      case '$where':
        checkWhereArgument(value, context);
        break;
      case '$alwaysTrue':
      case '$alwaysFalse':
        checkAlwaysArgument(key, value);
        break;
      case '$sampleRate':
        checkSampleRateArgument(value);
        break;
      default:
        if (key.startsWith('$')) throw unknownTopLevelOperator(key);
        walkField(key, value, context, topLevel);
    }
  }
}

/** Parse the condition on one field: an operator document, or a value to compare. */
function walkField(path: string, value: unknown, context: FilterContext, topLevel: boolean): void {
  if (isRegexOperand(value)) {
    toRegExp(value);
  } else if (isOperatorObject(value)) {
    walkOperators(value, path, context, topLevel);
  }
}

/**
 * Parse an operator document. `topLevelField` is a field of the command's own filter: only
 * there are `$near` / `$nearSphere` read (the collection takes them out and sorts by
 * distance, as `extractNearQuery` does); elsewhere the evaluator refuses them.
 */
function walkOperators(
  operators: QueryOperators,
  path: string,
  context: FilterContext,
  topLevelField: boolean
): void {
  const near = topLevelField ? extractNearQuery({ [path]: operators }) : null;
  if (near) {
    // The collection's near query takes the whole field out of the filter: nothing else on
    // it is read.
    if (context === 'listCollections') throw nearNotAllowedError();
    const op = near.spherical ? '$nearSphere' : '$near';
    const argument = (operators as Record<string, unknown>)[op];
    if (argument === null || typeof argument !== 'object') {
      throw new MongoServerError(
        `near must be first in: ${formatBsonDocument({ [op]: argument })}`,
        2
      );
    }
    parseNearSpec(near.nearSpec);
    return;
  }
  for (const [rawOp, value] of Object.entries(operators)) {
    walkOperator(rawOp, value, operators, path, context);
  }
}

/** The error for `$near` in a context that cannot sort (`listCollections`). */
function nearNotAllowedError(): MongoServerError {
  return new MongoServerError(
    '$geoNear, $near, and $nearSphere are not allowed in this context, as these operators require sorting geospatial data. If you do not need sort, consider using $geoWithin instead. Check out https://dochub.mongodb.org/core/near-sort-operation and https://dochub.mongodb.org/core/nearSphere-sort-operationfor more details.',
    5626500
  );
}

/** Parse one operator of an operator document (`siblings` is the whole document). */
function walkOperator(
  rawOp: string,
  value: unknown,
  siblings: QueryOperators,
  path: string,
  context: FilterContext
): void {
  // $within is the deprecated spelling of $geoWithin
  const op = rawOp === '$within' ? '$geoWithin' : rawOp;
  switch (op) {
    case '$eq':
    case '$exists':
      break;
    case '$ne':
      checkNeArgument(value);
      break;
    case '$gt':
    case '$gte':
    case '$lt':
    case '$lte':
      checkRangeArgument(value, path);
      break;
    case '$in':
    case '$nin':
      checkInArgument(op, value);
      break;
    case '$not': {
      const argument = parseNotArgument(value);
      if (isRegexOperand(argument)) toRegExp(argument);
      else walkOperators(argument, path, context, false);
      break;
    }
    case '$size':
      parseSizeArgument(value);
      break;
    case '$all':
      for (const entry of checkAllArgument(value)) {
        if (isElemMatchEntry(entry)) {
          walkElemMatchBody(entry.$elemMatch as Record<string, unknown>, context);
        }
      }
      break;
    case '$elemMatch':
      checkElemMatchArgument(value);
      walkElemMatchBody(value as Record<string, unknown>, context);
      break;
    case '$regex':
      parseRegexOperand(value, siblings.$options);
      break;
    case '$options':
      checkOptionsOperator(siblings);
      break;
    case '$type':
      checkTypeArgument(value, path);
      break;
    case '$mod':
      parseModArgument(value);
      break;
    case '$bitsAllSet':
    case '$bitsAllClear':
    case '$bitsAnySet':
    case '$bitsAnyClear':
      parseBitOperatorArgument(value, op, path);
      break;
    case '$geoWithin':
      validateGeoWithinShape(value);
      break;
    case '$geoIntersects':
      validateGeoIntersectsShape(value);
      break;
    default:
      throw operatorError(op);
  }
}

/** Parse the body of an `$elemMatch`, which `matchesElemMatchCondition` evaluates. */
function walkElemMatchBody(body: Record<string, unknown>, context: FilterContext): void {
  markPrepared(body);
  for (const [key, value] of Object.entries(body)) {
    if (key === '$and' || key === '$or' || key === '$nor') {
      checkLogicalArgument(key, value);
      for (const branch of value) {
        if (branch !== null && typeof branch === 'object') {
          walkElemMatchBody(branch as Record<string, unknown>, context);
        }
      }
    } else if (key.startsWith('$')) {
      checkElemMatchKey(key);
      walkOperator(key, value, body as QueryOperators, '', context);
    } else {
      walkField(key, value, context, false);
    }
  }
}

/**
 * Evaluate a logical operator ($and, $or, $nor) against a document.
 */
function evaluateLogicalOperator<T extends Document>(
  doc: T,
  operator: string,
  conditions: unknown
): boolean {
  checkLogicalArgument(operator, conditions);
  const filters = conditions as Filter<T>[];

  switch (operator) {
    case '$and':
      return filters.every((cond) => matchesFilter(doc, cond));
    case '$or':
      return filters.some((cond) => matchesFilter(doc, cond));
    case '$nor':
      return !filters.some((cond) => matchesFilter(doc, cond));
    default:
      return true;
  }
}

/**
 * Check if a document matches a MongoDB-style filter.
 *
 * @description The main query matching function that evaluates whether a document satisfies
 * a MongoDB-style filter. This is the primary entry point for document matching and supports
 * all standard MongoDB query features including equality, operators, logical operators, and
 * dot notation for nested field access.
 *
 * Supports:
 * - Empty filter (matches all documents)
 * - Simple equality ({ field: value })
 * - Dot notation for nested fields ({ "address.city": "NYC" })
 * - Array element traversal ({ "items.0.name": "apple" })
 * - Query operators ($eq, $ne, $gt, $gte, $lt, $lte, $in, $nin, $exists, $not, $size, $all, $elemMatch)
 * - Logical operators ($and, $or, $nor)
 * - Array field matching (any element match)
 *
 * @param doc - The document to test against the filter
 * @param filter - MongoDB-style filter object with field conditions and/or logical operators
 * @returns True if the document matches the filter, false otherwise
 *
 * @example
 * // Simple equality
 * matchesFilter({ age: 25 }, { age: 25 }) // true
 *
 * @example
 * // Query operators
 * matchesFilter({ age: 25 }, { age: { $gte: 18, $lt: 65 } }) // true
 *
 * @example
 * // Dot notation
 * matchesFilter({ user: { name: 'John' } }, { 'user.name': 'John' }) // true
 *
 * @example
 * // Logical operators
 * matchesFilter(
 *   { age: 25, status: 'active' },
 *   { $and: [{ age: { $gte: 18 } }, { status: 'active' }] }
 * ) // true
 *
 * @example
 * // Array matching
 * matchesFilter({ tags: ['js', 'ts'] }, { tags: 'js' }) // true
 * matchesFilter({ scores: [85, 90, 95] }, { scores: { $gt: 80 } }) // true
 */
export function matchesFilter<T extends Document>(doc: T, filter: Filter<T>): boolean {
  assertPrepared('filter', filter);
  for (const [key, filterValue] of Object.entries(filter)) {
    if (key === '$and' || key === '$or' || key === '$nor') {
      if (!evaluateLogicalOperator(doc, key, filterValue)) {
        return false;
      }
      continue;
    }

    // Handle $expr - evaluates aggregation expression against the document
    if (key === '$expr') {
      const result = evaluateExpression(filterValue, doc);
      // Truthy result means match, falsy means no match
      if (!result) {
        return false;
      }
      continue;
    }

    // Handle $comment - purely for logging/profiling, does not affect query results
    if (key === '$comment') {
      // No-op: comments are ignored in query matching
      continue;
    }

    // Handle $jsonSchema - validate document against JSON Schema
    if (key === '$jsonSchema') {
      if (!validateDocument(doc, filterValue as MongoJSONSchema)) {
        return false;
      }
      continue;
    }

    if (key.startsWith('$') && !TOP_LEVEL_PASSTHROUGH.has(key)) {
      throw unknownTopLevelOperator(key);
    }

    const docValues = getValuesByPath(doc, key);
    const isOperator = isOperatorObject(filterValue);

    if (!anyValueMatches(docValues, filterValue, isOperator, key)) {
      return false;
    }
  }
  return true;
}

/**
 * Match order of the server's expression types. The server records the matched element of
 * the last condition (in this order, then by path) that matched through an array element, so
 * `{arr: {$gt: 3, $lt: 5}}` positions at the first element above 3, not at one that is both.
 */
const POSITIONAL_RANK: Record<string, number> = {
  $elemMatch: 1,
  $eq: 3,
  $lte: 4,
  $lt: 5,
  $gt: 6,
  $gte: 7,
  $regex: 8,
  $mod: 9,
  $exists: 10,
  $in: 11,
  $bitsAllSet: 12,
  $bitsAllClear: 12,
  $bitsAnySet: 12,
  $bitsAnyClear: 12,
  $type: 13,
};
const POSITIONAL_RANK_OTHER = 14;
/** Conditions that hold of the array as a whole, so the server records no element for them. */
const POSITIONAL_NO_ELEMENT = new Set(['$ne', '$nin', '$not', '$size', '$options']);

/** One condition on one path: `value` is a single-operator object, or an equality operand. */
interface PositionalAtom {
  path: string;
  rank: number;
  value: unknown;
}

/**
 * An `$or` whose branches are all equalities (or `$eq`) on one path is one `$in` to the server's
 * optimizer, so it records an element; any other `$or` records none.
 */
function orOfEqualities(branches: unknown[]): PositionalAtom | undefined {
  let path: string | undefined;
  const operands: unknown[] = [];
  for (const branch of branches) {
    const entries = branch !== null && typeof branch === 'object' ? Object.entries(branch) : [];
    if (entries.length !== 1 || entries[0][0].startsWith('$')) return undefined;
    const [key, value] = entries[0];
    if (path !== undefined && path !== key) return undefined;
    path = key;
    if (!isOperatorObject(value)) operands.push(value);
    else if (Object.keys(value).length === 1 && '$eq' in value) operands.push(value.$eq);
    else return undefined;
  }
  if (path === undefined) return undefined;
  const single = operands.length === 1 && !isRegexOperand(operands[0]);
  return {
    path,
    rank: single ? POSITIONAL_RANK.$eq : POSITIONAL_RANK.$in,
    value: { $in: operands },
  };
}

/** The single conditions a filter is the AND of: top-level fields and `$and` branches. */
function positionalAtoms(filter: Document, atoms: PositionalAtom[]): void {
  for (const [key, value] of Object.entries(filter)) {
    if (key === '$and') {
      if (Array.isArray(value))
        value.forEach((branch) => positionalAtoms(branch as Document, atoms));
      continue;
    }
    if (key === '$or' && Array.isArray(value)) {
      const equalities = orOfEqualities(value);
      if (equalities) atoms.push(equalities);
      continue;
    }
    // $nor, $expr, $text...: the server records no element for them.
    if (key.startsWith('$')) continue;
    if (!isOperatorObject(value)) {
      atoms.push({
        path: key,
        rank: POSITIONAL_RANK[isRegexOperand(value) ? '$regex' : '$eq'],
        value,
      });
      continue;
    }
    for (const [op, operand] of Object.entries(value)) {
      if (POSITIONAL_NO_ELEMENT.has(op) || (op === '$exists' && !operand)) continue;
      if (op === '$all' && Array.isArray(operand)) {
        // `$all` is the AND of its operands, each an equality or an `$elemMatch`.
        for (const each of operand) {
          const isElemMatch = isOperatorObject(each) && '$elemMatch' in each;
          const rank = POSITIONAL_RANK[isElemMatch ? '$elemMatch' : '$eq'];
          atoms.push({ path: key, rank, value: each });
        }
        continue;
      }
      // One `$in` operand is an equality to the server's optimizer.
      const single = op === '$in' && Array.isArray(operand) && operand.length === 1;
      const rank =
        single && !isRegexOperand(operand[0]) ? POSITIONAL_RANK.$eq : POSITIONAL_RANK[op];
      const group: Record<string, unknown> = { [op]: operand };
      if (op === '$regex' && '$options' in value) group.$options = value.$options;
      atoms.push({ path: key, rank: rank ?? POSITIONAL_RANK_OTHER, value: group });
    }
  }
}

/** The first array on `path` (reached through documents only) and the path below it. */
function firstArrayOnPath(
  doc: unknown,
  path: string
): { array: unknown[]; rest: string } | undefined {
  const segments = path.split('.');
  let current = doc;
  for (let i = 0; i < segments.length; i++) {
    if (Array.isArray(current)) {
      // A numeric segment names an index, not an element to search.
      if (/^\d+$/.test(segments[i])) return undefined;
      return { array: current, rest: segments.slice(i).join('.') };
    }
    if (current === null || typeof current !== 'object') return undefined;
    current = getOwn(current, segments[i]);
  }
  return Array.isArray(current) ? { array: current, rest: '' } : undefined;
}

/** Whether the array element satisfies the condition, decided by the matcher `find` uses. */
function elementMatchesAtom(element: unknown, rest: string, atom: PositionalAtom): boolean {
  const operators = isOperatorObject(atom.value) ? atom.value : undefined;
  if (rest === '') {
    if (!operators) return matchesSingleValue(element, atom.value, false, true);
    // `$elemMatch` tests an array: the element alone, as a one-element array.
    if ('$elemMatch' in operators) return matchesOperators([element], operators, atom.path);
    return matchesOperators(element, operators, atom.path, true);
  }
  // Below the array: the field of this element, as a field value of a document.
  if (element === null || typeof element !== 'object' || Array.isArray(element)) return false;
  return anyValueMatches(getValuesByPath(element, rest), atom.value, !!operators, atom.path);
}

/**
 * The index the positional `$` operator stands for: the array element through which the
 * filter matched, as the server reports it (its `elemMatchKey`), or undefined when no
 * condition matched through an element, which the update turns into the server's error.
 *
 * The document is known to match. Each condition is tested with the matcher `find` uses, on
 * one element at a time, and the server's rules apply on top: only the outermost array on a
 * path counts; the last condition to match wins, in the server's order (expression type,
 * then path); conditions on the array as a whole (`$ne`, `$nin`, `$not`, `$size`, an array
 * equal to the whole array) and `$or`/`$nor` record nothing, except that an `$or` of
 * equalities on one path is treated as the `$in` the server's optimizer makes of it, which
 * does record (`orOfEqualities`). The server's other optimizer rewrites are not replicated.
 */
export function matchedArrayIndex<T extends Document>(
  doc: T,
  filter: Filter<T>
): number | undefined {
  const atoms: PositionalAtom[] = [];
  positionalAtoms(filter, atoms);
  atoms.sort((a, b) => a.rank - b.rank || (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));

  let found: number | undefined;
  for (const atom of atoms) {
    const target = firstArrayOnPath(doc, atom.path);
    if (!target) continue;
    const index = target.array.findIndex((element) =>
      elementMatchesAtom(element, target.rest, atom)
    );
    if (index !== -1) found = index;
  }
  return found;
}

/**
 * Check if an array element matches a $pull object condition.
 *
 * @description Determines whether an array element satisfies a condition used in MongoDB's
 * $pull update operator. This is used to identify which array elements should be removed
 * during a pull operation. The condition can specify field-level queries for object elements
 * or direct operator queries for primitive elements.
 *
 * The logic is equivalent to $elemMatch - if an element matches the condition, it will be
 * pulled (removed) from the array.
 *
 * @param element - The array element to test (can be primitive or object)
 * @param condition - An object specifying the match condition with field names and/or operators
 * @returns True if the element matches the pull condition (should be removed), false otherwise
 *
 * @example
 * // Pull objects with score less than 10
 * matchesPullCondition({ score: 5, name: 'test' }, { score: { $lt: 10 } }) // true
 * matchesPullCondition({ score: 15, name: 'test' }, { score: { $lt: 10 } }) // false
 *
 * @example
 * // Pull objects with exact match
 * matchesPullCondition({ status: 'inactive' }, { status: 'inactive' }) // true
 *
 * @example
 * // Pull primitives with operators
 * matchesPullCondition(5, { $lt: 10 }) // true
 * matchesPullCondition(15, { $lt: 10 }) // false
 */
export function matchesPullCondition(
  element: unknown,
  condition: Record<string, unknown>
): boolean {
  return matchesElemMatchCondition(element, condition);
}
