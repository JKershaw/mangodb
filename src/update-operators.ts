/**
 * Update operators for MongoDB-compatible document modifications.
 */
import type { Document, UpdateOperators, Filter, QueryOperators, ArrayFilter } from './types.ts';
import {
  setOwn,
  setValueByPath,
  deleteValueByPath,
  getValueAtPath,
  cloneDocument,
  valuesEqual,
  compareValues,
} from './document-utils.ts';
import {
  isOperatorObject,
  matchesOperators,
  matchesPullCondition,
  matchesFilter,
  prepareFilter,
  preparePullCondition,
  pullConditionKind,
} from './query-matcher.ts';
import { compare, isBSONRegExpLike } from './bson-types.ts';
import { MongoServerError, MongoInvalidArgumentError } from './errors.ts';
import { bsonTypeName, formatBsonValue } from './bson-format.ts';
import { markPrepared } from './parse-tripwire.ts';

/**
 * Context for positional update operators.
 * Provides information about which array indices matched during query filtering.
 */
export interface PositionalContext {
  /**
   * The index the `$` operator stands for (the server's elemMatchKey: one per query, whatever
   * the path), asked for only when an update path has a `$`.
   */
  matchedArrayIndex?: () => number | undefined;
  /** Array filters for $[identifier] operators */
  arrayFilters?: ArrayFilter[];
}

/**
 * Check if a path contains positional operators ($, $[], $[identifier]).
 */
function hasPositionalOperator(path: string): boolean {
  return path.includes('.$') || path.includes('.$[');
}

/**
 * Parse a path segment to check for positional operators.
 * Returns { type: "index", value: number } for numeric indices
 * Returns { type: "$", value: null } for $ operator
 * Returns { type: "$[]", value: null } for $[] operator
 * Returns { type: "$[identifier]", value: string } for $[identifier] operator
 * Returns { type: "field", value: string } for regular fields
 */
function parsePathSegment(segment: string): { type: string; value: unknown } {
  if (/^\d+$/.test(segment)) {
    return { type: 'index', value: parseInt(segment, 10) };
  }
  if (segment === '$') {
    return { type: '$', value: null };
  }
  if (segment === '$[]') {
    return { type: '$[]', value: null };
  }
  const identifierMatch = segment.match(/^\$\[(\w+)\]$/);
  if (identifierMatch) {
    return { type: '$[identifier]', value: identifierMatch[1] };
  }
  return { type: 'field', value: segment };
}

/**
 * Find the array filter that matches a given identifier.
 */
function findArrayFilter(
  identifier: string,
  arrayFilters?: ArrayFilter[]
): ArrayFilter | undefined {
  if (!arrayFilters) return undefined;

  for (const filter of arrayFilters) {
    const keys = Object.keys(filter);
    // Array filter has keys like "elem.status" where "elem" is the identifier
    for (const key of keys) {
      if (key === identifier || key.startsWith(identifier + '.')) {
        return filter;
      }
    }
  }
  return undefined;
}

/** `{_elem: condition}`, the filter that tests one array element; its condition was prepared. */
function markedElemFilter(condition: unknown): Filter<Document> {
  const filter = { _elem: condition } as Filter<Document>;
  markPrepared(filter);
  return filter;
}

/**
 * Check if an array element matches an array filter.
 * The filter uses identifier prefix, which we need to strip.
 *
 * Examples:
 * - { elem: { $lt: 70 } } with element=60 → matches (60 < 70)
 * - { elem: "red" } with element="red" → matches
 * - { "elem.qty": { $gt: 5 } } with element={ qty: 10 } → matches
 */
function elementMatchesArrayFilter(
  element: unknown,
  identifier: string,
  filter: ArrayFilter
): boolean {
  // Translate the filter to remove identifier prefix. The `arrayFilters` entry was prepared at
  // the command; the filters built from its operands below (`{_elem: ...}`, `translatedFilter`)
  // hold the same operators, so each is marked prepared (MAN-97 tripwire).
  const translatedFilter: Record<string, unknown> = {};
  markPrepared(translatedFilter);

  for (const [key, value] of Object.entries(filter)) {
    if (key === identifier) {
      // Direct match on element itself - { elem: value }
      // Check if value is an operator object like { $lt: 70 }
      if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
        const valueObj = value as Record<string, unknown>;
        const hasOperators = Object.keys(valueObj).some((k) => k.startsWith('$'));
        if (hasOperators) {
          // Value is operator object - apply directly to element
          return matchesFilter({ _elem: element }, markedElemFilter(valueObj));
        }
      }
      // Direct equality check
      return matchesFilter({ _elem: element }, markedElemFilter(value));
    } else if (key.startsWith(identifier + '.')) {
      // Strip the identifier prefix: "elem.qty" → "qty"
      const newKey = key.slice(identifier.length + 1);
      setOwn(translatedFilter, newKey, value);
    }
  }

  if (Object.keys(translatedFilter).length > 0) {
    if (typeof element !== 'object' || element === null) {
      // Primitive element can't have nested fields
      return false;
    }
    return matchesFilter(element as Document, translatedFilter);
  }

  return true;
}

/**
 * Resolve positional operators in a path and return all concrete paths.
 * For $ operator: replaces with the matched index
 * For $[] operator: expands to all array indices
 * For $[identifier] operator: expands to indices matching the array filter
 */
function resolvePositionalPaths(
  doc: Document,
  path: string,
  context?: PositionalContext
): string[] {
  if (!hasPositionalOperator(path)) {
    return [path];
  }

  const segments = path.split('.');
  return resolveSegments(doc, segments, 0, '', context);
}

/**
 * Recursively resolve path segments with positional operators.
 */
function resolveSegments(
  doc: Document,
  segments: string[],
  index: number,
  currentPath: string,
  context?: PositionalContext
): string[] {
  if (index >= segments.length) {
    return [currentPath];
  }

  const segment = segments[index];
  const parsed = parsePathSegment(segment);

  if (parsed.type === '$') {
    // $ operator - replace with matched index
    const matchedIndex = context?.matchedArrayIndex?.();

    if (matchedIndex === undefined) {
      // The server refuses a `$` the query did not position
      throw new MongoServerError(
        'The positional operator did not find the match needed from the query.',
        2
      );
    }

    const newPath = currentPath ? `${currentPath}.${matchedIndex}` : String(matchedIndex);
    return resolveSegments(doc, segments, index + 1, newPath, context);
  }

  if (parsed.type === '$[]') {
    // $[] operator - expand to all array indices
    const arrayPath = currentPath || segments.slice(0, index).join('.');
    const arr = getValueAtPath(doc as Record<string, unknown>, arrayPath);

    if (!Array.isArray(arr)) {
      return []; // Not an array, no paths to update
    }

    const results: string[] = [];
    for (let i = 0; i < arr.length; i++) {
      const newPath = currentPath ? `${currentPath}.${i}` : String(i);
      results.push(...resolveSegments(doc, segments, index + 1, newPath, context));
    }
    return results;
  }

  if (parsed.type === '$[identifier]') {
    // $[identifier] operator - expand to indices matching array filter
    const identifier = parsed.value as string;
    const filter = findArrayFilter(identifier, context?.arrayFilters);

    if (!filter) {
      throw new MongoServerError(
        `No array filter found for identifier '${identifier}' in path '${segments.join('.')}'`,
        2
      );
    }

    const arrayPath = currentPath || segments.slice(0, index).join('.');
    const arr = getValueAtPath(doc as Record<string, unknown>, arrayPath);

    if (!Array.isArray(arr)) {
      return []; // Not an array, no paths to update
    }

    const results: string[] = [];
    for (let i = 0; i < arr.length; i++) {
      if (elementMatchesArrayFilter(arr[i], identifier, filter)) {
        const newPath = currentPath ? `${currentPath}.${i}` : String(i);
        results.push(...resolveSegments(doc, segments, index + 1, newPath, context));
      }
    }
    return results;
  }

  // Regular field or numeric index
  const newPath = currentPath ? `${currentPath}.${segment}` : segment;
  return resolveSegments(doc, segments, index + 1, newPath, context);
}

/**
 * Push modifier object structure.
 */
interface PushModifiers {
  $each: unknown[];
  $position?: number;
  $slice?: number;
  $sort?: number | Record<string, 1 | -1>;
}

/**
 * Check if a value is a $push/$addToSet $each modifier.
 *
 * The $each modifier is used with $push and $addToSet to append multiple values
 * to an array in a single operation.
 *
 * @param value - The value to check
 * @returns True if the value is an object containing a $each property with an array value
 * @example
 * isPushEachModifier({ $each: [1, 2, 3] }) // true
 * isPushEachModifier([1, 2, 3]) // false
 * isPushEachModifier({ $each: "not an array" }) // false
 */
export function isPushEachModifier(value: unknown): value is PushModifiers {
  return (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    '$each' in value &&
    Array.isArray((value as { $each: unknown }).$each)
  );
}

/**
 * Helper for $push and $addToSet operators.
 *
 * Adds values to an array field. If the field doesn't exist, it creates a new array.
 * Supports the $each modifier to add multiple values at once.
 * Supports $position, $slice, and $sort modifiers.
 *
 * @param doc - The document to modify
 * @param path - The dot-notation path to the array field
 * @param value - The value to push (can be a single value or a $each modifier object)
 * @param unique - If true, only adds values that don't already exist in the array ($addToSet behavior)
 * @throws Error if the target field exists but is not an array
 */
function applyArrayPush(
  doc: Record<string, unknown>,
  path: string,
  value: unknown,
  unique: boolean,
  docId: string
): void {
  const currentValue = getValueAtPath(doc, path);
  const isModifier = isPushEachModifier(value);
  const valuesToAdd = isModifier ? value.$each : [value];
  const position = isModifier ? value.$position : undefined;
  const sliceValue = isModifier ? value.$slice : undefined;
  const sortSpec = isModifier ? value.$sort : undefined;

  // Get or create the array
  let arr: unknown[];
  if (currentValue === undefined) {
    arr = [];
    setValueByPath(doc, path, arr);
  } else if (Array.isArray(currentValue)) {
    arr = currentValue;
  } else if (unique) {
    throw new MongoServerError(
      `Cannot apply $addToSet to non-array field. Field named '${lastSegment(path)}' has non-array type ${bsonTypeName(currentValue)}`,
      2
    );
  } else {
    throw new MongoServerError(
      `The field '${path}' must be an array but is of type ${bsonTypeName(currentValue)} in document ${docId}`,
      2
    );
  }

  // Add values (with uniqueness check if needed)
  const newValues: unknown[] = [];
  for (const v of valuesToAdd) {
    if (unique) {
      if (
        !arr.some((existing) => valuesEqual(existing, v)) &&
        !newValues.some((existing) => valuesEqual(existing, v))
      ) {
        newValues.push(v);
      }
    } else {
      newValues.push(v);
    }
  }

  // Apply $position - insert at specific index
  if (position !== undefined) {
    // Negative positions count from end
    const insertAt =
      position < 0 ? Math.max(0, arr.length + position) : Math.min(position, arr.length);
    arr.splice(insertAt, 0, ...newValues);
  } else {
    // Default: append to end
    arr.push(...newValues);
  }

  // Apply $sort - sort the array after adding
  if (sortSpec !== undefined) {
    if (typeof sortSpec === 'number') {
      // Sort array of primitives (1 or -1, checked by validateUpdateDocument)
      arr.sort((a, b) => {
        const cmp = compareValues(a, b);
        return sortSpec === 1 ? cmp : -cmp;
      });
    } else if (typeof sortSpec === 'object' && sortSpec !== null) {
      // Sort array of objects by fields
      const sortFields = Object.entries(sortSpec);
      arr.sort((a, b) => {
        for (const [field, dir] of sortFields) {
          const aVal = getValueAtPath(a as Record<string, unknown>, field);
          const bVal = getValueAtPath(b as Record<string, unknown>, field);
          const cmp = compareValues(aVal, bVal);
          if (cmp !== 0) {
            return dir === 1 ? cmp : -cmp;
          }
        }
        return 0;
      });
    }
  }

  // Apply $slice - limit array size
  if (sliceValue !== undefined) {
    if (sliceValue === 0) {
      // Remove all elements
      arr.length = 0;
    } else if (sliceValue > 0) {
      // Keep first N elements
      if (arr.length > sliceValue) {
        arr.length = sliceValue;
      }
    } else {
      // Keep last N elements (negative slice)
      const keep = -sliceValue;
      if (arr.length > keep) {
        arr.splice(0, arr.length - keep);
      }
    }
  }
}

/** The last component of a dotted path (`a.b` → `b`). */
function lastSegment(path: string): string {
  return path.slice(path.lastIndexOf('.') + 1);
}

/** `$inc`/`$mul` applied to a field that holds a non-number. */
function nonNumericTarget(
  op: '$inc' | '$mul',
  docId: string,
  path: string,
  value: unknown
): MongoServerError {
  return new MongoServerError(
    `Cannot apply ${op} to a value of non-numeric type. ${docId} has the field '${lastSegment(path)}' of non-numeric type ${bsonTypeName(value)}`,
    14
  );
}

function isPlainModifierObject(value: unknown): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    !(value instanceof Date) &&
    bsonTypeName(value) === 'object'
  );
}

/** Check the `$each` modifiers of a `$push`/`$addToSet` value. */
function validateEachModifiers(op: '$push' | '$addToSet', value: unknown): void {
  if (!isPlainModifierObject(value) || !('$each' in value)) return;
  if (!Array.isArray(value.$each)) {
    if (op === '$push') {
      throw new MongoServerError(
        `The argument to $each in $push must be an array but it was of type: ${bsonTypeName(value.$each)}`,
        2
      );
    }
    throw new MongoServerError(
      `The argument to $each in $addToSet must be an array but it was of type ${bsonTypeName(value.$each)}`,
      14
    );
  }
  if (op !== '$push') return;
  if ('$position' in value && !Number.isInteger(value.$position)) {
    throw new MongoServerError(
      `The value for $position must be an integer value, not of type: ${bsonTypeName(value.$position)}`,
      2
    );
  }
  if ('$slice' in value && !Number.isInteger(value.$slice)) {
    throw new MongoServerError(
      `The value for $slice must be an integer value but was given type: ${bsonTypeName(value.$slice)}`,
      2
    );
  }
  if ('$sort' in value) {
    const sort = value.$sort;
    if (isPlainModifierObject(sort)) {
      if (Object.values(sort).some((dir) => dir !== 1 && dir !== -1)) {
        throw new MongoServerError('The sort element value must be either 1 or -1', 2);
      }
    } else if (sort !== 1 && sort !== -1) {
      throw new MongoServerError('The $sort element value must be either 1 or -1', 2);
    }
  }
}

/** Check one `$currentDate` spec. */
function validateCurrentDate(spec: unknown): void {
  if (typeof spec === 'boolean') return;
  if (!isPlainModifierObject(spec)) {
    throw new MongoServerError(
      `${bsonTypeName(spec)} is not valid type for $currentDate. Please use a boolean ('true') or a $type expression ({$type: 'timestamp/date'}).`,
      2
    );
  }
  for (const [key, type] of Object.entries(spec)) {
    if (key !== '$type') {
      throw new MongoServerError(`Unrecognized $currentDate option: ${key}`, 2);
    }
    if (type !== 'date' && type !== 'timestamp') {
      throw new MongoServerError(
        "The '$type' string field is required to be 'date' or 'timestamp': {$currentDate: {field : {$type: 'date'}}}",
        2
      );
    }
  }
}

/** Check one `$bit` spec. */
function validateBit(spec: unknown): void {
  if (!isPlainModifierObject(spec)) {
    throw new MongoServerError(
      `The $bit modifier is not compatible with a ${bsonTypeName(spec)}. You must pass in an embedded document: {$bit: {field: {and/or/xor: #}}`,
      2
    );
  }
  const ops = Object.entries(spec);
  if (ops.length === 0) {
    throw new MongoServerError(
      'You must pass in at least one bitwise operation. The format is: {$bit: {field: {and/or/xor: #}}',
      2
    );
  }
  for (const [op, operand] of ops) {
    if (op !== 'and' && op !== 'or' && op !== 'xor') {
      throw new MongoServerError(
        `The $bit modifier only supports 'and', 'or', and 'xor', not '${op}' which is an unknown operator: {${op}: ${formatBsonValue(operand)}}`,
        2
      );
    }
    if (typeof operand !== 'number' || !Number.isInteger(operand)) {
      throw new MongoServerError(
        `The $bit modifier field must be an Integer(32/64 bit); a '${bsonTypeName(operand)}' is not supported here: {${op}: ${formatBsonValue(operand)}}`,
        2
      );
    }
  }
}

/** Every `$[identifier]` in an update path must have an array filter. */
function validateArrayFilterIdentifiers(path: string, arrayFilters?: ArrayFilter[]): void {
  for (const segment of path.split('.')) {
    const parsed = parsePathSegment(segment);
    if (parsed.type === '$[identifier]') {
      const identifier = parsed.value as string;
      if (!findArrayFilter(identifier, arrayFilters)) {
        throw new MongoServerError(
          `No array filter found for identifier '${identifier}' in path '${path}'`,
          2
        );
      }
    }
  }
}

/**
 * Parse every array filter of an update the way the server does, first of all: a malformed
 * one is refused even when the update never uses it, and ahead of any error in the update
 * document. The server names them in its message (`Error parsing array filter :: caused by ::`).
 */
export function prepareArrayFilters(arrayFilters?: ArrayFilter[]): void {
  for (const arrayFilter of arrayFilters ?? []) {
    try {
      prepareFilter(arrayFilter);
    } catch (error) {
      if (error instanceof MongoServerError && error.constructor === MongoServerError) {
        throw new MongoServerError(
          `Error parsing array filter :: caused by :: ${error.message}`,
          error.code,
          error.codeName
        );
      }
      throw error;
    }
  }
}

/**
 * Parse the `$pull` conditions of an update document, whether or not the array exists or any
 * document matches: the server refuses a malformed condition with the bare query error.
 * Called once per command, not per document (`applyUpdateOperators` evaluates them).
 */
export function prepareUpdatePulls(update: UpdateOperators): void {
  if (update.$pull === null || typeof update.$pull !== 'object') return;
  for (const condition of Object.values(update.$pull)) {
    preparePullCondition(condition);
  }
}

/**
 * Check an update document the way the server does while parsing it, before
 * any document is matched: these errors are raised even when nothing matches,
 * and carry no "Plan executor error" prefix.
 *
 * @param update - The update operators document
 * @param arrayFilters - The update's arrayFilters, for `$[identifier]` paths
 * @throws MongoServerError with the server's message and code
 */
export function validateUpdateDocument(
  update: UpdateOperators,
  arrayFilters?: ArrayFilter[]
): void {
  for (const [op, fields] of Object.entries(update)) {
    if (fields === null || typeof fields !== 'object') continue;
    for (const [path, value] of Object.entries(fields as Record<string, unknown>)) {
      validateArrayFilterIdentifiers(path, arrayFilters);
      switch (op) {
        case '$inc':
        case '$mul':
          if (typeof value !== 'number') {
            const verb = op === '$inc' ? 'increment' : 'multiply';
            throw new MongoServerError(
              `Cannot ${verb} with non-numeric argument: {${path}: ${formatBsonValue(value)}}`,
              14
            );
          }
          break;
        case '$pop':
          if (typeof value !== 'number') {
            throw new MongoServerError(
              `Expected a number in: ${path}: ${formatBsonValue(value)}`,
              9
            );
          }
          if (!Number.isInteger(value)) {
            throw new MongoServerError(
              `Expected an integer: ${path}: ${formatBsonValue(value)}`,
              9
            );
          }
          if (value !== 1 && value !== -1) {
            throw new MongoServerError(`$pop expects 1 or -1, found: ${formatBsonValue(value)}`, 9);
          }
          break;
        case '$pullAll':
          if (!Array.isArray(value)) {
            throw new MongoServerError(
              `$pullAll requires an array argument but was given a ${bsonTypeName(value)}`,
              2
            );
          }
          break;
        case '$rename':
          if (typeof value !== 'string') {
            throw new MongoServerError(
              `The 'to' field for $rename must be a string: ${path}: ${formatBsonValue(value)}`,
              2
            );
          }
          if (value === path) {
            throw new MongoServerError(
              `The source and target field for $rename must differ: ${path}: ${formatBsonValue(value)}`,
              2
            );
          }
          break;
        case '$currentDate':
          validateCurrentDate(value);
          break;
        case '$bit':
          validateBit(value);
          break;
        case '$push':
        case '$addToSet':
          validateEachModifiers(op, value);
          break;
      }
    }
  }
}

/**
 * Apply MongoDB update operators to a document.
 *
 * Creates a new document with the specified update operators applied. Supports
 * $set, $unset, $inc, $push, $addToSet, $pop, $pull, $min, $max, $mul, $rename,
 * and $currentDate operators. The original document is not modified.
 *
 * @param doc - The original document to update
 * @param update - Update operators object containing one or more of: $set, $unset, $inc, $push, $addToSet, $pop, $pull, $min, $max, $mul, $rename, $currentDate
 * @returns A new document with all updates applied
 * @throws Error if $pop receives a value other than 1 or -1
 * @throws Error if $push, $addToSet, $pop, or $pull target a field that is not an array
 * @throws Error if $mul targets a non-numeric field
 * @throws Error if $rename source and destination are the same
 * @throws Error if $currentDate has an invalid type specification
 * @example
 * // Increment a counter
 * applyUpdateOperators({ count: 1 }, { $inc: { count: 1 } })
 * // Returns: { count: 2 }
 *
 * @example
 * // Set and push values
 * applyUpdateOperators(
 *   { name: "Alice", tags: ["user"] },
 *   { $set: { name: "Bob" }, $push: { tags: "admin" } }
 * )
 * // Returns: { name: "Bob", tags: ["user", "admin"] }
 *
 * @example
 * // Use $each modifier to push multiple values
 * applyUpdateOperators(
 *   { items: [1] },
 *   { $push: { items: { $each: [2, 3, 4] } } }
 * )
 * // Returns: { items: [1, 2, 3, 4] }
 */
export function applyUpdateOperators<T extends Document>(
  doc: T,
  update: UpdateOperators,
  context?: PositionalContext
): T {
  validateUpdateDocument(update, context?.arrayFilters);
  const result = cloneDocument(doc);
  // The server names the document by its _id in some messages: `{_id: 1}`.
  const idValue = (doc as { _id?: unknown })._id;
  const idPair = idValue === undefined ? '' : `_id: ${formatBsonValue(idValue)}`;
  const docId = `{${idPair}}`;

  // Apply $set
  if (update.$set) {
    for (const [path, value] of Object.entries(update.$set)) {
      const resolvedPaths = resolvePositionalPaths(result, path, context);
      for (const resolvedPath of resolvedPaths) {
        setValueByPath(result as Record<string, unknown>, resolvedPath, value);
      }
    }
  }

  // Apply $unset
  if (update.$unset) {
    for (const path of Object.keys(update.$unset)) {
      const resolvedPaths = resolvePositionalPaths(result, path, context);
      for (const resolvedPath of resolvedPaths) {
        deleteValueByPath(result as Record<string, unknown>, resolvedPath);
      }
    }
  }

  // Apply $inc
  if (update.$inc) {
    for (const [path, increment] of Object.entries(update.$inc)) {
      const resolvedPaths = resolvePositionalPaths(result, path, context);
      for (const resolvedPath of resolvedPaths) {
        const currentValue = getValueAtPath(result as Record<string, unknown>, resolvedPath);
        if (currentValue !== undefined && typeof currentValue !== 'number') {
          throw nonNumericTarget('$inc', docId, resolvedPath, currentValue);
        }
        const numericCurrent = currentValue ?? 0;
        setValueByPath(
          result as Record<string, unknown>,
          resolvedPath,
          numericCurrent + (increment as number)
        );
      }
    }
  }

  // Apply $push
  if (update.$push) {
    for (const [path, value] of Object.entries(update.$push)) {
      applyArrayPush(result as Record<string, unknown>, path, value, false, docId);
    }
  }

  // Apply $addToSet
  if (update.$addToSet) {
    for (const [path, value] of Object.entries(update.$addToSet)) {
      applyArrayPush(result as Record<string, unknown>, path, value, true, docId);
    }
  }

  // Apply $pop
  if (update.$pop) {
    for (const [path, direction] of Object.entries(update.$pop)) {
      const currentValue = getValueAtPath(result as Record<string, unknown>, path);

      if (currentValue === undefined) {
        continue;
      }

      if (!Array.isArray(currentValue)) {
        throw new MongoServerError(
          `Path '${path}' contains an element of non-array type '${bsonTypeName(currentValue)}'`,
          14
        );
      }

      if (currentValue.length > 0) {
        if (direction === 1) {
          currentValue.pop();
        } else {
          currentValue.shift();
        }
      }
    }
  }

  // Apply $pull
  if (update.$pull) {
    for (const [path, condition] of Object.entries(update.$pull)) {
      const currentValue = getValueAtPath(result as Record<string, unknown>, path);

      if (currentValue === undefined) {
        continue;
      }

      if (!Array.isArray(currentValue)) {
        throw new MongoServerError('Cannot apply $pull to a non-array value', 2);
      }

      const kind = pullConditionKind(condition);
      const filteredArray = currentValue.filter((elem) => {
        switch (kind) {
          case 'logical':
            // Use matchesFilter to handle top-level logical operators
            // Treat the element as a document for matching
            if (elem !== null && typeof elem === 'object' && !Array.isArray(elem)) {
              return !matchesFilter(elem as Document, condition as Filter<Document>);
            }
            // For primitives with logical operators, they can't match
            return true;
          case 'operators':
            return !matchesOperators(elem, condition as QueryOperators);
          case 'document':
            return !matchesPullCondition(elem, condition as Record<string, unknown>);
          case 'value':
            return !valuesEqual(elem, condition);
        }
      });

      currentValue.length = 0;
      currentValue.push(...filteredArray);
    }
  }

  // Apply $pullAll - remove all matching values from array
  if (update.$pullAll) {
    for (const [path, valuesToRemove] of Object.entries(update.$pullAll)) {
      const currentValue = getValueAtPath(result as Record<string, unknown>, path);

      if (currentValue === undefined) {
        continue;
      }

      if (!Array.isArray(currentValue)) {
        // The server implements $pullAll as a $pull and reports it as one.
        throw new MongoServerError('Cannot apply $pull to a non-array value', 2);
      }

      const filteredArray = currentValue.filter(
        (elem) => !(valuesToRemove as unknown[]).some((v) => valuesEqual(elem, v))
      );

      currentValue.length = 0;
      currentValue.push(...filteredArray);
    }
  }

  // Apply $min - only update if new value is less than current, in the BSON order across
  // types (an ObjectId is above a Binary, a number below a string), as the server does
  if (update.$min) {
    for (const [path, minValue] of Object.entries(update.$min)) {
      const resolvedPaths = resolvePositionalPaths(result, path, context);
      for (const resolvedPath of resolvedPaths) {
        const currentValue = getValueAtPath(result as Record<string, unknown>, resolvedPath);
        if (currentValue === undefined) {
          setValueByPath(result as Record<string, unknown>, resolvedPath, minValue);
        } else if (compare(minValue, currentValue) < 0) {
          setValueByPath(result as Record<string, unknown>, resolvedPath, minValue);
        }
      }
    }
  }

  // Apply $max - only update if new value is greater than current
  if (update.$max) {
    for (const [path, maxValue] of Object.entries(update.$max)) {
      const resolvedPaths = resolvePositionalPaths(result, path, context);
      for (const resolvedPath of resolvedPaths) {
        const currentValue = getValueAtPath(result as Record<string, unknown>, resolvedPath);
        if (currentValue === undefined) {
          setValueByPath(result as Record<string, unknown>, resolvedPath, maxValue);
        } else if (compare(maxValue, currentValue) > 0) {
          setValueByPath(result as Record<string, unknown>, resolvedPath, maxValue);
        }
      }
    }
  }

  // Apply $mul - multiply field by a number
  if (update.$mul) {
    for (const [path, multiplier] of Object.entries(update.$mul)) {
      const resolvedPaths = resolvePositionalPaths(result, path, context);
      for (const resolvedPath of resolvedPaths) {
        const currentValue = getValueAtPath(result as Record<string, unknown>, resolvedPath);
        if (currentValue === undefined) {
          setValueByPath(result as Record<string, unknown>, resolvedPath, 0);
        } else if (typeof currentValue !== 'number') {
          throw nonNumericTarget('$mul', docId, resolvedPath, currentValue);
        } else {
          setValueByPath(
            result as Record<string, unknown>,
            resolvedPath,
            currentValue * multiplier
          );
        }
      }
    }
  }

  // Apply $rename - rename fields
  if (update.$rename) {
    for (const [oldPath, newPath] of Object.entries(update.$rename)) {
      // newPath is a string that differs from oldPath (validateUpdateDocument)
      const value = getValueAtPath(result as Record<string, unknown>, oldPath);
      if (value !== undefined) {
        // Only rename if the old field exists
        deleteValueByPath(result as Record<string, unknown>, oldPath);
        setValueByPath(result as Record<string, unknown>, newPath as string, value);
      }
    }
  }

  // Apply $currentDate - set field to current date
  if (update.$currentDate) {
    for (const [path, spec] of Object.entries(update.$currentDate)) {
      const now = new Date();
      // The spec was checked by validateUpdateDocument: a boolean (true and
      // false both mean "now") or { $type: 'date' | 'timestamp' }.
      if ((spec as { $type?: string }).$type === 'timestamp') {
        // For timestamp, use numeric milliseconds
        // (MongoDB uses a Timestamp object, but we use numeric for simplicity)
        setValueByPath(result as Record<string, unknown>, path, now.getTime());
      } else {
        setValueByPath(result as Record<string, unknown>, path, now);
      }
    }
  }

  // Apply $bit - bitwise operations (and, or, xor)
  if (update.$bit) {
    for (const [path, operations] of Object.entries(update.$bit)) {
      let currentValue = getValueAtPath(result as Record<string, unknown>, path);

      // If field doesn't exist, initialize to 0
      if (currentValue === undefined) {
        currentValue = 0;
      }

      if (typeof currentValue !== 'number' || !Number.isInteger(currentValue)) {
        throw new MongoServerError(
          `Cannot apply $bit to a value of non-integral type.${idPair} has the field ${lastSegment(path)} of non-integer type ${bsonTypeName(currentValue)}`,
          2
        );
      }

      let intValue = currentValue;

      // Operands are integers (validateUpdateDocument)
      const ops = operations as Record<string, number>;
      if ('and' in ops) {
        intValue = intValue & ops.and;
      }
      if ('or' in ops) {
        intValue = intValue | ops.or;
      }
      if ('xor' in ops) {
        intValue = intValue ^ ops.xor;
      }

      setValueByPath(result as Record<string, unknown>, path, intValue);
    }
  }

  return result;
}

/**
 * Create a base document from a filter for upsert operations.
 *
 * Extracts simple equality conditions and $eq operators from the filter to create
 * a starting document. This is used in upsert operations to initialize a new document
 * with the values from the query filter. Only extracts safe, deterministic values
 * (direct equality and $eq operators). Complex operators like $gt, $in, etc. are ignored.
 *
 * @param filter - The query filter to extract values from
 * @returns A new document containing the extracted equality values
 * @example
 * // Simple equality
 * createDocumentFromFilter({ name: "Alice", age: 30 })
 * // Returns: { name: "Alice", age: 30 }
 *
 * @example
 * // With $eq operator
 * createDocumentFromFilter({ name: { $eq: "Bob" }, status: "active" })
 * // Returns: { name: "Bob", status: "active" }
 *
 * @example
 * // Dot notation paths
 * createDocumentFromFilter({ "address.city": "NYC" })
 * // Returns: { address: { city: "NYC" } }
 *
 * @example
 * // Complex operators are ignored
 * createDocumentFromFilter({ age: { $gt: 18 }, name: "Alice" })
 * // Returns: { name: "Alice" }
 */
export function createDocumentFromFilter<T extends Document>(filter: Filter<T>): T {
  const doc: Record<string, unknown> = {};

  for (const [key, value] of Object.entries(filter)) {
    if (!isOperatorObject(value)) {
      // Also handles a key with no '.': an own field, even for `__proto__` (MAN-60).
      setValueByPath(doc, key, value);
    } else if (
      value &&
      typeof value === 'object' &&
      '$eq' in value &&
      Object.keys(value).length === 1
    ) {
      const eqValue = (value as { $eq: unknown }).$eq;
      setValueByPath(doc, key, eqValue);
    }
  }

  return doc as T;
}

/**
 * The `_id` a replacement upsert takes from its filter, as the server infers
 * it: an equality on `_id` (a plain value, `$eq`, or a one-element `$in`) at
 * the top level, under `$and`, or in a one-element `$or`. A range, a regular
 * expression, a longer `$in` or `$or`, and `$nor` give nothing.
 *
 * Only `_id`: a replacement does not take the filter's other fields.
 * `createDocumentFromFilter` is the update upsert's version of this for every
 * field; it does not know `$and`, `$in` or `$or` and is MAN-71's to unify.
 *
 * @throws MongoServerError 111 for a dotted `_id.x` path, 54 for an array
 *   `_id` or an `_id` matched twice
 */
export function idFromFilter(filter: Filter<Document>): { found: boolean; value?: unknown } {
  const equalities: unknown[] = [];

  const collect = (clause: Record<string, unknown>): void => {
    for (const [key, value] of Object.entries(clause)) {
      if (key === '$and' && Array.isArray(value)) {
        for (const sub of value) collect(sub as Record<string, unknown>);
      } else if (key === '$or' && Array.isArray(value) && value.length === 1) {
        collect(value[0] as Record<string, unknown>);
      } else if (key.startsWith('_id.')) {
        throw new MongoServerError(
          `field at '_id' must be exactly specified, field at sub-path '${key}'found`,
          111
        );
      } else if (key === '_id') {
        let eq: unknown[] = [];
        if (!isOperatorObject(value)) {
          eq = [value];
        } else if ('$eq' in value) {
          eq = [(value as { $eq: unknown }).$eq];
        } else if (Array.isArray(value.$in) && value.$in.length === 1) {
          eq = value.$in;
        }
        for (const candidate of eq) {
          if (candidate instanceof RegExp || isBSONRegExpLike(candidate)) continue;
          equalities.push(candidate);
        }
      }
    }
  };
  collect(filter as Record<string, unknown>);

  if (equalities.length > 1) {
    throw new MongoServerError("cannot infer query fields to set, path '_id' is matched twice", 54);
  }
  if (equalities.length === 0) return { found: false };
  if (Array.isArray(equalities[0])) {
    throw new MongoServerError(
      "After applying the update to the document, the (immutable) field '_id' was found to be an array or array descendant.",
      54
    );
  }
  return { found: true, value: equalities[0] };
}

/**
 * Validate a replacement document the way the driver does before sending it:
 * a replacement whose FIRST key starts with '$' is taken for an update
 * document and rejected client-side. A '$' key further in is left to the
 * server (see {@link checkReplacementFields}).
 *
 * @param replacement - The replacement document to validate
 * @throws MongoInvalidArgumentError if the first key starts with '$'
 * @example
 * validateReplacement({ name: "Alice", age: 30 }) // ok
 * validateReplacement({ $set: { name: "Alice" } })
 * // Throws: "Replacement document must not contain atomic operators"
 */
export function validateReplacement<T extends Document>(replacement: T): void {
  const keys = Object.keys(replacement);
  if (keys.length > 0 && keys[0].startsWith('$')) {
    throw new MongoInvalidArgumentError('Replacement document must not contain atomic operators');
  }
}

/**
 * The server's check of a replacement document as it replaces a matched
 * document: no top-level field may start with '$'. (Nothing is checked when
 * no document matches.)
 *
 * @throws MongoServerError DollarPrefixedFieldName (52)
 */
export function checkReplacementFields<T extends Document>(replacement: T): void {
  for (const key of Object.keys(replacement)) {
    if (key.startsWith('$')) {
      throw new MongoServerError(
        `The dollar ($) prefixed field '${key}' in '${key}' is not allowed in the context of an update's replacement document. Consider using an aggregation pipeline with $replaceWith.`,
        52
      );
    }
  }
}
