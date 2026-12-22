/**
 * JSON Schema validator for MongoDB's $jsonSchema query operator.
 *
 * Implements JSON Schema draft 4 validation with MongoDB's BSON extensions.
 */

import type { MongoJSONSchema } from './types.ts';
import {
  BSON_TYPE_ALIASES,
  NUMBER_TYPE_CODES,
  getBSONTypeCode,
  matchesBSONType,
} from '../query-matcher.ts';
import { getOwn, hasOwn, isPlainObject, valuesEqual } from '../document-utils.ts';
import { MongoServerError } from '../errors.ts';
import { assertSafeRegex } from '../regex-guard.ts';
import { serverTypeName } from '../utils.ts';

/**
 * Map JSON Schema types to BSON types.
 */
const JSON_TO_BSON_TYPE: Record<string, string> = {
  string: 'string',
  number: 'number', // matches int, long, double, decimal
  boolean: 'bool',
  object: 'object',
  array: 'array',
  null: 'null',
};

/**
 * Validate a document against a MongoDB JSON Schema.
 *
 * @param doc - The document to validate
 * @param schema - The JSON Schema to validate against
 * @returns true if the document matches the schema
 */
export function validateDocument(doc: unknown, schema: MongoJSONSchema): boolean {
  checkSchemaKeywords(schema);

  // Metadata fields are ignored (title, description)

  // Type validation (bsonType or type)
  if (schema.bsonType !== undefined) {
    if (!validateBsonType(doc, schema.bsonType)) {
      return false;
    }
  }

  if (schema.type !== undefined) {
    if (!validateJsonSchemaType(doc, schema.type)) {
      return false;
    }
  }

  // Enum validation
  if (schema.enum !== undefined) {
    if (!validateEnum(doc, schema.enum)) {
      return false;
    }
  }

  // Logical composition
  if (schema.allOf !== undefined) {
    if (!schema.allOf.every((subSchema) => validateDocument(doc, subSchema))) {
      return false;
    }
  }

  if (schema.anyOf !== undefined) {
    if (!schema.anyOf.some((subSchema) => validateDocument(doc, subSchema))) {
      return false;
    }
  }

  if (schema.oneOf !== undefined) {
    const matchCount = schema.oneOf.filter((subSchema) => validateDocument(doc, subSchema)).length;
    if (matchCount !== 1) {
      return false;
    }
  }

  if (schema.not !== undefined) {
    if (validateDocument(doc, schema.not)) {
      return false;
    }
  }

  // Object-specific validation
  if (isPlainObject(doc)) {
    if (!validateObjectConstraints(doc, schema)) {
      return false;
    }
  }

  // Array-specific validation
  if (Array.isArray(doc)) {
    if (!validateArrayConstraints(doc, schema)) {
      return false;
    }
  }

  // String-specific validation
  if (typeof doc === 'string') {
    if (!validateStringConstraints(doc, schema)) {
      return false;
    }
  }

  // Numeric-specific validation
  if (typeof doc === 'number') {
    if (!validateNumericConstraints(doc, schema)) {
      return false;
    }
  }

  return true;
}

/**
 * Parse a `$jsonSchema` the way the server does when it receives the query: the argument
 * is an object, and every schema in it (`properties`, `patternProperties`, `allOf`, `anyOf`,
 * `oneOf`, `not`, `items`, `additionalProperties`, `additionalItems`) has well-formed
 * keywords, whether or not a document reaches it. `validateDocument` makes the same
 * per-keyword checks (`checkSchemaKeywords`) for the schemas it visits.
 */
export function checkJsonSchema(schema: unknown): void {
  if (!isPlainObject(schema)) {
    throw new MongoServerError('$jsonSchema must be an object', 14);
  }
  checkSchemaTree(schema as MongoJSONSchema);
}

function checkSchemaTree(schema: MongoJSONSchema): void {
  checkSchemaKeywords(schema);
  const keywords = schema as Record<string, unknown>;
  for (const keyword of ['properties', 'patternProperties']) {
    const map = keywords[keyword];
    if (map === undefined) continue;
    if (!isPlainObject(map)) {
      throw new MongoServerError(`$jsonSchema keyword '${keyword}' must be an object`, 14);
    }
    for (const sub of Object.values(map)) checkSubSchema(sub);
  }
  for (const keyword of ['allOf', 'anyOf', 'oneOf']) {
    const list = keywords[keyword];
    if (list === undefined) continue;
    if (!Array.isArray(list)) {
      throw new MongoServerError(`$jsonSchema keyword '${keyword}' must be an array`, 14);
    }
    if (list.length === 0) {
      throw new MongoServerError(`$jsonSchema keyword '${keyword}' must be a non-empty array`, 2);
    }
    for (const sub of list) checkSubSchema(sub);
  }
  if (keywords.not !== undefined) {
    if (!isPlainObject(keywords.not)) {
      throw new MongoServerError(
        `$jsonSchema keyword 'not' must be an object, but found an element of type ${serverTypeName(keywords.not)}`,
        14
      );
    }
    checkSchemaTree(keywords.not as MongoJSONSchema);
  }
  const items = keywords.items;
  if (Array.isArray(items)) items.forEach(checkSubSchema);
  else checkSubSchema(items);
  checkSubSchema(keywords.additionalProperties);
  checkSubSchema(keywords.additionalItems);
}

/** A sub-schema is walked when it is an object; a boolean or another value is not a schema. */
function checkSubSchema(sub: unknown): void {
  if (isPlainObject(sub)) checkSchemaTree(sub as MongoJSONSchema);
}

/**
 * Reject malformed `type`, `bsonType` and `required` keywords with the
 * server's parse errors.
 */
function checkSchemaKeywords(schema: MongoJSONSchema): void {
  if (schema.type !== undefined && schema.bsonType !== undefined) {
    throw new MongoServerError("Cannot specify both $jsonSchema keywords 'type' and 'bsonType'", 9);
  }
  for (const keyword of ['type', 'bsonType'] as const) {
    const value: unknown = schema[keyword];
    if (value === undefined) continue;
    if (typeof value !== 'string' && !Array.isArray(value)) {
      throw new MongoServerError(
        `$jsonSchema keyword '${keyword}' must be either a string or an array of strings`,
        14
      );
    }
    const names: unknown[] = Array.isArray(value) ? value : [value];
    if (names.some((name) => typeof name !== 'string')) {
      throw new MongoServerError(
        `$jsonSchema keyword '${keyword}' array elements must be strings`,
        14
      );
    }
    if (names.length === 0) {
      throw new MongoServerError(`$jsonSchema keyword '${keyword}' must name at least one type`, 9);
    }
    for (const name of names as string[]) {
      if (keyword === 'type' && name === 'integer') {
        throw new MongoServerError("$jsonSchema type 'integer' is not currently supported.", 9);
      }
      const known =
        keyword === 'type'
          ? Object.hasOwn(JSON_TO_BSON_TYPE, name)
          : name === 'number' || Object.hasOwn(BSON_TYPE_ALIASES, name);
      if (!known) {
        throw new MongoServerError(`Unknown type name alias: ${name}`, 2);
      }
    }
  }
  const required: unknown = schema.required;
  if (required !== undefined) {
    if (!Array.isArray(required)) {
      throw new MongoServerError(
        `$jsonSchema keyword 'required' must be an array, but found an element of type ${serverTypeName(required)}`,
        14
      );
    }
    const nonString = required.find((field) => typeof field !== 'string');
    if (nonString !== undefined) {
      throw new MongoServerError(
        `$jsonSchema keyword 'required' must be an array of strings, but found an element of type: ${serverTypeName(nonString)}`,
        14
      );
    }
    if (required.length === 0) {
      throw new MongoServerError("$jsonSchema keyword 'required' cannot be an empty array", 9);
    }
  }
}

/**
 * Validate bsonType constraint.
 */
function validateBsonType(value: unknown, bsonType: string | string[]): boolean {
  const types = Array.isArray(bsonType) ? bsonType : [bsonType];

  // Value must match at least one of the specified types
  return types.some((type) => {
    // Handle "number" specially - it matches int, long, double, decimal
    if (type === 'number') {
      const valueType = getBSONTypeCode(value);
      return NUMBER_TYPE_CODES.has(valueType);
    }

    // Check if type is valid
    if (!(type in BSON_TYPE_ALIASES)) {
      throw new MongoServerError(`Unknown type name alias: ${type}`, 2);
    }

    return matchesBSONType(value, type);
  });
}

/**
 * Validate JSON Schema type constraint.
 */
function validateJsonSchemaType(value: unknown, type: string | string[]): boolean {
  const types = Array.isArray(type) ? type : [type];

  return types.some((t) => {
    const bsonType = JSON_TO_BSON_TYPE[t];
    if (!bsonType) {
      throw new MongoServerError(`Unknown type name alias: ${t}`, 2);
    }

    // "number" in JSON Schema matches any numeric type
    if (t === 'number') {
      const valueType = getBSONTypeCode(value);
      return NUMBER_TYPE_CODES.has(valueType);
    }

    return matchesBSONType(value, bsonType);
  });
}

/**
 * Equality for `enum` and `uniqueItems`: `$jsonSchema` ignores the key order of embedded
 * documents (checked on mongod 8.2.4: `{y: 2, x: 1}` satisfies `enum: [{x: 1, y: 2}]`), unlike
 * query equality, which `valuesEqual` follows (MAN-64). Everything else is `valuesEqual`.
 */
function schemaValuesEqual(a: unknown, b: unknown): boolean {
  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((item, i) => schemaValuesEqual(item, b[i]));
  }
  if (isPlainObject(a) && isPlainObject(b)) {
    const aKeys = Object.keys(a);
    return (
      aKeys.length === Object.keys(b).length &&
      aKeys.every((key) => hasOwn(b, key) && schemaValuesEqual(getOwn(a, key), getOwn(b, key)))
    );
  }
  return valuesEqual(a, b);
}

/**
 * Validate enum constraint.
 */
function validateEnum(value: unknown, enumValues: unknown[]): boolean {
  return enumValues.some((enumVal) => schemaValuesEqual(value, enumVal));
}

/**
 * Validate object-specific constraints.
 */
function validateObjectConstraints(obj: Record<string, unknown>, schema: MongoJSONSchema): boolean {
  const objKeys = Object.keys(obj);

  // required validation
  if (schema.required !== undefined) {
    for (const field of schema.required) {
      // Own fields only: `in` also finds inherited names such as `constructor`.
      if (!hasOwn(obj, field)) {
        return false;
      }
    }
  }

  // minProperties / maxProperties
  if (schema.minProperties !== undefined && objKeys.length < schema.minProperties) {
    return false;
  }
  if (schema.maxProperties !== undefined && objKeys.length > schema.maxProperties) {
    return false;
  }

  // properties validation
  if (schema.properties !== undefined) {
    for (const [propName, propSchema] of Object.entries(schema.properties)) {
      if (hasOwn(obj, propName)) {
        if (!validateDocument(getOwn(obj, propName), propSchema)) {
          return false;
        }
      }
    }
  }

  // patternProperties validation
  if (schema.patternProperties !== undefined) {
    for (const [pattern, propSchema] of Object.entries(schema.patternProperties)) {
      assertSafeRegex(pattern, 51091);
      const regex = new RegExp(pattern);
      for (const key of objKeys) {
        if (regex.test(key)) {
          if (!validateDocument(obj[key], propSchema)) {
            return false;
          }
        }
      }
    }
  }

  // additionalProperties validation
  if (schema.additionalProperties !== undefined) {
    const declaredProps = new Set(Object.keys(schema.properties || {}));
    const patternRegexes = Object.keys(schema.patternProperties || {}).map((p) => {
      assertSafeRegex(p, 51091);
      return new RegExp(p);
    });

    for (const key of objKeys) {
      // Skip if property is declared in properties
      if (declaredProps.has(key)) continue;

      // Skip if property matches any patternProperties
      if (patternRegexes.some((regex) => regex.test(key))) continue;

      // This is an additional property
      if (schema.additionalProperties === false) {
        return false;
      } else if (typeof schema.additionalProperties === 'object') {
        if (!validateDocument(obj[key], schema.additionalProperties)) {
          return false;
        }
      }
      // additionalProperties: true allows any additional properties
    }
  }

  // dependencies validation
  if (schema.dependencies !== undefined) {
    for (const [prop, dep] of Object.entries(schema.dependencies)) {
      if (hasOwn(obj, prop)) {
        if (Array.isArray(dep)) {
          // Property dependency: if prop exists, all deps must exist
          for (const depProp of dep) {
            if (!hasOwn(obj, depProp)) {
              return false;
            }
          }
        } else {
          // Schema dependency: if prop exists, object must match schema
          if (!validateDocument(obj, dep)) {
            return false;
          }
        }
      }
    }
  }

  return true;
}

/**
 * Validate array-specific constraints.
 */
function validateArrayConstraints(arr: unknown[], schema: MongoJSONSchema): boolean {
  // minItems / maxItems
  if (schema.minItems !== undefined && arr.length < schema.minItems) {
    return false;
  }
  if (schema.maxItems !== undefined && arr.length > schema.maxItems) {
    return false;
  }

  // uniqueItems
  if (schema.uniqueItems === true) {
    for (let i = 0; i < arr.length; i++) {
      for (let j = i + 1; j < arr.length; j++) {
        if (schemaValuesEqual(arr[i], arr[j])) {
          return false;
        }
      }
    }
  }

  // items validation
  if (schema.items !== undefined) {
    if (Array.isArray(schema.items)) {
      // Tuple validation: each position has its own schema
      for (let i = 0; i < schema.items.length && i < arr.length; i++) {
        if (!validateDocument(arr[i], schema.items[i])) {
          return false;
        }
      }

      // additionalItems validation for items beyond the tuple
      if (schema.additionalItems !== undefined && arr.length > schema.items.length) {
        for (let i = schema.items.length; i < arr.length; i++) {
          if (schema.additionalItems === false) {
            return false;
          } else if (typeof schema.additionalItems === 'object') {
            if (!validateDocument(arr[i], schema.additionalItems)) {
              return false;
            }
          }
        }
      }
    } else {
      // All items must match the schema
      for (const item of arr) {
        if (!validateDocument(item, schema.items)) {
          return false;
        }
      }
    }
  }

  return true;
}

/**
 * Validate string-specific constraints.
 */
function validateStringConstraints(str: string, schema: MongoJSONSchema): boolean {
  // minLength / maxLength (character count, not bytes)
  if (schema.minLength !== undefined && str.length < schema.minLength) {
    return false;
  }
  if (schema.maxLength !== undefined && str.length > schema.maxLength) {
    return false;
  }

  // pattern validation
  if (schema.pattern !== undefined) {
    assertSafeRegex(schema.pattern, 51091);
    const regex = new RegExp(schema.pattern);
    if (!regex.test(str)) {
      return false;
    }
  }

  return true;
}

/**
 * Validate numeric-specific constraints.
 */
function validateNumericConstraints(num: number, schema: MongoJSONSchema): boolean {
  // Handle NaN - typically fails numeric constraints
  if (Number.isNaN(num)) {
    return false;
  }

  // minimum / maximum with exclusive variants
  if (schema.minimum !== undefined) {
    if (schema.exclusiveMinimum === true) {
      if (num <= schema.minimum) return false;
    } else {
      if (num < schema.minimum) return false;
    }
  }

  if (schema.maximum !== undefined) {
    if (schema.exclusiveMaximum === true) {
      if (num >= schema.maximum) return false;
    } else {
      if (num > schema.maximum) return false;
    }
  }

  // multipleOf validation
  if (schema.multipleOf !== undefined) {
    // Use modulo with tolerance for floating point precision
    const remainder = num % schema.multipleOf;
    const tolerance = 1e-10;
    if (Math.abs(remainder) > tolerance && Math.abs(remainder - schema.multipleOf) > tolerance) {
      return false;
    }
  }

  return true;
}
