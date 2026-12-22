/**
 * `$densify` (MAN-78, finding-beb950ce).
 *
 * The server's rule, read from mongod 8.2.4: per partition the output is the partition's
 * ORIGINAL documents, sorted by the field, merged with a generated document for every grid value
 * that equals no original. So the stage is three steps and nothing else:
 *
 *   1. sort the originals (null and missing first, in input order; then numbers or dates);
 *   2. generate the grid `lower, lower + step, ...` below the upper bound;
 *   3. merge the two by value.
 *
 * Originals are never dropped or collapsed: two documents with one value both stay, a document
 * whose field is null or missing passes through, and an original outside explicit bounds stays.
 * The old code walked the grid and looked originals up in a map by value, which dropped every
 * off-grid original and collapsed duplicates.
 *
 * Grid details, all probed:
 * - Numbers step by repeated addition (`0.1` steps give `0.7999999999999999`, not `0.8`).
 * - Dates step from the previous value through `addDateStep`, so a month step clamps and drifts
 *   (Jan 31 gives Feb 29, Mar 29, Apr 29, ...).
 * - `bounds: 'full'` is the lowest and highest value over ALL partitions (the grid is shared),
 *   `'partition'` is each partition's own; both include the upper bound. An explicit
 *   `[lower, upper]` stops strictly below `upper`.
 * - A partition with no number or date generates nothing, except that without
 *   `partitionByFields` explicit bounds generate a grid even for an empty input.
 * - A generated document is the partition fields (copied from the partition) and the field.
 */
import type { Document } from '../types.ts';
import { getOwn, hasOwn, isPlainObject } from '../document-utils.ts';
import { compare, isLeafValue } from '../bson-types.ts';
import { setValueByPath, getValueByPath } from '../utils.ts';
import { partitionDocuments } from './partition.ts';
import { addDateStep, isValidTimeUnit, type TimeUnit } from './date-utils.ts';
import { EMPTY_FIELD_PATH, executorError, stageError, typeName } from './stage-errors.ts';
import { evaluateExpression } from './expression.ts';
import { checkFieldName } from './parse.ts';
import { MongoServerError } from '../errors.ts';

export interface DensifySpec {
  field: string;
  range: {
    step: number;
    unit?: string;
    bounds?: unknown;
  };
  partitionByFields?: string[];
}

/** The server's `internalQueryMaxAllowedDensifyDocs`. */
const MAX_GENERATED_DOCS = 500000;

type Bound = number | Date;

const key = (value: Bound): number => (value instanceof Date ? value.getTime() : value);

/**
 * The field's value, or undefined when it is missing. The path walks own properties of
 * documents only: through an array it is missing (the server leaves such a document alone).
 */
function fieldValue(doc: Document, path: string): unknown {
  let current: unknown = doc;
  for (const segment of path.split('.')) {
    if (!isPlainObject(current) || isLeafValue(current) || !hasOwn(current, segment)) {
      return undefined;
    }
    current = getOwn(current, segment);
  }
  return current;
}

/** `{field}.{key}` is not an argument the stage takes. */
function unknownField(path: string): MongoServerError {
  return stageError(`BSON field '$densify.${path}' is an unknown field.`, 40415, 'IDLUnknownField');
}

/**
 * Check the stage's arguments, with the server's codes and messages, in the order it checks.
 * The command calls it before any stage runs (MAN-95), and so does `densify`.
 */
export function parseDensify(spec: DensifySpec): {
  bounds: 'full' | 'partition' | [Bound, Bound];
} {
  if (isPlainObject(spec)) {
    for (const key of Object.keys(spec)) {
      if (key !== 'field' && key !== 'range' && key !== 'partitionByFields')
        throw unknownField(key);
    }
    if (isPlainObject(spec.range)) {
      for (const key of Object.keys(spec.range)) {
        if (key !== 'step' && key !== 'unit' && key !== 'bounds') {
          throw unknownField(`range.${key}`);
        }
      }
    }
  }
  const missing = (field: string) =>
    stageError(
      `BSON field '$densify.${field}' is missing but a required field`,
      40414,
      'IDLFailedToParse'
    );
  if (spec.field === undefined) throw missing('field');
  if (spec.range === undefined) throw missing('range');
  if (spec.range.step === undefined) throw missing('range.step');
  if (spec.range.bounds === undefined) throw missing('range.bounds');

  if (spec.field === '') {
    throw stageError(EMPTY_FIELD_PATH, 40352);
  }
  if (spec.field.startsWith('$')) {
    throw stageError(
      `Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '${spec.field.split('.')[0]}'.`,
      16410
    );
  }
  if (typeof spec.range.step !== 'number' || spec.range.step <= 0) {
    throw stageError(
      'The step parameter in a range statement must be a strictly positive numeric value',
      5733401
    );
  }
  if (spec.range.unit !== undefined && !Number.isInteger(spec.range.step)) {
    throw stageError(
      'The step parameter in a range statement must be a whole number when densifying a date range',
      6586400
    );
  }
  if (spec.range.unit !== undefined && !isValidTimeUnit(spec.range.unit)) {
    throw stageError(`unknown time unit value: ${spec.range.unit}`, 9);
  }
  if (spec.partitionByFields !== undefined && !Array.isArray(spec.partitionByFields)) {
    throw stageError(
      `BSON field '$densify.partitionByFields' is the wrong type '${typeName(spec.partitionByFields)}', expected type 'array'`,
      14
    );
  }
  spec.partitionByFields?.forEach((field, i) => {
    if (typeof field !== 'string') {
      throw stageError(
        `BSON field '$densify.partitionByFields.${i}' is the wrong type '${typeName(field)}', expected type 'string'`,
        14
      );
    }
    checkFieldName(field);
  });

  const bounds = spec.range.bounds;
  if (typeof bounds === 'string') {
    if (bounds !== 'full' && bounds !== 'partition') {
      throw stageError("Bounds string must either be 'full' or 'partition'", 5946802);
    }
    if (bounds === 'partition' && !spec.partitionByFields?.length) {
      throw stageError(
        "One cannot specify the bounds as 'partition' without specifying a non-empty array of partitionByFields. You may have meant to specify 'full' bounds.",
        5733408
      );
    }
    return { bounds };
  }
  if (!Array.isArray(bounds)) {
    throw stageError(
      "The bounds in a range statement must be the string 'full', 'partition', or an ascending array of two numbers or two dates",
      5733404
    );
  }
  if (bounds.length !== 2) {
    throw stageError(
      'A bounding array in a range statement must have exactly two elements',
      5733403
    );
  }
  if (!bounds.every((b) => typeof b === 'number' || b instanceof Date)) {
    throw stageError('Explicit bounds must be numeric or dates', 5946800);
  }
  const [lower, upper] = bounds as [Bound, Bound];
  // Numbers sort before dates, so a mixed pair is "ascending" only as [number, date].
  if (compare(lower, upper) > 0) {
    throw stageError(
      'A bounding array must be an ascending array of either two dates or two numbers',
      5733402
    );
  }
  if (typeof lower === 'number' && spec.range.unit !== undefined) {
    throw stageError('Numeric bounds may not have unit parameter', 5733409);
  }
  if (typeof lower !== typeof upper) {
    throw stageError(
      'A bounding array must contain either both dates or both numeric types',
      5733406
    );
  }
  if (lower instanceof Date && spec.range.unit === undefined) {
    throw stageError('A bounding array of dates must specify a unit', 5733410);
  }
  return { bounds: [lower, upper] };
}

/** One partition: its documents split into those that pass through and the sorted originals. */
interface PartitionState {
  docs: Document[];
  passThrough: Document[];
  /** Sorted ascending by value; equal values keep input order. */
  originals: { value: Bound; doc: Document }[];
}

export function densify(
  spec: DensifySpec,
  docs: Document[],
  namespace: string | undefined
): Document[] {
  const { bounds } = parseDensify(spec);
  const unit = spec.range.unit as TimeUnit | undefined;
  const step = spec.range.step;
  const wantsDates = unit !== undefined;
  const partitioned = (spec.partitionByFields?.length ?? 0) > 0;

  const partitions = partitionDocuments(
    docs,
    { partitionByFields: spec.partitionByFields, missingIsDistinct: true },
    evaluateExpression
  );

  // Step 1, per partition: sort the originals, and refuse a value that is not the right type.
  const states: PartitionState[] = [];
  for (const [, partitionDocs] of partitions) {
    const passThrough: Document[] = [];
    const typed: { value: unknown; doc: Document }[] = [];
    for (const doc of partitionDocs) {
      const value = fieldValue(doc, spec.field);
      if (value === undefined || value === null) passThrough.push(doc);
      else typed.push({ value, doc });
    }
    // Array#sort is stable, so equal values keep their input order.
    typed.sort((a, b) => compare(a.value, b.value));
    for (const { value } of typed) {
      const isDate = value instanceof Date;
      if (typeof value !== 'number' && !isDate) {
        throw executorError(namespace, 'Densify field type must be numeric or a date', 5733201);
      }
      if (isDate && !wantsDates) {
        throw executorError(
          namespace,
          'Encountered date densify value in collection when step does not have a date unit.',
          6053600
        );
      }
      if (!isDate && wantsDates) {
        throw executorError(
          namespace,
          'Encountered numeric densify value in collection when step has a date unit.',
          6053600
        );
      }
    }
    states.push({
      docs: partitionDocs,
      passThrough,
      originals: typed as { value: Bound; doc: Document }[],
    });
  }

  // `full` bounds: the lowest and highest value over every partition.
  let fullLower: Bound | undefined;
  let fullUpper: Bound | undefined;
  for (const { originals } of states) {
    if (originals.length === 0) continue;
    const first = originals[0].value;
    const last = originals[originals.length - 1].value;
    if (fullLower === undefined || key(first) < key(fullLower)) fullLower = first;
    if (fullUpper === undefined || key(last) > key(fullUpper)) fullUpper = last;
  }

  const results: Document[] = [];
  let generated = 0;

  for (const state of states) {
    const { originals } = state;
    results.push(...state.passThrough);

    // This partition's grid: [lower, upper), or [lower, upper] when `inclusive`.
    let lower: Bound | undefined;
    let upper: Bound | undefined;
    let inclusive = true;
    if (Array.isArray(bounds)) {
      // Explicit bounds apply to every partition that has a value; without partitions they
      // apply to the lone partition even when it has none (an empty input gets the grid).
      if (originals.length > 0 || !partitioned) {
        [lower, upper] = bounds;
        inclusive = false;
      }
    } else if (originals.length > 0) {
      if (bounds === 'full') {
        lower = fullLower;
        upper = fullUpper;
      } else {
        lower = originals[0].value;
        upper = originals[originals.length - 1].value;
      }
    }

    if (lower === undefined || upper === undefined) {
      for (const { doc } of originals) results.push(doc);
      continue;
    }

    // The partition fields a generated document carries.
    const partitionValues: [string, unknown][] = [];
    const sample = state.docs[0];
    if (sample !== undefined) {
      for (const field of spec.partitionByFields ?? []) {
        const value = getValueByPath(sample, field);
        if (value !== undefined) partitionValues.push([field, value]);
      }
    }

    // Steps 2 and 3: walk the grid and the sorted originals together.
    const upperKey = key(upper);
    let next = 0;
    let current: Bound = lower;
    for (;;) {
      const currentKey = key(current);
      if (inclusive ? !(currentKey <= upperKey) : !(currentKey < upperKey)) break;

      // Originals below this grid value come first.
      while (next < originals.length && key(originals[next].value) < currentKey) {
        results.push(originals[next++].doc);
      }
      // An original on the grid value stands in for it (it is emitted at the next step).
      if (next >= originals.length || key(originals[next].value) !== currentKey) {
        if (++generated > MAX_GENERATED_DOCS) {
          throw executorError(
            namespace,
            `Generated ${generated} documents in $densify, which is over the limit of ${MAX_GENERATED_DOCS}. Increase the 'internalQueryMaxAllowedDensifyDocs' parameter to allow more generated documents`,
            5897900
          );
        }
        const generatedDoc: Document = {};
        for (const [field, value] of partitionValues) setValueByPath(generatedDoc, field, value);
        setValueByPath(
          generatedDoc,
          spec.field,
          current instanceof Date ? new Date(current.getTime()) : current
        );
        results.push(generatedDoc);
      }

      current =
        current instanceof Date ? addDateStep(current, step, unit as TimeUnit) : current + step;
    }
    while (next < originals.length) results.push(originals[next++].doc);
  }

  return results;
}
