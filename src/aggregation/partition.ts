/**
 * Partition utilities for aggregation stages.
 *
 * Used by $densify, $fill, $setWindowFields, $bucket, $bucketAuto
 * to group documents into partitions.
 */
import type { Document, SortSpec } from '../types.ts';
import type { EvaluateExpressionFn, VariableContext } from './types.ts';
import { getValueByPath, compareValuesForSort } from '../utils.ts';
import { valueKey } from '../document-utils.ts';

/**
 * Options for partitioning documents.
 */
export interface PartitionOptions {
  /** Expression form: any expression, e.g. "$field" or { a: "$a", b: "$b" } */
  partitionBy?: unknown;
  /** Array form: ["field1", "field2"] */
  partitionByFields?: string[];
  /**
   * Array form only: a document without the field is a partition of its own, apart from one
   * whose field is null (`$densify` on the server). By default missing and null share a key.
   */
  missingIsDistinct?: boolean;
}

/**
 * Generate a stable partition key from partition values.
 * Keys through `valueKey`, which keeps every BSON type apart.
 */
function getPartitionKey(values: unknown[], missingIsDistinct = false): string {
  if (missingIsDistinct) {
    return values.map((v) => (v === undefined ? 'missing' : `v${valueKey(v)}`)).join('|');
  }
  return valueKey(values);
}

/**
 * Partition documents into groups based on field values.
 *
 * @param docs - Documents to partition
 * @param options - Partitioning options
 * @param evaluate - Expression evaluation function
 * @param vars - Optional variable context for expression evaluation
 * @returns Map from partition key to array of documents
 */
export function partitionDocuments(
  docs: Document[],
  options: PartitionOptions,
  evaluate: EvaluateExpressionFn,
  vars?: VariableContext
): Map<string, Document[]> {
  const result = new Map<string, Document[]>();

  // No partitioning - all docs in single group
  if (options.partitionBy === undefined && !options.partitionByFields) {
    result.set('', docs);
    return result;
  }

  for (const doc of docs) {
    let partitionValues: unknown[];

    if (options.partitionByFields) {
      // Array form: extract values from specified fields
      partitionValues = options.partitionByFields.map((field) => getValueByPath(doc, field));
    } else if (options.partitionBy !== undefined) {
      // Expression form: any expression; its value is the partition key.
      // Callers validate the expression's type and value.
      partitionValues = [evaluate(options.partitionBy, doc, vars)];
    } else {
      partitionValues = [];
    }

    const key = getPartitionKey(partitionValues, options.missingIsDistinct);
    if (!result.has(key)) {
      result.set(key, []);
    }
    result.get(key)!.push(doc);
  }

  return result;
}

/**
 * Sort documents within a partition.
 *
 * @param docs - Documents to sort (not mutated)
 * @param sortBy - Sort specification
 * @returns New sorted array
 */
export function sortPartition(docs: Document[], sortBy: SortSpec): Document[] {
  const sortFields = Object.entries(sortBy) as [string, 1 | -1][];

  return [...docs].sort((a, b) => {
    for (const [field, direction] of sortFields) {
      const aValue = getValueByPath(a, field);
      const bValue = getValueByPath(b, field);
      const cmp = compareValuesForSort(aValue, bValue, direction);
      if (cmp !== 0) {
        return direction === 1 ? cmp : -cmp;
      }
    }
    return 0;
  });
}
