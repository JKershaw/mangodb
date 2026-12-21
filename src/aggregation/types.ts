/**
 * Shared types for aggregation pipeline.
 */
import type { Document, IndexInfo } from '../types.ts';

/**
 * Variable context for $filter, $map, $reduce expressions.
 */
export type VariableContext = Record<string, unknown>;

/**
 * Geo index information for aggregation context.
 */
export interface GeoIndexInfo {
  field: string;
  type: '2d' | '2dsphere';
  indexName: string;
}

/** What `$merge` does with one source document (see `MangoCollection._mergeOne`). */
export type MergeDecision<T> =
  | { action: 'replace'; doc: T }
  | { action: 'insert'; doc: T }
  | { action: 'skip' };

/**
 * Interface for database context needed by $lookup, $out, and $merge stages.
 */
export interface AggregationDbContext {
  /**
   * Open a collection of this database, or of database `db` when given (the
   * target of `$out` / `$merge` with a `db` field).
   */
  getCollection(
    name: string,
    db?: string
  ): {
    find(filter: Document): { toArray(): Promise<Document[]> };
    findOne(filter: Document): Promise<Document | null>;
    /** `$merge`: check and write one document under one hold of the target's lock. */
    _mergeOne(
      filter: Document,
      decide: (
        existing: Document | null
      ) => MergeDecision<Document> | Promise<MergeDecision<Document>>
    ): Promise<void>;
    /** `$merge`: the target's indexes (`on` needs a unique one). Takes no lock across the call. */
    indexes(): Promise<IndexInfo[]>;
    /** `$out`: make `docs` the whole target in one step. */
    _replaceAll(docs: Document[]): Promise<void>;
  };
  /**
   * The aggregate command's namespace (`db.coll`, or `db.$cmd.aggregate` for a
   * database-level aggregate). Used in run-time error messages, and to tell a
   * database-level aggregate apart.
   */
  namespace?: string;
  /** Get geo indexes for the current collection (used by $geoNear) */
  getGeoIndexes?(): Promise<GeoIndexInfo[]>;
}

/**
 * Operator evaluation function signature.
 */
export type EvaluateExpressionFn = (
  expr: unknown,
  doc: Document,
  vars?: VariableContext
) => unknown;
