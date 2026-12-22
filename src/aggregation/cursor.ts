/**
 * AggregationCursor and pipeline stage implementations.
 */
import { matchesFilter, prepareFilter } from '../query-matcher.ts';
import { carryPrepared, markPrepared, markPreparedDeep } from '../parse-tripwire.ts';
import { getValueByPath, setValueByPath, compareValuesForSort } from '../utils.ts';
import {
  cloneDocument,
  valuesEqual,
  valueKey,
  setOwn,
  deleteValueByPath,
} from '../document-utils.ts';
import type {
  Document,
  Filter,
  PipelineStage,
  SortSpec,
  UnwindOptions,
  ProjectExpression,
} from '../types.ts';
import type { AggregationDbContext, MergeDecision } from './types.ts';
import { evaluateExpression } from './expression.ts';
import type { Operand } from './operand.ts';
import {
  checkFieldName,
  prepareExpression,
  prepareStageExpressions,
  EXPRESSION_SCOPE,
  type Scope,
} from './parse.ts';
import { checkVariableName } from './operand.ts';
import {
  checkPartitionByFields,
  checkPipelineArray,
  parseReplaceRootSpec,
  parseSortByCountSpec,
  parseSortSpec,
  parseWindowBounds,
} from './stage-specs.ts';
import { resolveFieldPath } from './field-path.ts';
import {
  WINDOW_ACCUMULATORS,
  accumulatorFor,
  createAccumulator,
  parseAccumulator,
  parseAccumulatorFields,
  parseGroupSpec,
  type Accumulator,
  type AccumulatorField,
} from './accumulators.ts';
import { createSystemVars, REDACT_DESCEND, REDACT_PRUNE, REDACT_KEEP } from './system-vars.ts';
import { traverseDocument } from './traverse.ts';
import { partitionDocuments, sortPartition } from './partition.ts';
import { densify, parseDensify, type DensifySpec } from './densify.ts';
import { applyLocf, applyLinearFill } from './gap-fill.ts';
import {
  distanceToGeometry,
  parseNearQuery,
  invalidNearPointMessage,
  GeoNearIndexRequiredError,
} from '../geo/index.ts';
import { MongoServerError } from '../errors.ts';
import { databaseNameProblem, validateDatabaseName } from '../storage-paths.ts';
import { operators } from './operators/index.ts';
import {
  dependencyDocument,
  EMPTY_FIELD_PATH,
  executorError,
  finalError,
  formatBson,
  formatValue,
  isPlainObject,
  stageError,
  typeName,
  wrapStageError,
  unknownProjectionExpressionError,
} from './stage-errors.ts';

/** Stage names MangoDB implements. */
const KNOWN_STAGES = new Set([
  '$match',
  '$project',
  '$sort',
  '$limit',
  '$skip',
  '$count',
  '$unwind',
  '$group',
  '$lookup',
  '$addFields',
  '$set',
  '$replaceRoot',
  '$replaceWith',
  '$unset',
  '$redact',
  '$graphLookup',
  '$densify',
  '$fill',
  '$setWindowFields',
  '$out',
  '$merge',
  '$sortByCount',
  '$sample',
  '$facet',
  '$bucket',
  '$bucketAuto',
  '$unionWith',
  '$geoNear',
  '$documents',
]);

/** A fresh accumulator for each parsed field of a group, bucket or output specification. */
function buildAccumulators(fields: readonly AccumulatorField[]): Map<string, Accumulator> {
  return new Map(fields.map(({ field, accumulator }) => [field, accumulatorFor(accumulator)]));
}

/** Window functions MangoDB implements. */
const WINDOW_FUNCTIONS = new Set([
  '$documentNumber',
  '$rank',
  '$denseRank',
  '$locf',
  '$linearFill',
  '$shift',
  '$sum',
  '$avg',
  '$min',
  '$max',
  '$count',
  '$first',
  '$last',
  '$push',
  '$addToSet',
  '$derivative',
  '$integral',
  '$expMovingAvg',
  '$covariancePop',
  '$covarianceSamp',
  '$stdDevPop',
  '$stdDevSamp',
]);

/** Stages the server does not allow inside $facet. */
const FACET_DISALLOWED = new Set(['$out', '$merge', '$facet', '$geoNear', '$documents']);

const LOOKUP_FIELDS = new Set(['from', 'as', 'localField', 'foreignField', 'let', 'pipeline']);

const GRAPH_LOOKUP_FIELDS = new Set([
  'from',
  'as',
  'startWith',
  'connectFromField',
  'connectToField',
  'maxDepth',
  'depthField',
  'restrictSearchWithMatch',
]);

/** The specification of a `$merge` stage, as far as MangoDB reads it. */
interface MergeSpec {
  into: string | { db?: string; coll: string };
  on?: string | string[];
  whenMatched?: 'replace' | 'keepExisting' | 'merge' | 'fail' | PipelineStage[];
  whenNotMatched?: 'insert' | 'discard' | 'fail';
  let?: unknown;
}

const MERGE_WHEN_MATCHED = ['replace', 'keepExisting', 'merge', 'fail'];
const MERGE_WHEN_NOT_MATCHED = ['insert', 'discard', 'fail'];

/** The name of a pipeline stage (its single key), if it is an object. */
function stageName(stage: unknown): string | undefined {
  return isPlainObject(stage) ? Object.keys(stage)[0] : undefined;
}

/**
 * Specification for $geoNear aggregation stage.
 */
interface GeoNearSpec {
  near: unknown;
  distanceField: string;
  maxDistance?: number;
  minDistance?: number;
  spherical?: boolean;
  query?: Filter<Document>;
  distanceMultiplier?: number;
  includeLocs?: string;
  key?: string;
}

/** The arguments of `$bucket`. */
interface BucketSpec {
  groupBy: unknown;
  boundaries: unknown[];
  default?: unknown;
  output?: Record<string, unknown>;
}

/** The arguments of `$bucketAuto`. */
interface BucketAutoSpec {
  groupBy: unknown;
  buckets: number;
  output?: Record<string, unknown>;
  granularity?: string;
}

/** The rounding series `$bucketAuto` `granularity` names. */
const ROUNDING_GRANULARITIES = new Set([
  'R5',
  'R10',
  'R20',
  'R40',
  'R80',
  '1-2-5',
  'E6',
  'E12',
  'E24',
  'E48',
  'E96',
  'E192',
  'POWERSOF2',
]);

/** The fields `$fill` takes. */
const FILL_FIELDS = new Set(['partitionBy', 'partitionByFields', 'sortBy', 'output']);

/**
 * The expressions inside a window function that is not an accumulator: `$derivative` and
 * `$integral` read `input`, `$expMovingAvg` its `input`, `$shift` its `output` and `default`,
 * `$locf` and `$linearFill` the expression itself, and the covariances a pair of them. The
 * rank functions have none.
 */
function windowFunctionExpressions(name: string, argument: unknown): unknown[] {
  const field = (key: string): unknown[] =>
    isPlainObject(argument) && key in argument ? [argument[key]] : [];
  switch (name) {
    case '$derivative':
    case '$integral':
    case '$expMovingAvg':
      return field('input');
    case '$shift':
      return [...field('output'), ...field('default')];
    case '$locf':
    case '$linearFill':
      return [argument];
    case '$covariancePop':
    case '$covarianceSamp':
      return Array.isArray(argument) ? argument : [];
    default:
      return [];
  }
}

/** The arguments of `$fill`. */
interface FillSpec {
  sortBy?: SortSpec;
  partitionBy?: unknown;
  partitionByFields?: string[];
  output: Record<string, { value?: unknown; method?: string }>;
}

/** The arguments of `$setWindowFields`. */
interface WindowStageSpec {
  partitionBy?: unknown;
  sortBy?: SortSpec;
  output: Record<string, unknown>;
}

/** The arguments of `$lookup`. */
interface LookupSpec {
  from: string;
  localField?: string;
  foreignField?: string;
  let?: Record<string, unknown>;
  pipeline?: PipelineStage[];
  as: string;
}

/** The arguments of `$graphLookup`. */
interface GraphLookupSpec {
  from: string;
  startWith: unknown;
  connectFromField: string;
  connectToField: string;
  as: string;
  maxDepth?: number;
  depthField?: string;
  restrictSearchWithMatch?: Document;
}

/** The server's own text for a database name it refuses outright (NUL, too long). */
function databaseNameMessage(db: string): string {
  try {
    validateDatabaseName(db);
  } catch (err) {
    return (err as Error).message;
  }
  return `Invalid database name: '${db}'`;
}

/**
 * A copy of `doc` with `value` at the field path `path` (an `as` name). The path is walked
 * through own fields only, so `__proto__` and `constructor` are ordinary field names (MAN-60).
 */
function withFieldPath(doc: Document, path: string, value: unknown): Document {
  const out = cloneDocument(doc);
  setValueByPath(out, path, value);
  return out;
}

/**
 * AggregationCursor represents a cursor over aggregation pipeline results.
 */
/**
 * The first check the server makes of a pipeline, shared by `aggregate` and
 * pipeline-style updates: each stage is an object with exactly one field, and
 * that field names a stage. Returns the stage names.
 */
export function checkStageShapes(pipeline: readonly unknown[]): string[] {
  const names: string[] = [];
  for (const stage of pipeline) {
    const keys = isPlainObject(stage) ? Object.keys(stage) : [];
    if (keys.length !== 1) {
      throw stageError(
        'A pipeline stage specification object must contain exactly one field.',
        40323
      );
    }
    if (!KNOWN_STAGES.has(keys[0])) {
      throw stageError(`Unrecognized pipeline stage name: '${keys[0]}'`, 40324);
    }
    names.push(keys[0]);
  }
  return names;
}

/**
 * The placement rules a pipeline and a pipeline nested in a stage both follow, in stage
 * order: `$out` and `$merge` only last (40601; a nested pipeline refuses them outright, so
 * its caller passes `outLast: false`), `$documents` only first (40602), and `$geoNear`
 * leading once optimization has dropped empty `$match` stages (40603).
 */
function checkPlacement(
  pipeline: readonly unknown[],
  names: readonly string[],
  outMustBeLast: boolean
): void {
  names.forEach((name, i) => {
    if (outMustBeLast && (name === '$out' || name === '$merge') && i !== names.length - 1) {
      throw stageError(`${name} can only be the final stage in the pipeline`, 40601);
    }
    if (name === '$documents' && i !== 0) {
      throw stageError('$documents is only valid as the first stage in a pipeline', 40602);
    }
  });
  const geoNearAt = names.indexOf('$geoNear');
  const isEmptyMatch = (stage: unknown) =>
    isPlainObject(stage) && isPlainObject(stage.$match) && Object.keys(stage.$match).length === 0;
  if (geoNearAt > 0 && !pipeline.slice(0, geoNearAt).every(isEmptyMatch)) {
    throw stageError(
      '$geoNear was not the first stage in the pipeline after optimization. Is optimization disabled or inhibited?',
      40603
    );
  }
}

/** How many pipelines `prepareStages` has walked (the walk-once test reads it). */
let pipelineWalks = 0;

/** @internal The number of pipelines prepared so far, for the test that a sub-pipeline is walked once. */
export function pipelineWalkCount(): number {
  return pipelineWalks;
}

export class AggregationCursor<T extends Document = Document> {
  private readonly source: () => Promise<T[]>;
  private readonly pipeline: PipelineStage[];
  private readonly dbContext?: AggregationDbContext;
  /** True for $lookup/$unionWith/$facet sub-pipelines. */
  private readonly subPipeline: boolean;
  private pipelineNow?: Date;
  /** An update prints the whole input document in a `$replaceRoot` error; an aggregate prints what the expression reads. */
  private readonly wholeDocumentInErrors: boolean;

  constructor(
    source: () => Promise<T[]>,
    pipeline: PipelineStage[],
    dbContext?: AggregationDbContext,
    options?: { subPipeline?: boolean; wholeDocumentInErrors?: boolean }
  ) {
    this.source = source;
    this.pipeline = pipeline;
    this.dbContext = dbContext;
    this.subPipeline = options?.subPipeline ?? false;
    this.wholeDocumentInErrors = options?.wholeDocumentInErrors ?? false;
  }

  /**
   * Parse the stages of a command's pipeline as `aggregate` does before it runs anything,
   * without reading a document or running a stage. A pipeline-style update calls it with the
   * stages it allows (MAN-96): the same `prepareStages` walk, so there is no second grammar.
   * The caller has checked the stage shapes (`checkStageShapes`) already.
   */
  static prepareCommand(pipeline: readonly unknown[], dbContext: AggregationDbContext): void {
    new AggregationCursor(async () => [], pipeline as PipelineStage[], dbContext).prepare();
  }

  /** The aggregate command's namespace, for run-time error messages. */
  private get namespace(): string | undefined {
    return this.dbContext?.namespace;
  }

  /** A run-time failure, with the server's executor prefix. */
  private executorError(message: string, code: number, codeName?: string): MongoServerError {
    return executorError(this.namespace, message, code, codeName);
  }

  /**
   * Open a collection by name for a stage that reads or writes it. A name the
   * server refuses (a leading `.`, a NUL) raises the server's own message,
   * not one wrapped in the executor prefix, as it does on the server.
   */
  private openCollection(name: string, db?: string) {
    try {
      return this.dbContext!.getCollection(name, db);
    } catch (err) {
      throw err instanceof MongoServerError ? finalError(err) : err;
    }
  }

  /**
   * Open the target of `$out` / `$merge`. `db` is the stage's `db` field (the
   * aggregate's own database when absent). A database name the server refuses
   * is reported the way that stage reports it, before anything is written.
   */
  private openTarget(stage: '$out' | '$merge', db: string | undefined, coll: string) {
    if (db !== undefined) {
      const named = `${db}.${coll}`;
      switch (databaseNameProblem(db)) {
        case null:
          break;
        case 'nul':
        case 'length':
          throw stageError(databaseNameMessage(db), 73);
        case 'dot':
          throw stageError(
            stage === '$out'
              ? `Invalid $out target namespace, ${named}`
              : `'.' is an invalid character in a db name: ${db}`,
            73
          );
        case 'dollar':
          // `$` is only refused when the server creates the collection.
          throw this.executorError(`Invalid namespace: ${named}`, 73);
        default:
          throw stageError(
            stage === '$out'
              ? `Invalid $out target namespace, ${named}`
              : `Invalid $merge target namespace: '${named}'`,
            73
          );
      }
    }
    return this.openCollection(coll, db);
  }

  /** The database the aggregate runs in, for the text of namespace errors. */
  private databaseName(): string {
    const namespace = this.namespace ?? '';
    return namespace.slice(0, namespace.indexOf('.') === -1 ? undefined : namespace.indexOf('.'));
  }

  /** A cursor for a sub-pipeline ($lookup, $unionWith, $facet). */
  private subCursor(source: () => Promise<Document[]>, pipeline: PipelineStage[]) {
    return new AggregationCursor(source, pipeline, this.dbContext, { subPipeline: true });
  }

  /**
   * Validate the pipeline's shape before running it, as the server parses
   * the whole pipeline before executing any stage.
   */
  private validatePipeline(): void {
    const names = checkStageShapes(this.pipeline);

    const namespace = this.namespace;
    if (!this.subPipeline && namespace !== undefined && names.length > 0) {
      const databaseLevel = namespace.endsWith('.$cmd.aggregate');
      if (databaseLevel && names[0] !== '$documents') {
        throw stageError(
          `{aggregate: 1} is not valid for '${names[0]}'; a collection is required.`,
          73
        );
      }
      if (!databaseLevel && names[0] === '$documents') {
        throw stageError(
          "'$documents' can only be run with database or cluster-level aggregation {aggregate: 1}",
          73
        );
      }
    }

    checkPlacement(this.pipeline, names, true);
  }

  /**
   * Parse every stage of the command, and every pipeline nested in one, before any stage runs,
   * as the server does: a malformed argument, filter or expression is refused whether or not
   * a document reaches it (MAN-47). A sub-pipeline is not prepared again by its own cursor
   * (`subPipeline`): the outer walk prepared it once, and its `$lookup` `let` values are
   * substituted into it as data when it runs, which the walk must not read as expressions.
   */
  private prepare(): void {
    if (this.subPipeline) return;
    this.prepareStages(this.pipeline, EXPRESSION_SCOPE);
  }

  /**
   * Prepare the stages of one pipeline in order. `scope` is the variable names its expressions
   * may read. A failure takes the prefix of the stage it was raised in, so an error in a
   * nested stage carries that stage's, not the outer stage's (`wrapStageError` passes an
   * error that already carries its final message).
   */
  private prepareStages(pipeline: readonly PipelineStage[], scope: Scope): void {
    pipelineWalks++;
    for (const stage of pipeline) {
      const name = Object.keys(stage)[0];
      const spec = (stage as unknown as Record<string, unknown>)[name];
      try {
        this.prepareStage(name, spec, scope);
      } catch (err) {
        throw wrapStageError(err, name, this.namespace, spec);
      }
    }
  }

  /**
   * A pipeline nested in a stage (`$lookup`, `$facet`, `$unionWith`). The server reads the
   * whole of it before any of its stages' arguments: it is an array of objects, every stage is
   * a known one, and the placement rules hold; then each stage is prepared. `scope` is
   * inherited: a `$lookup` `let` name is visible in a `$facet` or `$unionWith` inside it.
   */
  private prepareNested(pipeline: unknown, scope: Scope): void {
    checkPipelineArray(pipeline);
    checkPlacement(pipeline, checkStageShapes(pipeline), false);
    this.prepareStages(pipeline as PipelineStage[], scope);
  }

  /**
   * Parse one stage's argument, without a document, with the same functions the stage calls
   * when it runs (`parseX`); the walk adds only the expressions and filters inside it, and the
   * nested pipelines. A stage not listed has no argument to parse (`$unset` of a path, ...).
   */
  private prepareStage(name: string, spec: unknown, scope: Scope): void {
    const walk = (expr: unknown) => prepareExpression(expr, scope);
    switch (name) {
      case '$match':
        try {
          prepareFilter(spec, 'query', scope);
        } catch (err) {
          // A filter is parsed before it runs: its errors never get the executor's prefix.
          throw err instanceof MongoServerError ? finalError(err) : err;
        }
        break;
      case '$project':
      case '$addFields':
      case '$set':
        prepareStageExpressions(name, spec, scope);
        if (name === '$project') this.parseProjectSpec(spec as Record<string, unknown>);
        break;
      case '$group':
        if (isPlainObject(spec)) parseGroupSpec(spec, walk);
        break;
      case '$sort':
        parseSortSpec(spec);
        break;
      case '$limit':
        this.parseLimit(spec);
        break;
      case '$skip':
        this.parseCountArgument('$skip', spec, 5107200);
        break;
      case '$count':
        this.parseCountField(spec);
        break;
      case '$unwind':
        this.parseUnwind(spec as string | UnwindOptions);
        break;
      case '$sample':
        this.parseSample(spec);
        break;
      case '$unset':
        this.parseUnset(spec);
        break;
      case '$replaceRoot':
        walk(parseReplaceRootSpec(spec));
        break;
      case '$replaceWith':
        walk(spec);
        break;
      case '$sortByCount':
        walk(parseSortByCountSpec(spec));
        break;
      case '$redact':
        // `$$DESCEND`, `$$PRUNE` and `$$KEEP` exist only in `$redact`.
        prepareExpression(spec, new Set([...scope, 'DESCEND', 'PRUNE', 'KEEP']));
        break;
      case '$bucket':
        this.parseBucket(spec as BucketSpec, walk);
        break;
      case '$bucketAuto':
        this.parseBucketAuto(spec as BucketAutoSpec, walk);
        break;
      case '$densify':
        parseDensify(spec as DensifySpec);
        break;
      case '$fill':
        this.parseFill(spec as FillSpec, scope);
        break;
      case '$setWindowFields':
        this.parseWindowStage(spec as WindowStageSpec, scope);
        break;
      case '$lookup': {
        const inner = this.parseLookup(spec as LookupSpec, scope);
        if (inner.pipeline !== undefined) this.prepareNested(inner.pipeline, inner.scope);
        break;
      }
      case '$facet':
        for (const pipeline of Object.values(this.parseFacet(spec))) {
          this.prepareNested(pipeline, scope);
        }
        break;
      case '$unionWith': {
        const { pipeline } = this.parseUnionWith(spec);
        if (pipeline !== undefined) this.prepareNested(pipeline, scope);
        break;
      }
      case '$graphLookup':
        this.parseGraphLookup(spec as GraphLookupSpec, scope);
        break;
      case '$geoNear':
        this.parseGeoNear(spec as GeoNearSpec, scope);
        break;
      case '$merge':
        this.parseMergeLet(spec as MergeSpec, scope);
        break;
      case '$out':
        this.parseOut(spec);
        break;
      case '$documents':
        try {
          walk(spec);
        } catch (err) {
          if (!(err instanceof MongoServerError)) throw err;
          throw stageError(
            `Invalid $documents :: caused by :: ${err.message}`,
            err.code,
            err.codeName
          );
        }
        break;
    }
  }

  /**
   * Get system variables for a document.
   * Uses shared $$NOW date for consistency across pipeline.
   */
  private getSystemVars(doc: Document): ReturnType<typeof createSystemVars> {
    return createSystemVars(doc, this.pipelineNow);
  }

  async toArray(): Promise<Document[]> {
    // Set shared $$NOW for this pipeline execution
    this.pipelineNow = new Date();

    this.validatePipeline();
    this.prepare();

    // $merge can only be the last stage. The server checks its target before any
    // stage runs, so an upstream failure comes after a missing unique index.
    const lastStage = this.pipeline[this.pipeline.length - 1] as unknown;
    if (!this.subPipeline && isPlainObject(lastStage) && isPlainObject(lastStage.$merge)) {
      await this.resolveMerge(lastStage.$merge as unknown as MergeSpec);
    }

    let documents: Document[];
    let start = 0;

    // $documents (always the first stage) replaces the source
    const firstStage = this.pipeline[0] as unknown as Record<string, unknown> | undefined;
    if (firstStage && '$documents' in firstStage) {
      try {
        documents = this.execDocuments(firstStage.$documents);
      } catch (err) {
        throw wrapStageError(err, '$documents', this.namespace);
      }
      start = 1;
    } else {
      documents = await this.source();
    }

    for (let i = start; i < this.pipeline.length; i++) {
      documents = await this.executeStage(this.pipeline[i], documents);
    }

    return documents;
  }

  private async executeStage(stage: PipelineStage, docs: Document[]): Promise<Document[]> {
    const stageKey = Object.keys(stage)[0];
    const stageValue = (stage as unknown as Record<string, unknown>)[stageKey];
    try {
      return await this.runStage(stageKey, stageValue, docs);
    } catch (err) {
      throw wrapStageError(err, stageKey, this.namespace, stageValue);
    }
  }

  private async runStage(
    stageKey: string,
    stageValue: unknown,
    docs: Document[]
  ): Promise<Document[]> {
    switch (stageKey) {
      case '$match':
        return this.execMatch(stageValue as Filter<Document>, docs);
      case '$project':
        return this.execProject(
          stageValue as Record<string, 0 | 1 | string | ProjectExpression>,
          docs
        );
      case '$sort':
        parseSortSpec(stageValue);
        return this.execSort(stageValue as SortSpec, docs);
      case '$limit':
        return this.execLimit(stageValue as number, docs);
      case '$skip':
        return this.execSkip(stageValue as number, docs);
      case '$count':
        return this.execCount(stageValue as string, docs);
      case '$unwind':
        return this.execUnwind(stageValue as string | UnwindOptions, docs);
      case '$group':
        return this.execGroup(stageValue as { _id: unknown; [key: string]: unknown }, docs);
      case '$lookup':
        return this.execLookup(stageValue as LookupSpec, docs);
      case '$addFields':
      case '$set':
        return this.execAddFields(stageValue as Record<string, unknown>, docs);
      case '$replaceRoot':
        return this.execReplaceRoot(parseReplaceRootSpec(stageValue), docs, "'newRoot' expression");
      case '$replaceWith':
        // $replaceWith is an alias for $replaceRoot with simpler syntax
        return this.execReplaceRoot(stageValue, docs, "'replacement document'");
      case '$unset':
        return this.execUnset(stageValue, docs);
      case '$redact':
        return this.execRedact(stageValue, docs);
      case '$graphLookup':
        return this.execGraphLookup(stageValue as GraphLookupSpec, docs);
      case '$densify':
        return this.execDensify(
          stageValue as {
            field: string;
            range: {
              step: number;
              unit?: string;
              bounds?: [unknown, unknown] | 'full' | 'partition';
            };
            partitionByFields?: string[];
          },
          docs
        );
      case '$fill':
        return this.execFill(stageValue as FillSpec, docs);
      case '$setWindowFields':
        return this.execSetWindowFields(stageValue as WindowStageSpec, docs);
      case '$out':
        return this.execOut(stageValue, docs);
      case '$merge':
        return this.execMerge(stageValue as MergeSpec, docs);
      case '$sortByCount':
        return this.execSortByCount(parseSortByCountSpec(stageValue), docs);
      case '$sample':
        return this.execSample(stageValue, docs);
      case '$facet':
        return this.execFacet(stageValue, docs);
      case '$bucket':
        return this.execBucket(stageValue as BucketSpec, docs);
      case '$bucketAuto':
        return this.execBucketAuto(stageValue as BucketAutoSpec, docs);
      case '$unionWith':
        return this.execUnionWith(stageValue, docs);
      case '$geoNear':
        return this.execGeoNear(stageValue as GeoNearSpec, docs);
      default:
        throw stageError(`Unrecognized pipeline stage name: '${stageKey}'`, 40324);
    }
  }

  private execMatch(filter: Filter<Document>, docs: Document[]): Document[] {
    return docs.filter((doc) => matchesFilter(doc, filter));
  }

  private execProject(
    projection: Record<string, 0 | 1 | string | ProjectExpression | unknown>,
    docs: Document[]
  ): Document[] {
    const { spec, isExclusionMode } = this.parseProjectSpec(projection);
    return docs.map((doc) => this.projectDocument(doc, spec, isExclusionMode));
  }

  /**
   * The checks the server makes of a `$project` specification when it parses the command:
   * not empty (51272), and one mode throughout (31252-31254, 31310). `execProject` calls it
   * when the stage runs and `prepareStage` at the command (MAN-96: an update pipeline no
   * longer runs its stages on an empty input to reach it), so it is one definition.
   */
  private parseProjectSpec(projection: Record<string, unknown>): {
    spec: Record<string, unknown>;
    isExclusionMode: boolean;
  } {
    const invalid = (message: string, code: number) =>
      stageError(`Invalid $project :: caused by :: ${message}`, code);

    const keys = Object.keys(projection);
    if (keys.length === 0) {
      throw invalid('projection specification must have at least one field', 51272);
    }

    // Booleans and non-zero numbers are inclusion/exclusion flags
    const spec: Record<string, unknown> = {};
    for (const key of keys) {
      const value = projection[key];
      setOwn(
        spec,
        key,
        typeof value === 'boolean'
          ? value
            ? 1
            : 0
          : typeof value === 'number'
            ? value === 0
              ? 0
              : 1
            : value
      );
    }

    // The first field decides the projection's mode, as on the server
    let mode: 'inclusion' | 'exclusion' | undefined;
    for (const key of keys) {
      if (key === '_id') continue;
      const value = spec[key];
      if (value === 0) {
        if (mode === 'inclusion') {
          throw invalid(`Cannot do exclusion on field ${key} in inclusion projection`, 31254);
        }
        mode = 'exclusion';
      } else if (value === 1) {
        if (mode === 'exclusion') {
          throw invalid(`Cannot do inclusion on field ${key} in exclusion projection`, 31253);
        }
        mode = 'inclusion';
      } else if (isPlainObject(value)) {
        if (mode === 'exclusion') {
          throw invalid('Cannot use expression other than $meta in exclusion projection', 31252);
        }
        this.checkProjectionExpression(value);
        mode = 'inclusion';
      } else {
        if (mode === 'exclusion') {
          throw invalid(
            `Cannot use an expression ${key}: ${formatBson(value)} in an exclusion projection`,
            31310
          );
        }
        mode = 'inclusion';
      }
    }

    const isExclusionMode = mode === 'exclusion' || (mode === undefined && spec._id === 0);
    return { spec, isExclusionMode };
  }

  /** An operator named directly as a projection field must exist. */
  private checkProjectionExpression(value: Record<string, unknown>): void {
    const first = Object.keys(value)[0];
    if (first?.startsWith('$')) {
      if (first !== '$literal' && !(first in operators)) {
        throw unknownProjectionExpressionError(first);
      }
      return;
    }
    for (const nested of Object.values(value)) {
      if (isPlainObject(nested)) this.checkProjectionExpression(nested);
    }
  }

  /**
   * $redact - field-level access control with recursive traversal.
   */
  private execRedact(expr: unknown, docs: Document[]): Document[] {
    const results: Document[] = [];

    for (const doc of docs) {
      const result = traverseDocument(doc, (subdoc) => {
        // Evaluate expression at this document level
        const systemVars = this.getSystemVars(subdoc);
        const action = evaluateExpression(expr, subdoc, systemVars);

        // Validate result
        if (action === REDACT_DESCEND) {
          return 'descend';
        } else if (action === REDACT_PRUNE) {
          return 'prune';
        } else if (action === REDACT_KEEP) {
          return 'keep';
        } else {
          throw this.executorError(
            `$redact's expression should not return anything aside from the variables $$KEEP, $$DESCEND, and $$PRUNE, but returned ${formatValue(action)}`,
            17053
          );
        }
      });

      if (result !== null) {
        results.push(result);
      }
    }

    return results;
  }

  /**
   * $documents - injects literal documents into the pipeline.
   * Must be the first stage.
   */
  private execDocuments(spec: unknown): Document[] {
    // Evaluate expression to get array of documents
    // Use empty doc and system vars since there's no input document
    const systemVars = createSystemVars({}, this.pipelineNow);
    const result = evaluateExpression(spec, {}, systemVars);

    if (!Array.isArray(result)) {
      throw this.executorError('an array is expected', 5858203);
    }

    // Validate all elements are objects
    for (const item of result) {
      if (!isPlainObject(item)) {
        throw this.executorError(
          `elements within the array passed to $documents must evaluate to an object, but resulting value was: ${formatValue(item)}. Type of resulting value: '${typeName(item)}'. Input document: {_tempDocumentsField: ${formatValue(item)}}`,
          40228
        );
      }
    }

    return result as Document[];
  }

  /**
   * $unset - removes specified fields from documents.
   * Alias for $project with field exclusion.
   */
  /** The field paths `$unset` removes: a string or a non-empty array of strings. */
  private parseUnset(spec: unknown): string[] {
    let fields: string[];

    if (typeof spec === 'string') {
      fields = [spec];
    } else if (Array.isArray(spec)) {
      if (spec.length === 0) {
        throw stageError(
          '$unset specification must be a string or an array with at least one field',
          31119
        );
      }
      if (spec.some((f) => typeof f !== 'string')) {
        throw stageError(
          '$unset specification must be a string or an array containing only string values',
          31120
        );
      }
      fields = spec as string[];
    } else {
      throw stageError('$unset specification must be a string or an array', 31002);
    }

    // The server runs the paths through `$project`, so a bad one carries its prefix.
    for (const field of fields) {
      try {
        checkFieldName(field);
      } catch (err) {
        if (!(err instanceof MongoServerError)) throw err;
        throw stageError(`Invalid $unset :: caused by :: ${err.message}`, err.code, err.codeName);
      }
    }
    return fields;
  }

  private execUnset(spec: unknown, docs: Document[]): Document[] {
    const fields = this.parseUnset(spec);

    // Convert to $project exclusion format
    const projection: Record<string, 0> = {};
    for (const field of fields) {
      setOwn(projection, field, 0);
    }

    // Delegate to project
    return this.execProject(projection, docs);
  }

  private isLiteralExpression(value: unknown): value is ProjectExpression {
    return (
      value !== null && typeof value === 'object' && !Array.isArray(value) && '$literal' in value
    );
  }

  private projectDocument(
    doc: Document,
    projection: Record<string, unknown>,
    isExclusionMode: boolean
  ): Document {
    const keys = Object.keys(projection);

    if (isExclusionMode) {
      const result = cloneDocument(doc);
      for (const key of keys) {
        if (projection[key] === 0) {
          // Own fields only: `__proto__.hasOwnProperty` must not reach the built-in (MAN-60).
          deleteValueByPath(result, key);
        }
      }
      return result;
    }

    const result: Document = {};

    if (projection._id !== 0) {
      result._id = doc._id;
    }

    const nonIdKeys = keys.filter((k) => k !== '_id');
    for (const key of nonIdKeys) {
      const value = projection[key];

      if (value === 1) {
        const fieldValue = getValueByPath(doc, key);
        if (fieldValue !== undefined) {
          setValueByPath(result, key, fieldValue);
        }
      } else if (typeof value === 'string' && value.startsWith('$')) {
        // Field or variable reference ('$a.b', '$$ROOT', '$$NOW'). It goes through
        // evaluateExpression like every other expression, so there is one field-path rule (MAN-76).
        const evaluated = evaluateExpression(value, doc, this.getSystemVars(doc));
        if (evaluated !== undefined) {
          setValueByPath(result, key, evaluated);
        }
      } else if (this.isLiteralExpression(value)) {
        setValueByPath(result, key, value.$literal);
      } else if (typeof value === 'object' && value !== null) {
        const evaluated = evaluateExpression(value, doc, this.getSystemVars(doc));
        // An expression that evaluates to missing leaves the field out, as '$field' does above.
        if (evaluated !== undefined) {
          setValueByPath(result, key, evaluated);
        }
      }
    }

    return result;
  }

  private execSort(sortSpec: SortSpec, docs: Document[]): Document[] {
    const sortFields = Object.entries(sortSpec) as [string, 1 | -1][];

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

  /** Parse the non-negative 64-bit integer argument of $limit or $skip. */
  private parseCountArgument(stage: '$limit' | '$skip', value: unknown, code: number): number {
    const fail = (reason: string) =>
      stageError(
        `invalid argument to ${stage} stage: ${reason}: ${stage}: ${formatBson(value)}`,
        code
      );
    if (typeof value !== 'number') throw fail('Expected a number in');
    if (Number.isFinite(value) && !Number.isInteger(value)) throw fail('Expected an integer');
    if (!Number.isFinite(value) || Math.abs(value) >= 2 ** 63) {
      throw fail('Cannot represent as a 64-bit integer');
    }
    if (value < 0) throw fail('Expected a non-negative number in');
    return value;
  }

  private parseLimit(limit: unknown): number {
    const n = this.parseCountArgument('$limit', limit, 5107201);
    if (n === 0) {
      throw stageError('the limit must be positive', 15958);
    }
    return n;
  }

  private execLimit(limit: unknown, docs: Document[]): Document[] {
    return docs.slice(0, this.parseLimit(limit));
  }

  private execSkip(skip: unknown, docs: Document[]): Document[] {
    return docs.slice(this.parseCountArgument('$skip', skip, 5107200));
  }

  /** The name `$count` writes its total to. */
  private parseCountField(fieldName: unknown): string {
    if (typeof fieldName !== 'string') {
      throw stageError('the count field must be a non-empty string', 40156);
    }
    if (fieldName === '') {
      throw stageError('the count field must be a non-empty string', 40157);
    }
    if (fieldName.startsWith('$')) {
      throw stageError('the count field cannot be a $-prefixed path', 40158);
    }
    if (fieldName.includes('.')) {
      throw stageError("the count field cannot contain '.'", 40160);
    }
    if (fieldName.includes('\0')) {
      throw stageError('the count field cannot contain a null byte', 40159);
    }
    return fieldName;
  }

  private execCount(spec: unknown, docs: Document[]): Document[] {
    const fieldName = this.parseCountField(spec);
    if (docs.length === 0) {
      return [];
    }

    return [{ [fieldName]: docs.length }];
  }

  /** The path, and the two options, of an `$unwind` argument. */
  private parseUnwind(unwind: string | UnwindOptions): {
    fieldPath: string;
    preserveNullAndEmpty: boolean;
    includeArrayIndex: string | undefined;
  } {
    let path: string | undefined;
    let preserveNullAndEmpty = false;
    let includeArrayIndex: string | undefined;

    if (typeof unwind === 'string') {
      path = unwind;
    } else if (isPlainObject(unwind)) {
      for (const [key, value] of Object.entries(unwind)) {
        if (key === 'path') {
          if (typeof value !== 'string') {
            throw stageError(
              `expected a string as the path for $unwind stage, got ${typeName(value)}`,
              28808
            );
          }
          path = value;
        } else if (key === 'preserveNullAndEmptyArrays') {
          if (typeof value !== 'boolean') {
            throw stageError(
              `expected a boolean for the preserveNullAndEmptyArrays option to $unwind stage, got ${typeName(value)}`,
              28809
            );
          }
          preserveNullAndEmpty = value;
        } else if (key === 'includeArrayIndex') {
          if (typeof value !== 'string' || value === '') {
            throw stageError(
              `expected a non-empty string for the includeArrayIndex  option to $unwind stage, got ${typeName(value)}`,
              28810
            );
          }
          if (value.startsWith('$')) {
            throw stageError(
              `includeArrayIndex option to $unwind stage should not be prefixed with a '$': ${value}`,
              28822
            );
          }
          includeArrayIndex = value;
        } else {
          throw stageError(`unrecognized option to $unwind stage: ${key}`, 28811);
        }
      }
    } else {
      throw stageError(
        `expected either a string or an object as specification for $unwind stage, got ${typeName(unwind)}`,
        15981
      );
    }

    if (!path) {
      throw stageError('no path specified to $unwind stage', 28812);
    }
    if (!path.startsWith('$')) {
      throw stageError(
        `path option to $unwind stage should be prefixed with a '$': ${path}`,
        28818
      );
    }
    if (path === '$') {
      throw stageError(EMPTY_FIELD_PATH, 40352);
    }

    return { fieldPath: path.slice(1), preserveNullAndEmpty, includeArrayIndex };
  }

  private execUnwind(unwind: string | UnwindOptions, docs: Document[]): Document[] {
    const { fieldPath, preserveNullAndEmpty, includeArrayIndex } = this.parseUnwind(unwind);
    const result: Document[] = [];

    for (const doc of docs) {
      const value = getValueByPath(doc, fieldPath);

      if (value === undefined || value === null) {
        if (preserveNullAndEmpty) {
          const newDoc = cloneDocument(doc);
          if (includeArrayIndex) {
            setOwn(newDoc, includeArrayIndex, null);
          }
          result.push(newDoc);
        }
        continue;
      }

      if (!Array.isArray(value)) {
        const newDoc = cloneDocument(doc);
        if (includeArrayIndex) {
          setOwn(newDoc, includeArrayIndex, 0);
        }
        result.push(newDoc);
        continue;
      }

      if (value.length === 0) {
        if (preserveNullAndEmpty) {
          const newDoc = cloneDocument(doc);
          if (fieldPath.includes('.')) {
            setValueByPath(newDoc, fieldPath, null);
          } else {
            deleteValueByPath(newDoc, fieldPath);
          }
          if (includeArrayIndex) {
            setOwn(newDoc, includeArrayIndex, null);
          }
          result.push(newDoc);
        }
        continue;
      }

      for (let i = 0; i < value.length; i++) {
        const newDoc = cloneDocument(doc);
        setValueByPath(newDoc, fieldPath, value[i]);
        if (includeArrayIndex) {
          setOwn(newDoc, includeArrayIndex, i);
        }
        result.push(newDoc);
      }
    }

    return result;
  }

  private execGroup(
    groupSpec: { _id: unknown; [key: string]: unknown },
    docs: Document[]
  ): Document[] {
    // The command parsed the spec already (`prepareStages`); this parse is the same
    // function, and is what a nested pipeline gets, so the shape and accumulator errors are
    // raised before any document is read. An accumulator is parsed once and built per group.
    const accumulatorFields = parseGroupSpec(groupSpec);

    const groups = new Map<string, { _id: unknown; accumulators: Map<string, Accumulator> }>();

    for (const doc of docs) {
      // A key that evaluates to missing groups under null, as on the server.
      const groupId = evaluateExpression(groupSpec._id, doc, this.getSystemVars(doc)) ?? null;
      const groupKey = valueKey(groupId);

      if (!groups.has(groupKey)) {
        groups.set(groupKey, { _id: groupId, accumulators: buildAccumulators(accumulatorFields) });
      }

      const group = groups.get(groupKey)!;

      for (const [, accumulator] of group.accumulators) {
        accumulator.accumulate(doc, this.getSystemVars(doc));
      }
    }

    return Array.from(groups.values()).map((group) => {
      const result: Document = { _id: group._id };
      for (const [field, accumulator] of group.accumulators) {
        setOwn(result, field, accumulator.getResult());
      }
      return result;
    });
  }

  /**
   * Parse a `$lookup` argument, without a document, in the server's order. Returns the nested
   * pipeline and the scope it reads: `scope` (the stage's own) plus the `let` names. Given a
   * `scope`, it also walks the `let` values in it, as the command's preparation does.
   */
  private parseLookup(lookupSpec: LookupSpec, scope?: Scope): { pipeline: unknown; scope: Scope } {
    if (!isPlainObject(lookupSpec)) {
      throw stageError(
        `the $lookup stage specification must be an object, but found ${typeName(lookupSpec)}`,
        9
      );
    }
    // The server reads `from` first: an empty name is refused before anything else.
    if (lookupSpec.from === '') {
      throw stageError(`invalid $lookup namespace: ${this.databaseName()}`, 73);
    }
    for (const key of Object.keys(lookupSpec)) {
      if (!LOOKUP_FIELDS.has(key)) {
        throw stageError(
          `BSON field '$lookup.${key}' is an unknown field.`,
          40415,
          'IDLUnknownField'
        );
      }
    }
    if (lookupSpec.let !== undefined && !isPlainObject(lookupSpec.let)) {
      throw stageError(
        `BSON field '$lookup.let' is the wrong type '${typeName(lookupSpec.let)}', expected type 'object'`,
        14
      );
    }
    if (lookupSpec.pipeline !== undefined) checkPipelineArray(lookupSpec.pipeline);
    if (lookupSpec.from === undefined) {
      if (lookupSpec.pipeline === undefined) {
        throw stageError("must specify 'pipeline' when 'from' is empty", 9);
      }
      if (stageName(lookupSpec.pipeline[0]) !== '$documents') {
        throw stageError(
          '$lookup stage without explicit collection must have a pipeline with $documents as first stage',
          9
        );
      }
    } else if (typeof lookupSpec.from !== 'string') {
      throw stageError(
        `$lookup 'from' field must be a string, but found ${typeName(lookupSpec.from)}`,
        9
      );
    }
    if (lookupSpec.as === undefined) {
      throw stageError(
        "BSON field '$lookup.as' is missing but a required field",
        40414,
        'IDLFailedToParse'
      );
    }
    if (lookupSpec.as === '') {
      throw stageError(EMPTY_FIELD_PATH, 40352);
    }

    // The pipeline form has a pipeline; the simple form has localField and foreignField
    const isPipelineForm = lookupSpec.pipeline !== undefined;
    const hasLocalField = !!lookupSpec.localField;
    const hasForeignField = !!lookupSpec.foreignField;
    if (hasLocalField !== hasForeignField || (!hasLocalField && !isPipelineForm)) {
      throw stageError(
        "$lookup requires both or neither of 'localField' and 'foreignField' to be specified",
        9
      );
    }
    for (const stage of lookupSpec.pipeline ?? []) {
      const name = stageName(stage);
      if (name === '$out' || name === '$merge') {
        throw stageError(`${name} is not allowed within a $lookup's sub-pipeline`, 51047);
      }
    }

    // `let` binds names for the pipeline; its values are expressions of the outer stage.
    let inner: Scope = scope ?? EXPRESSION_SCOPE;
    if (lookupSpec.let !== undefined) {
      const names = Object.keys(lookupSpec.let);
      for (const name of names) checkVariableName(name, 'write');
      if (scope) for (const value of Object.values(lookupSpec.let)) prepareExpression(value, scope);
      inner = new Set([...inner, ...names]);
    }
    return { pipeline: lookupSpec.pipeline, scope: inner };
  }

  private async execLookup(lookupSpec: LookupSpec, docs: Document[]): Promise<Document[]> {
    this.parseLookup(lookupSpec);
    const isPipelineForm = lookupSpec.pipeline !== undefined;

    if (!this.dbContext) {
      throw new Error('$lookup requires database context');
    }

    if (!isPipelineForm) {
      const foreignCollection = this.openCollection(lookupSpec.from);
      const foreignDocs = await foreignCollection.find({}).toArray();

      return docs.map((doc) => {
        const localValue = getValueByPath(doc, lookupSpec.localField!);

        const matches = foreignDocs.filter((foreignDoc) => {
          const foreignValue = getValueByPath(foreignDoc, lookupSpec.foreignField!);
          return valuesEqual(localValue, foreignValue);
        });

        return withFieldPath(doc, lookupSpec.as, matches);
      });
    }

    // Pipeline form - execute pipeline for each input document
    const letVars = lookupSpec.let || {};
    const pipeline = lookupSpec.pipeline || [];

    const results: Document[] = [];
    // Without 'from' the sub-pipeline starts with $documents
    const foreignDocs =
      lookupSpec.from === undefined
        ? []
        : await this.openCollection(lookupSpec.from).find({}).toArray();

    for (const doc of docs) {
      // Evaluate let variables in the context of the current document
      const resolvedLetVars: Record<string, unknown> = {};
      for (const [varName, varExpr] of Object.entries(letVars)) {
        setOwn(resolvedLetVars, varName, evaluateExpression(varExpr, doc, this.getSystemVars(doc)));
      }

      // Substitute $$varName references in the pipeline with actual values
      const substitutedPipeline = this.substituteLetVars(
        pipeline,
        resolvedLetVars
      ) as PipelineStage[];

      // Execute the pipeline on foreign documents
      const pipelineCursor = this.subCursor(
        async () => [...foreignDocs], // Clone to prevent mutation
        substitutedPipeline
      );

      const matches = await pipelineCursor.toArray();

      results.push(withFieldPath(doc, lookupSpec.as, matches));
    }

    return results;
  }

  /**
   * MongoDB system variables that should not be substituted.
   */
  private static readonly SYSTEM_VARIABLES = new Set([
    'ROOT',
    'CURRENT',
    'NOW',
    'CLUSTER_TIME',
    'DESCEND',
    'PRUNE',
    'KEEP',
    'REMOVE',
  ]);

  /**
   * Recursively substitute $$varName references with actual values.
   * Supports dotted paths like $$varName.field.subfield.
   */
  private substituteLetVars(obj: unknown, vars: Record<string, unknown>): unknown {
    if (obj === null || obj === undefined) {
      return obj;
    }

    if (typeof obj === 'string') {
      // Check for $$varName reference
      if (obj.startsWith('$$')) {
        const fullPath = obj.slice(2); // Remove $$
        const dotIndex = fullPath.indexOf('.');
        const varName = dotIndex === -1 ? fullPath : fullPath.slice(0, dotIndex);

        // Don't substitute system variables
        if (AggregationCursor.SYSTEM_VARIABLES.has(varName)) {
          return obj;
        }

        if (varName in vars) {
          const value = vars[varName];
          // A `let` value is data from the outer document, substituted as a constant: it is
          // never parsed, so the tripwire must not take an array or object in it for an expression.
          // If there's a dotted path, resolve it
          if (dotIndex !== -1) {
            const remainingPath = fullPath.slice(dotIndex + 1);
            const resolved = resolveFieldPath(value, remainingPath);
            markPreparedDeep(resolved);
            return resolved;
          }
          markPreparedDeep(value);
          return value;
        }
      }
      return obj;
    }

    // The copy is as prepared as its source: the pipeline was walked once, with the `let`
    // names in scope, and substituting a value for a name changes no operator or argument form.
    if (Array.isArray(obj)) {
      const copy = obj.map((item) => this.substituteLetVars(item, vars));
      carryPrepared(obj, copy);
      return copy;
    }

    if (typeof obj === 'object') {
      const result: Record<string, unknown> = {};
      for (const [key, value] of Object.entries(obj)) {
        setOwn(result, key, this.substituteLetVars(value, vars));
      }
      carryPrepared(obj, result);
      return result;
    }

    return obj;
  }

  /**
   * $graphLookup - recursive lookup for graph traversal.
   */
  /**
   * Parse a `$graphLookup` argument, without a document, in key order as the server does.
   * Given a `scope`, it also walks `startWith` and parses `restrictSearchWithMatch` where it
   * finds them (an error in the filter carries the option's name).
   */
  private parseGraphLookup(spec: GraphLookupSpec, scope?: Scope): void {
    if (spec.from === '') {
      throw stageError(`invalid $graphLookup namespace: ${this.databaseName()}`, 73);
    }
    for (const [key, value] of Object.entries(spec)) {
      if (!GRAPH_LOOKUP_FIELDS.has(key)) {
        throw stageError(`Unknown argument to $graphLookup: ${key}`, 40104);
      }
      if (key === 'maxDepth') {
        if (typeof value !== 'number') {
          throw stageError(`maxDepth must be numeric, found type: ${typeName(value)}`, 40100);
        }
        if (value < 0) {
          throw stageError(
            `maxDepth requires a nonnegative argument, found: ${formatBson(value)}`,
            40101
          );
        }
        if (!Number.isInteger(value)) {
          throw stageError(
            `maxDepth could not be represented as a long long: ${Math.trunc(value)}`,
            40102
          );
        }
      }
      if (key === 'restrictSearchWithMatch') {
        if (!isPlainObject(value)) {
          throw stageError(
            `restrictSearchWithMatch must be an object, found ${typeName(value)}`,
            40185
          );
        }
        if (scope) this.prepareRestrictSearch(value, scope);
      }
      if (key === 'startWith' && scope) prepareExpression(value, scope);
      if (
        (key === 'connectFromField' || key === 'connectToField' || key === 'depthField') &&
        typeof value !== 'string'
      ) {
        throw stageError(
          `expected string as argument for ${key}, found: ${typeName(value)}`,
          40103
        );
      }
      if (key === 'as' && typeof value === 'string' && value !== '') checkFieldName(value);
      if (key === 'depthField') checkFieldName(value as string);
    }
    if (spec.from === undefined) {
      throw stageError(
        `missing 'from' option to $graphLookup stage specification: ${formatBson(spec)}`,
        9
      );
    }
    if (
      !spec.as ||
      spec.startWith === undefined ||
      !spec.connectFromField ||
      !spec.connectToField
    ) {
      throw stageError(
        "$graphLookup requires 'from', 'as', 'startWith', 'connectFromField', and 'connectToField' to be specified.",
        40105
      );
    }
  }

  /** `restrictSearchWithMatch` is a filter that may not scan: parsed as `listCollections` is. */
  private prepareRestrictSearch(filter: Document, scope: Scope): void {
    try {
      prepareFilter(filter, 'listCollections', scope);
    } catch (err) {
      if (!(err instanceof MongoServerError)) throw err;
      throw stageError(
        `Failed to parse 'restrictSearchWithMatch' option to $graphLookup :: caused by :: ${err.message}`,
        err.code,
        err.codeName
      );
    }
  }

  private async execGraphLookup(spec: GraphLookupSpec, docs: Document[]): Promise<Document[]> {
    this.parseGraphLookup(spec);

    if (!this.dbContext) {
      throw new Error('$graphLookup requires database context');
    }

    // Get all documents from the target collection
    const foreignCollection = this.openCollection(spec.from);
    let foreignDocs = await foreignCollection.find({}).toArray();

    // Apply restrictSearchWithMatch filter if specified
    if (spec.restrictSearchWithMatch) {
      foreignDocs = foreignDocs.filter((doc) =>
        matchesFilter(doc, spec.restrictSearchWithMatch as Filter<Document>)
      );
    }

    const results: Document[] = [];

    for (const doc of docs) {
      // Evaluate startWith expression
      const startValue = evaluateExpression(spec.startWith, doc, this.getSystemVars(doc));

      // Handle null/missing startWith - return empty array
      if (startValue === null || startValue === undefined) {
        results.push(withFieldPath(doc, spec.as, []));
        continue;
      }

      // Initialize search values (handle array startWith)
      const initialValues = Array.isArray(startValue) ? startValue : [startValue];

      // BFS traversal
      const found: Array<Document & { __depth?: number }> = [];
      let currentValues = initialValues;
      let depth = 0;

      while (currentValues.length > 0) {
        // Check max depth
        if (spec.maxDepth !== undefined && depth > spec.maxDepth) {
          break;
        }

        const nextValues: unknown[] = [];

        for (const searchValue of currentValues) {
          // Find matching documents
          const matches = foreignDocs.filter((foreignDoc) => {
            const connectToValue = getValueByPath(foreignDoc, spec.connectToField);
            if (Array.isArray(connectToValue)) {
              return connectToValue.some((v) => valuesEqual(v, searchValue));
            }
            return valuesEqual(connectToValue, searchValue);
          });

          for (const match of matches) {
            // Add to found results
            const resultDoc: Document = { ...match };
            if (spec.depthField) {
              setValueByPath(resultDoc, spec.depthField, depth);
            }
            found.push(resultDoc);

            // Extract values for next iteration
            const fromValue = getValueByPath(match, spec.connectFromField);
            if (fromValue !== null && fromValue !== undefined) {
              if (Array.isArray(fromValue)) {
                nextValues.push(...fromValue);
              } else {
                nextValues.push(fromValue);
              }
            }
          }
        }

        currentValues = nextValues;
        depth++;
      }

      results.push(withFieldPath(doc, spec.as, found));
    }

    return results;
  }

  /**
   * $densify - the originals and a generated grid, merged by value (see densify.ts).
   */
  private execDensify(spec: DensifySpec, docs: Document[]): Document[] {
    return densify(spec, docs, this.namespace);
  }

  /**
   * $fill - fills null/missing values with various strategies.
   */
  /**
   * Parse a `$fill` argument, without a document, in the server's order: unknown fields, then
   * the argument's types, then `partitionBy`, then each output's value, which the server
   * reads as an `$addFields` (so its errors carry that stage's prefix). Given a `scope`, it also
   * walks the expressions.
   */
  private parseFill(spec: FillSpec, scope?: Scope): void {
    if (isPlainObject(spec)) {
      for (const key of Object.keys(spec)) {
        if (!FILL_FIELDS.has(key)) {
          throw stageError(
            `BSON field '$fill.${key}' is an unknown field.`,
            40415,
            'IDLUnknownField'
          );
        }
      }
    }
    if (spec.output === undefined) {
      throw stageError(
        "BSON field '$fill.output' is missing but a required field",
        40414,
        'IDLFailedToParse'
      );
    }
    if (!isPlainObject(spec.output)) {
      throw stageError(
        `BSON field '$fill.output' is the wrong type '${typeName(spec.output)}', expected type 'object'`,
        14
      );
    }
    if (
      spec.partitionBy !== undefined &&
      typeof spec.partitionBy !== 'string' &&
      !isPlainObject(spec.partitionBy)
    ) {
      throw stageError(
        `BSON field '$fill.partitionBy' is the wrong type '${typeName(spec.partitionBy)}', expected types '[object, string]'`,
        14
      );
    }
    if (spec.partitionBy !== undefined && spec.partitionByFields !== undefined) {
      throw stageError(
        "Maximum one of 'partitionBy' and 'partitionByFields can be specified in '$fill'",
        6050204
      );
    }
    checkPartitionByFields('$fill', spec.partitionByFields);
    for (const fillSpec of Object.values(spec.output)) {
      if (!isPlainObject(fillSpec)) {
        throw stageError(
          'Each fill output specification must be an object with exactly one field',
          6050200
        );
      }
      for (const key of Object.keys(fillSpec)) {
        if (key !== 'value' && key !== 'method') {
          throw stageError(
            `BSON field '$fill.${key}' is an unknown field.`,
            40415,
            'IDLUnknownField'
          );
        }
      }
      if (fillSpec.value !== undefined && fillSpec.method !== undefined) {
        throw stageError(
          "Each fill output specification must have exactly one of 'method' or 'value' fields, not both",
          6050201
        );
      }
      if (
        fillSpec.method !== undefined &&
        fillSpec.method !== 'locf' &&
        fillSpec.method !== 'linear'
      ) {
        throw stageError('Method must be either locf or linear', 6050202);
      }
      if (fillSpec.method === 'linear' && (!spec.sortBy || Object.keys(spec.sortBy).length !== 1)) {
        throw stageError(
          '$linearFill must be specified with a top level sortBy expression with exactly one element',
          605001
        );
      }
    }

    if (scope) {
      if (spec.partitionBy !== undefined) prepareExpression(spec.partitionBy, scope);
      for (const [field, fillSpec] of Object.entries(spec.output)) {
        if (fillSpec.value === undefined) continue;
        try {
          prepareStageExpressions('$addFields', { [field]: fillSpec.value }, scope);
        } catch (err) {
          if (!(err instanceof MongoServerError)) throw err;
          throw stageError(
            `Invalid $addFields :: caused by :: ${err.message}`,
            err.code,
            err.codeName
          );
        }
      }
    }
  }

  private execFill(spec: FillSpec, docs: Document[]): Document[] {
    this.parseFill(spec);

    // Partition documents
    const partitions = partitionDocuments(
      docs,
      {
        partitionBy: spec.partitionBy,
        partitionByFields: spec.partitionByFields,
      },
      evaluateExpression
    );

    const results: Document[] = [];

    for (const [, partitionDocs] of partitions) {
      // Sort partition if sortBy is specified
      const sortedDocs = spec.sortBy
        ? sortPartition(partitionDocs, spec.sortBy)
        : [...partitionDocs];

      // Clone documents for modification
      const outputDocs = sortedDocs.map((doc) => cloneDocument(doc));

      // Apply fill operations for each output field
      for (const [fieldPath, fillSpec] of Object.entries(spec.output)) {
        if (fillSpec.value !== undefined) {
          // Static value fill
          for (const doc of outputDocs) {
            const currentVal = getValueByPath(doc, fieldPath);
            if (currentVal === null || currentVal === undefined) {
              const vars = this.getSystemVars(doc);
              const fillValue = evaluateExpression(fillSpec.value, doc, vars);
              setValueByPath(doc, fieldPath, fillValue);
            }
          }
        } else if (fillSpec.method === 'locf') {
          // Last Observation Carried Forward
          const values = outputDocs.map((doc) => getValueByPath(doc, fieldPath));
          const filled = applyLocf(values);
          for (let i = 0; i < outputDocs.length; i++) {
            if (filled[i] !== null) {
              setValueByPath(outputDocs[i], fieldPath, filled[i]);
            }
          }
        } else if (fillSpec.method === 'linear') {
          // Linear interpolation - only works for numeric fields
          const values = outputDocs.map((doc) => {
            const val = getValueByPath(doc, fieldPath);
            if (val === null || val === undefined) return null;
            if (typeof val !== 'number') {
              throw this.executorError(
                `Value to be filled must be numeric or nullish, but found ${typeName(val)}`,
                14
              );
            }
            return val;
          });
          const filled = applyLinearFill(values);
          for (let i = 0; i < outputDocs.length; i++) {
            if (filled[i] !== null) {
              setValueByPath(outputDocs[i], fieldPath, filled[i]);
            }
          }
        }
      }

      results.push(...outputDocs);
    }

    return results;
  }

  /**
   * $setWindowFields - window functions for analytics.
   */
  /**
   * Parse a `$setWindowFields` argument, without a document: unknown fields, `output`'s type,
   * `sortBy`, then `partitionBy` and each window function in turn. Given a `scope`, it also
   * walks the expressions.
   */
  private parseWindowStage(spec: WindowStageSpec, scope?: Scope): void {
    if (isPlainObject(spec)) {
      for (const key of Object.keys(spec)) {
        if (key !== 'partitionBy' && key !== 'sortBy' && key !== 'output') {
          throw stageError(
            `BSON field '$setWindowFields.${key}' is an unknown field.`,
            40415,
            'IDLUnknownField'
          );
        }
      }
    }
    if (spec.output === undefined) {
      throw stageError(
        "BSON field '$setWindowFields.output' is missing but a required field",
        40414,
        'IDLFailedToParse'
      );
    }
    if (!isPlainObject(spec.output)) {
      throw stageError(
        `BSON field '$setWindowFields.output' is the wrong type '${typeName(spec.output)}', expected type 'object'`,
        14
      );
    }
    if (spec.sortBy !== undefined) {
      if (!isPlainObject(spec.sortBy)) {
        throw stageError(
          `BSON field '$setWindowFields.sortBy' is the wrong type '${typeName(spec.sortBy)}', expected type 'object'`,
          14
        );
      }
      // An empty `sortBy` is no sort: the server accepts it here, unlike `$sort`.
      if (Object.keys(spec.sortBy).length > 0) parseSortSpec(spec.sortBy);
    }
    if (scope && spec.partitionBy !== undefined) prepareExpression(spec.partitionBy, scope);
    for (const [outputField, opSpec] of Object.entries(spec.output)) {
      const argument = this.validateWindowField(outputField, opSpec, spec.sortBy);
      if (!scope) continue;
      if (argument) prepareExpression(argument.expr, scope);
      else {
        const fn = Object.keys(opSpec as Document).find((key) => key.startsWith('$'))!;
        for (const expr of windowFunctionExpressions(fn, (opSpec as Document)[fn])) {
          prepareExpression(expr, scope);
        }
      }
    }
  }

  private execSetWindowFields(spec: WindowStageSpec, docs: Document[]): Document[] {
    this.parseWindowStage(spec);

    // Partition documents; a partition key may not be an array
    const partitions = partitionDocuments(
      docs,
      { partitionBy: spec.partitionBy },
      (expr, doc, vars) => {
        const value = evaluateExpression(expr, doc, vars);
        if (Array.isArray(value)) {
          throw this.executorError(
            'An expression used to partition cannot evaluate to value of type array',
            14
          );
        }
        return value;
      }
    );

    const results: Document[] = [];

    for (const [, partitionDocs] of partitions) {
      // Sort partition if sortBy is specified
      const sortedDocs = spec.sortBy
        ? sortPartition(partitionDocs, spec.sortBy)
        : [...partitionDocs];

      // Clone documents for modification
      const outputDocs = sortedDocs.map((doc) => cloneDocument(doc));

      // Apply each window operator to each document
      for (const [outputField, opSpec] of Object.entries(spec.output)) {
        const opSpecObj = opSpec as Record<string, unknown>;
        const windowSpec = opSpecObj.window as
          | {
              documents?: [number | string, number | string];
              range?: [number | string, number | string];
              unit?: string;
            }
          | undefined;

        // Find the operator (first key that starts with $)
        let operatorName: string | null = null;
        let operatorArg: unknown = null;
        for (const [key, value] of Object.entries(opSpecObj)) {
          if (key.startsWith('$')) {
            operatorName = key;
            operatorArg = value;
            break;
          }
        }

        if (!operatorName) continue; // rejected by validateWindowField

        // Process each document
        for (let i = 0; i < outputDocs.length; i++) {
          const doc = outputDocs[i];
          const vars = this.getSystemVars(doc);

          // Calculate window bounds
          const windowDocs = this.getWindowDocuments(outputDocs, i, windowSpec, spec.sortBy);

          // Apply the operator
          const value = this.applyWindowOperator(
            operatorName,
            operatorArg,
            doc,
            windowDocs,
            i,
            outputDocs.length,
            vars,
            outputDocs,
            spec.sortBy
          );

          setValueByPath(doc, outputField, value);
        }
      }

      results.push(...outputDocs);
    }

    return results;
  }

  /**
   * Parse one $setWindowFields output field as the server does. Returns the argument of a
   * window function that is an accumulator, for the walk to parse.
   */
  private validateWindowField(
    field: string,
    opSpec: unknown,
    sortBy?: SortSpec
  ): Operand | undefined {
    const failed = (message: string) => stageError(message, 9);
    if (!isPlainObject(opSpec)) {
      throw failed(`The field '${field}' must be an object`);
    }
    const keys = Object.keys(opSpec);
    const functions = keys.filter((k) => k.startsWith('$'));
    if (functions.length === 0) {
      throw failed(
        keys.length === 0
          ? 'Expected a $-prefixed window function'
          : `Expected a $-prefixed window function, ${keys[0]}`
      );
    }
    if (functions.length > 1) {
      throw failed('Cannot specify two functions in window function spec');
    }
    const unknown = keys.find((k) => !k.startsWith('$') && k !== 'window');
    if (unknown !== undefined) {
      throw failed(`Window function found an unknown argument: ${unknown}`);
    }
    const fn = functions[0];
    if (!WINDOW_FUNCTIONS.has(fn)) {
      throw failed(`Unrecognized window function, ${fn}`);
    }
    if ('window' in opSpec) parseWindowBounds(opSpec.window, sortBy);
    if (WINDOW_ACCUMULATORS.has(fn)) {
      // The same parse the engine builds from: `$count`'s argument, and the operand the walk reads.
      return parseAccumulator(fn, opSpec[fn], 'window').argument;
    }
    if (fn === '$expMovingAvg') {
      const args = opSpec[fn];
      const hasN = isPlainObject(args) && 'N' in args;
      const hasAlpha = isPlainObject(args) && 'alpha' in args;
      if (
        !isPlainObject(args) ||
        Object.keys(args).length !== 2 ||
        !('input' in args) ||
        hasN === hasAlpha
      ) {
        throw failed(
          "$expMovingAvg sub object must have exactly two fields: An 'input' field, and either an 'N' field or an 'alpha' field"
        );
      }
      if (!sortBy) {
        throw failed("$expMovingAvg requires an explicit 'sortBy'");
      }
      if (hasN) {
        const n = args.N;
        if (typeof n !== 'number' || !Number.isInteger(n)) {
          throw failed(
            `'N' field must be an integer, but found  N: ${formatBson(n)}. To use a non-integer, use the 'alpha' argument instead`
          );
        }
        if (n <= 0) {
          throw failed(`'N' must be greater than zero. Got ${n}`);
        }
      } else {
        const alpha = args.alpha;
        if (typeof alpha !== 'number') {
          throw failed("'alpha' must be a number");
        }
        if (alpha <= 0 || alpha >= 1) {
          throw failed(
            `'alpha' must be between 0 and 1 (exclusive), found alpha: ${formatBson(alpha)}`
          );
        }
      }
    }
    return undefined;
  }

  /**
   * Get documents within the specified window bounds.
   */
  private getWindowDocuments(
    docs: Document[],
    currentIndex: number,
    windowSpec:
      | {
          documents?: [number | string, number | string];
          range?: [number | string, number | string];
          unit?: string;
        }
      | undefined,
    sortBy?: SortSpec
  ): Document[] {
    if (!windowSpec) {
      // Default: entire partition
      return docs;
    }

    if (windowSpec.documents) {
      // Document-based window
      const [lower, upper] = windowSpec.documents;
      const lowerBound =
        lower === 'unbounded'
          ? 0
          : lower === 'current'
            ? currentIndex
            : currentIndex + (lower as number);
      const upperBound =
        upper === 'unbounded'
          ? docs.length - 1
          : upper === 'current'
            ? currentIndex
            : currentIndex + (upper as number);

      const startIdx = Math.max(0, lowerBound);
      const endIdx = Math.min(docs.length - 1, upperBound);

      return docs.slice(startIdx, endIdx + 1);
    }

    if (windowSpec.range && sortBy) {
      // Range-based window
      const sortField = Object.keys(sortBy)[0];
      const currentValue = getValueByPath(docs[currentIndex], sortField);

      if (typeof currentValue !== 'number' && !(currentValue instanceof Date)) {
        // For non-numeric/date fields, fall back to full partition
        return docs;
      }

      const [lower, upper] = windowSpec.range;
      const currentNum = currentValue instanceof Date ? currentValue.getTime() : currentValue;

      let lowerBound: number;
      let upperBound: number;

      if (lower === 'unbounded') {
        lowerBound = -Infinity;
      } else if (lower === 'current') {
        lowerBound = currentNum;
      } else {
        lowerBound = currentNum + (lower as number);
      }

      if (upper === 'unbounded') {
        upperBound = Infinity;
      } else if (upper === 'current') {
        upperBound = currentNum;
      } else {
        upperBound = currentNum + (upper as number);
      }

      return docs.filter((doc) => {
        const val = getValueByPath(doc, sortField);
        const num = val instanceof Date ? val.getTime() : (val as number);
        return num >= lowerBound && num <= upperBound;
      });
    }

    return docs;
  }

  /**
   * Apply a window operator to the current document.
   */
  private applyWindowOperator(
    operatorName: string,
    operatorArg: unknown,
    currentDoc: Document,
    windowDocs: Document[],
    currentIndex: number,
    totalDocs: number,
    vars: ReturnType<typeof createSystemVars>,
    allDocs: Document[],
    sortBy?: SortSpec
  ): unknown {
    switch (operatorName) {
      // Rank operators
      case '$documentNumber':
        return currentIndex + 1;

      case '$rank': {
        // Rank with gaps for ties (1, 2, 2, 4)
        // Find the first document with the same sort values - that's the rank
        if (!sortBy) return currentIndex + 1;

        const sortFields = Object.keys(sortBy);

        // Find the first document with the same sort values as current
        let firstSameIdx = currentIndex;
        for (let i = 0; i < currentIndex; i++) {
          let isSame = true;
          for (const field of sortFields) {
            const prevVal = getValueByPath(allDocs[i], field);
            const currVal = getValueByPath(allDocs[currentIndex], field);
            if (!valuesEqual(prevVal, currVal)) {
              isSame = false;
              break;
            }
          }
          if (isSame) {
            firstSameIdx = i;
            break;
          }
        }

        // Rank is the position (1-indexed) of the first doc with same values
        return firstSameIdx + 1;
      }

      case '$denseRank': {
        // Dense rank without gaps (1, 2, 2, 3)
        if (!sortBy) return currentIndex + 1;

        const sortFields = Object.keys(sortBy);
        let denseRank = 1;
        let lastDistinctIdx = -1;

        for (let i = 0; i < currentIndex; i++) {
          if (lastDistinctIdx === -1) {
            lastDistinctIdx = i;
            continue;
          }

          // Check if this doc differs from last distinct
          let isDifferent = false;
          for (const field of sortFields) {
            const prevVal = getValueByPath(allDocs[lastDistinctIdx], field);
            const currVal = getValueByPath(allDocs[i], field);
            if (!valuesEqual(prevVal, currVal)) {
              isDifferent = true;
              break;
            }
          }
          if (isDifferent) {
            denseRank++;
            lastDistinctIdx = i;
          }
        }

        // Check if current doc differs from last
        if (lastDistinctIdx >= 0) {
          let isDifferent = false;
          for (const field of sortFields) {
            const prevVal = getValueByPath(allDocs[lastDistinctIdx], field);
            const currVal = getValueByPath(allDocs[currentIndex], field);
            if (!valuesEqual(prevVal, currVal)) {
              isDifferent = true;
              break;
            }
          }
          if (isDifferent) {
            denseRank++;
          }
        }

        return denseRank;
      }

      // Gap filling operators
      case '$locf': {
        // Last Observation Carried Forward - use allDocs (full partition)
        const fieldExpr = operatorArg;
        const currentVal = evaluateExpression(fieldExpr, currentDoc, vars);
        if (currentVal !== null && currentVal !== undefined) {
          return currentVal;
        }
        // Look back for last non-null value in full partition
        for (let i = currentIndex - 1; i >= 0; i--) {
          const docVars = this.getSystemVars(allDocs[i]);
          const prevVal = evaluateExpression(fieldExpr, allDocs[i], docVars);
          if (prevVal !== null && prevVal !== undefined) {
            return prevVal;
          }
        }
        return null;
      }

      case '$linearFill': {
        // Linear interpolation - use allDocs (full partition)
        const fieldExpr = operatorArg;
        const currentVal = evaluateExpression(fieldExpr, currentDoc, vars);
        if (currentVal !== null && currentVal !== undefined) {
          return currentVal;
        }

        // Find left non-null in full partition
        let leftIdx = -1;
        let leftVal: number | null = null;
        for (let i = currentIndex - 1; i >= 0; i--) {
          const docVars = this.getSystemVars(allDocs[i]);
          const val = evaluateExpression(fieldExpr, allDocs[i], docVars);
          if (val !== null && val !== undefined && typeof val === 'number') {
            leftIdx = i;
            leftVal = val;
            break;
          }
        }

        // Find right non-null in full partition
        let rightIdx = -1;
        let rightVal: number | null = null;
        for (let i = currentIndex + 1; i < totalDocs; i++) {
          const docVars = this.getSystemVars(allDocs[i]);
          const val = evaluateExpression(fieldExpr, allDocs[i], docVars);
          if (val !== null && val !== undefined && typeof val === 'number') {
            rightIdx = i;
            rightVal = val;
            break;
          }
        }

        if (leftIdx >= 0 && rightIdx >= 0 && leftVal !== null && rightVal !== null) {
          // Linear interpolation
          const fraction = (currentIndex - leftIdx) / (rightIdx - leftIdx);
          return leftVal + fraction * (rightVal - leftVal);
        }

        return null;
      }

      // Shift operator
      case '$shift': {
        const shiftSpec = operatorArg as {
          output: unknown;
          by: number;
          default?: unknown;
        };
        const targetIdx = currentIndex + shiftSpec.by;
        if (targetIdx < 0 || targetIdx >= totalDocs) {
          return shiftSpec.default ?? null;
        }
        // Use allDocs (full partition) for shift
        const targetVars = this.getSystemVars(allDocs[targetIdx]);
        return evaluateExpression(shiftSpec.output, allDocs[targetIdx], targetVars);
      }

      // $sum, $avg, $min, $max, $push, $addToSet, $stdDevPop and $stdDevSamp are the
      // $group accumulators, built per frame (see the default branch).
      case '$count': {
        return windowDocs.length;
      }

      case '$first': {
        if (windowDocs.length === 0) return null;
        const docVars = this.getSystemVars(windowDocs[0]);
        return evaluateExpression(operatorArg, windowDocs[0], docVars);
      }

      case '$last': {
        if (windowDocs.length === 0) return null;
        const lastDoc = windowDocs[windowDocs.length - 1];
        const docVars = this.getSystemVars(lastDoc);
        return evaluateExpression(operatorArg, lastDoc, docVars);
      }

      // Derivative operator - rate of change
      case '$derivative': {
        const derivSpec = operatorArg as {
          input: unknown;
          unit?: string;
        };

        // Need at least 2 points and sortBy for derivative
        if (!sortBy || currentIndex === 0) {
          return null;
        }

        const sortField = Object.keys(sortBy)[0];
        const currentSortVal = getValueByPath(currentDoc, sortField);
        const prevSortVal = getValueByPath(allDocs[currentIndex - 1], sortField);

        const currentInputVal = evaluateExpression(derivSpec.input, currentDoc, vars);
        const prevVars = this.getSystemVars(allDocs[currentIndex - 1]);
        const prevInputVal = evaluateExpression(
          derivSpec.input,
          allDocs[currentIndex - 1],
          prevVars
        );

        if (typeof currentInputVal !== 'number' || typeof prevInputVal !== 'number') {
          return null;
        }

        // Calculate time/position difference
        let timeDiff: number;
        if (currentSortVal instanceof Date && prevSortVal instanceof Date) {
          timeDiff = currentSortVal.getTime() - prevSortVal.getTime();
          // Convert based on unit
          if (derivSpec.unit === 'second') timeDiff /= 1000;
          else if (derivSpec.unit === 'minute') timeDiff /= 60000;
          else if (derivSpec.unit === 'hour') timeDiff /= 3600000;
          else if (derivSpec.unit === 'day') timeDiff /= 86400000;
          else if (derivSpec.unit === 'week') timeDiff /= 604800000;
          else timeDiff /= 1; // milliseconds default
        } else if (typeof currentSortVal === 'number' && typeof prevSortVal === 'number') {
          timeDiff = currentSortVal - prevSortVal;
        } else {
          return null;
        }

        if (timeDiff === 0) return null;
        return (currentInputVal - prevInputVal) / timeDiff;
      }

      // Integral operator - area under curve (trapezoidal rule)
      // Uses windowDocs to respect window bounds
      case '$integral': {
        const integralSpec = operatorArg as {
          input: unknown;
          unit?: string;
        };

        if (!sortBy) return null;

        const sortField = Object.keys(sortBy)[0];
        let totalArea = 0;

        // Use windowDocs to respect window bounds
        for (let i = 1; i < windowDocs.length; i++) {
          const prevDoc = windowDocs[i - 1];
          const currDoc = windowDocs[i];

          const prevVars = this.getSystemVars(prevDoc);
          const currVars = this.getSystemVars(currDoc);

          const prevInput = evaluateExpression(integralSpec.input, prevDoc, prevVars);
          const currInput = evaluateExpression(integralSpec.input, currDoc, currVars);

          if (typeof prevInput !== 'number' || typeof currInput !== 'number') {
            continue;
          }

          const prevSortVal = getValueByPath(prevDoc, sortField);
          const currSortVal = getValueByPath(currDoc, sortField);

          let timeDiff: number;
          if (currSortVal instanceof Date && prevSortVal instanceof Date) {
            timeDiff = currSortVal.getTime() - prevSortVal.getTime();
            if (integralSpec.unit === 'second') timeDiff /= 1000;
            else if (integralSpec.unit === 'minute') timeDiff /= 60000;
            else if (integralSpec.unit === 'hour') timeDiff /= 3600000;
            else if (integralSpec.unit === 'day') timeDiff /= 86400000;
            else if (integralSpec.unit === 'week') timeDiff /= 604800000;
          } else if (typeof currSortVal === 'number' && typeof prevSortVal === 'number') {
            timeDiff = currSortVal - prevSortVal;
          } else {
            continue;
          }

          // Trapezoidal rule: average of heights * width
          totalArea += ((prevInput + currInput) / 2) * timeDiff;
        }

        return totalArea;
      }

      // Exponential moving average
      case '$expMovingAvg': {
        const emaSpec = operatorArg as {
          input: unknown;
          N?: number;
          alpha?: number;
        };

        // Calculate alpha from N if not directly provided (validated up front)
        const alpha = emaSpec.alpha ?? 2 / (emaSpec.N! + 1);

        // Calculate EMA up to current position
        let ema: number | null = null;
        for (let i = 0; i <= currentIndex; i++) {
          const docVars = this.getSystemVars(allDocs[i]);
          const val = evaluateExpression(emaSpec.input, allDocs[i], docVars);

          if (typeof val !== 'number') continue;

          if (ema === null) {
            ema = val;
          } else {
            ema = alpha * val + (1 - alpha) * ema;
          }
        }

        return ema;
      }

      // Population covariance
      case '$covariancePop': {
        const covSpec = operatorArg as [unknown, unknown];
        // The server evaluates other arguments to null
        if (!Array.isArray(covSpec) || covSpec.length !== 2) return null;

        const xValues: number[] = [];
        const yValues: number[] = [];

        for (const doc of windowDocs) {
          const docVars = this.getSystemVars(doc);
          const x = evaluateExpression(covSpec[0], doc, docVars);
          const y = evaluateExpression(covSpec[1], doc, docVars);

          if (typeof x === 'number' && typeof y === 'number') {
            xValues.push(x);
            yValues.push(y);
          }
        }

        if (xValues.length === 0) return null;

        const n = xValues.length;
        const meanX = xValues.reduce((a, b) => a + b, 0) / n;
        const meanY = yValues.reduce((a, b) => a + b, 0) / n;

        let covariance = 0;
        for (let i = 0; i < n; i++) {
          covariance += (xValues[i] - meanX) * (yValues[i] - meanY);
        }

        return covariance / n;
      }

      // Sample covariance
      case '$covarianceSamp': {
        const covSpec = operatorArg as [unknown, unknown];
        if (!Array.isArray(covSpec) || covSpec.length !== 2) return null;

        const xValues: number[] = [];
        const yValues: number[] = [];

        for (const doc of windowDocs) {
          const docVars = this.getSystemVars(doc);
          const x = evaluateExpression(covSpec[0], doc, docVars);
          const y = evaluateExpression(covSpec[1], doc, docVars);

          if (typeof x === 'number' && typeof y === 'number') {
            xValues.push(x);
            yValues.push(y);
          }
        }

        if (xValues.length < 2) return null;

        const n = xValues.length;
        const meanX = xValues.reduce((a, b) => a + b, 0) / n;
        const meanY = yValues.reduce((a, b) => a + b, 0) / n;

        let covariance = 0;
        for (let i = 0; i < n; i++) {
          covariance += (xValues[i] - meanX) * (yValues[i] - meanY);
        }

        return covariance / (n - 1);
      }

      case '$sum':
      case '$avg':
      case '$min':
      case '$max':
      case '$push':
      case '$addToSet':
      case '$stdDevPop':
      case '$stdDevSamp': {
        // The same engine as $group: one accumulator per frame, fed the frame's documents.
        const accumulator = createAccumulator(operatorName, operatorArg, 'window');
        for (const doc of windowDocs) {
          accumulator.accumulate(doc, this.getSystemVars(doc));
        }
        const result = accumulator.getResult();
        // Mirrors mongod 8.2.4: a window $stdDevPop/$stdDevSamp answers null where $group and
        // $project answer NaN (a NaN or infinite value in the frame). It is here, not in the
        // shared engine, because it is the one place the server's window code differs from its
        // $group; putting it in the accumulator would make $group and $project wrong.
        return operatorName.startsWith('$stdDev') && result !== result ? null : result;
      }

      default:
        throw stageError(`Unrecognized window function, ${operatorName}`, 9);
    }
  }

  private execAddFields(addFieldsSpec: Record<string, unknown>, docs: Document[]): Document[] {
    return docs.map((doc) => {
      const result = cloneDocument(doc);

      for (const [field, expr] of Object.entries(addFieldsSpec)) {
        const value = evaluateExpression(expr, doc, this.getSystemVars(doc));
        setValueByPath(result, field, value);
      }

      return result;
    });
  }

  /**
   * $replaceRoot / $replaceWith. `label` names the expression in the
   * server's error ("'newRoot' expression" or "'replacement document'").
   */
  private execReplaceRoot(newRootExpr: unknown, docs: Document[], label: string): Document[] {
    return docs.map((doc) => {
      const newRoot = evaluateExpression(newRootExpr, doc, this.getSystemVars(doc));

      if (!isPlainObject(newRoot)) {
        throw this.executorError(
          `${label}  must evaluate to an object, but resulting value was: ${formatValue(newRoot)}. Type of resulting value: '${typeName(newRoot)}'. Input document: ${this.wholeDocumentInErrors ? formatValue(doc) : dependencyDocument(newRootExpr, doc)}`,
          40228
        );
      }

      return newRoot as Document;
    });
  }

  /** The collection and database `$out` writes to. */
  private parseOut(spec: unknown): { collectionName: string; targetDb: string | undefined } {
    if (typeof spec !== 'string' && !isPlainObject(spec)) {
      throw stageError(
        `$out only supports a string or object argument, but found ${typeName(spec)}`,
        16990
      );
    }
    if (isPlainObject(spec)) {
      for (const key of Object.keys(spec)) {
        if (key !== 'coll' && key !== 'db' && key !== 'timeseries') {
          throw stageError(
            `BSON field '$out.${key}' is an unknown field.`,
            40415,
            'IDLUnknownField'
          );
        }
      }
    }
    if (isPlainObject(spec) && spec.coll === undefined) {
      throw stageError(
        "BSON field '$out.coll' is missing but a required field",
        40414,
        'IDLFailedToParse'
      );
    }
    if (isPlainObject(spec)) {
      for (const field of ['coll', 'db'] as const) {
        if (spec[field] !== undefined && typeof spec[field] !== 'string') {
          throw stageError(
            `BSON field '$out.${field}' is the wrong type '${typeName(spec[field])}', expected type 'string'`,
            14,
            'TypeMismatch'
          );
        }
      }
      if (spec.db === undefined) {
        throw stageError(
          "BSON field '$out.db' is missing but a required field",
          40414,
          'IDLFailedToParse'
        );
      }
    }
    const collectionName = typeof spec === 'string' ? spec : (spec.coll as string);
    const targetDb = typeof spec === 'string' ? undefined : (spec.db as string);
    if (collectionName.startsWith('system.')) {
      throw stageError(`Can't $out to special collection: ${collectionName}`, 17385);
    }
    return { collectionName, targetDb };
  }

  private async execOut(spec: unknown, docs: Document[]): Promise<Document[]> {
    const { collectionName, targetDb } = this.parseOut(spec);

    if (!this.dbContext) {
      throw new Error('$out requires database context');
    }

    if (collectionName === '') {
      throw stageError(`Invalid $out target namespace, ${targetDb ?? this.databaseName()}`, 73);
    }
    const targetCollection = this.openTarget('$out', targetDb, collectionName);

    // One step under the target's lock, written as a new file renamed over
    // the old one: a reader sees the old collection or the new, never an
    // empty one, and a failed check leaves the old documents (MAN-61).
    await targetCollection._replaceAll(docs);

    return [];
  }

  /**
   * $merge - Writes documents to a collection, with options for handling matches.
   */
  private async execMerge(spec: MergeSpec, docs: Document[]): Promise<Document[]> {
    const { collectionName, targetDb, targetCollection, matchFields, whenMatched, whenNotMatched } =
      await this.resolveMerge(spec);

    // Process each document from the pipeline
    for (const doc of docs) {
      // Build filter based on match fields
      const filter: Record<string, unknown> = {};
      for (const field of matchFields) {
        setOwn(filter, field, getValueByPath(doc as Record<string, unknown>, field));
      }
      // Equality on the `on` fields, built from the document's own values: nothing to parse.
      markPrepared(filter);

      // Check and write under one hold of the target's lock, so a write from
      // elsewhere cannot land between the two (MAN-61). The callback runs
      // inside that hold: in memory only, no call on the target.
      await targetCollection._mergeOne(
        filter,
        async (existingDoc): Promise<MergeDecision<Document>> => {
          if (existingDoc) {
            // Document exists - apply whenMatched behavior
            switch (whenMatched) {
              case 'replace':
                return { action: 'replace', doc };
              case 'keepExisting':
                // Do nothing - keep the existing document
                return { action: 'skip' };
              case 'merge':
                // Merge source doc fields into existing doc
                return { action: 'replace', doc: { ...existingDoc, ...doc } };
              case 'fail': {
                const dbName = targetDb ?? this.namespace?.split('.')[0];
                const target =
                  dbName === undefined ? collectionName : `${dbName}.${collectionName}`;
                const index =
                  matchFields.length === 1 && matchFields[0] === '_id'
                    ? '_id_'
                    : matchFields.map((f) => `${f}_1`).join('_');
                const key = `{ ${matchFields.map((f) => `${f}: ${formatBson(filter[f])}`).join(', ')} }`;
                throw this.executorError(
                  `$merge with whenMatched: fail found an existing document with the same values for the 'on' fields :: caused by :: E11000 duplicate key error collection: ${target} index: ${index} dup key: ${key}`,
                  11000
                );
              }
              default: {
                // Pipeline form of whenMatched - execute pipeline with $$new available
                if (Array.isArray(whenMatched)) {
                  // The server does not parse this pipeline when the command arrives either
                  // (probed on mongod 8.2.4: an unknown operator or a `$match` in it is accepted
                  // on an absent or empty source), so it is evaluated as written, and the
                  // parse tripwire is told it is out of scope.
                  markPreparedDeep(whenMatched);
                  // Substitute $$new references with the incoming document
                  const pipelineWithNew = this.substituteLetVars(whenMatched, {
                    new: doc,
                  }) as PipelineStage[];
                  const cursor = this.subCursor(async () => [existingDoc], pipelineWithNew);
                  const [updatedDoc] = await cursor.toArray();
                  if (updatedDoc) {
                    return { action: 'replace', doc: updatedDoc };
                  }
                }
                return { action: 'skip' };
              }
            }
          }
          // No existing document - apply whenNotMatched behavior
          switch (whenNotMatched) {
            case 'insert':
              return { action: 'insert', doc };
            case 'fail':
              throw this.executorError(
                '$merge could not find a matching document in the target collection for at least one document in the source collection',
                13113,
                'MergeStageNoMatchingDocument'
              );
            default:
              // 'discard': drop the document
              return { action: 'skip' };
          }
        }
      );
    }

    // $merge returns empty array like $out
    return [];
  }

  /**
   * Everything about a $merge that is known before a document is read, checked
   * in the server's order: the modes, the target, the `on` fields, and last that a
   * unique index covers them (51183). `toArray` runs it before any stage, as the
   * server does, and `execMerge` runs it again for what it returns, so the order is
   * written once. It takes no lock: the index read is the collection's own call.
   */
  private async resolveMerge(spec: MergeSpec): Promise<{
    collectionName: string;
    targetDb: string | undefined;
    targetCollection: ReturnType<AggregationCursor['openTarget']>;
    matchFields: string[];
    whenMatched: NonNullable<MergeSpec['whenMatched']>;
    whenNotMatched: NonNullable<MergeSpec['whenNotMatched']>;
  }> {
    const { whenMatched: matchedMode = 'merge', whenNotMatched: notMatchedMode = 'insert' } = spec;
    if (typeof matchedMode !== 'string' && !Array.isArray(matchedMode)) {
      throw stageError(
        `$merge 'whenMatched' field  must be either a string or an array, but found ${typeName(matchedMode)}`,
        51191
      );
    }
    if (typeof matchedMode === 'string' && !MERGE_WHEN_MATCHED.includes(matchedMode)) {
      throw stageError(
        `Enumeration value '${matchedMode}' for field 'whenMatched' is not a valid value.`,
        2
      );
    }
    if (!MERGE_WHEN_NOT_MATCHED.includes(notMatchedMode)) {
      throw stageError(
        `Enumeration value '${notMatchedMode}' for field '$merge.whenNotMatched' is not a valid value.`,
        2
      );
    }
    if ((matchedMode === 'keepExisting' || matchedMode === 'fail') && notMatchedMode !== 'insert') {
      throw stageError(
        `Combination of $merge modes 'whenMatched: ${matchedMode}' and 'whenNotMatched: ${notMatchedMode}' is not supported`,
        51181
      );
    }

    if (!this.dbContext) {
      throw new Error('$merge requires database context');
    }

    // The target: `into` is a collection name, or { db?, coll } for another database.
    let collectionName: string;
    let targetDb: string | undefined;
    if (typeof spec.into === 'string') {
      if (spec.into === '') {
        throw stageError("$merge 'into' field cannot be an empty string", 5786800);
      }
      collectionName = spec.into;
    } else {
      const into = spec.into as { db?: unknown; coll?: unknown };
      for (const field of ['db', 'coll'] as const) {
        if (into[field] !== undefined && into[field] !== null && typeof into[field] !== 'string') {
          throw stageError(
            `BSON field 'into.${field}' is the wrong type '${typeName(into[field])}', expected type 'string'`,
            14,
            'TypeMismatch'
          );
        }
      }
      if (typeof into.coll !== 'string' || into.coll === '') {
        throw stageError(
          "$merge 'into' field must specify a 'coll' that is not empty, null or undefined",
          5786801
        );
      }
      collectionName = into.coll;
      // An empty `db` means the aggregate's own database, as on the server.
      targetDb = typeof into.db === 'string' && into.db !== '' ? into.db : undefined;
    }

    const targetCollection = this.openTarget('$merge', targetDb, collectionName);

    const matchFields = this.mergeOnFields(spec.on);
    await this.checkMergeIndex(targetCollection, matchFields);

    return {
      collectionName,
      targetDb,
      targetCollection,
      matchFields,
      whenMatched: matchedMode,
      whenNotMatched: notMatchedMode,
    };
  }

  /**
   * The `let` of a `$merge`: an object of names bound to expressions of the stage, which only
   * a pipeline `whenMatched` may use (51199 otherwise). The expressions read the stage's own
   * scope. The rest of the stage is parsed by `resolveMerge`, which needs the target.
   */
  private parseMergeLet(spec: MergeSpec, scope: Scope): void {
    if (!isPlainObject(spec) || spec.let === undefined) return;
    if (!isPlainObject(spec.let)) {
      throw stageError(
        `BSON field '$merge.let' is the wrong type '${typeName(spec.let)}', expected type 'object'`,
        14
      );
    }
    if (!Array.isArray(spec.whenMatched)) {
      throw stageError("Cannot use 'let' variables with 'whenMatched: merge' mode", 51199);
    }
    for (const name of Object.keys(spec.let)) checkVariableName(name, 'write');
    for (const value of Object.values(spec.let)) prepareExpression(value, scope);
  }

  /** The `on` fields of a $merge, validated as the server does (default `_id`). */
  private mergeOnFields(on: unknown): string[] {
    if (on === undefined) return ['_id'];
    if (Array.isArray(on)) {
      if (on.length === 0) {
        throw stageError(
          "If explicitly specifying $merge 'on', must include at least one field",
          51187
        );
      }
      for (const field of on) {
        if (typeof field !== 'string') {
          throw stageError(
            `$merge 'on' array elements must be strings, but found ${typeName(field)}`,
            51134
          );
        }
      }
    } else if (typeof on !== 'string') {
      throw stageError(
        `$merge 'on' field  must be either a string or an array of strings, but found ${typeName(on)}`,
        51186
      );
    }
    const fields = Array.isArray(on) ? (on as string[]) : [on as string];
    const seen = new Set<string>();
    for (const field of fields) {
      if (field === '') throw stageError(EMPTY_FIELD_PATH, 40352);
      if (field.endsWith('.')) throw stageError("FieldPath must not end with a '.'.", 40353);
      if (seen.has(field)) throw stageError(`Found a duplicate field '${field}'`, 31465);
      seen.add(field);
    }
    return fields;
  }

  /**
   * The `on` fields must be exactly the fields of a unique index of the target
   * (51183): any order and direction, sparse, hidden and TTL included; not
   * partial, hashed, wildcard or with a collation other than simple. `_id` alone
   * needs none. A target that does not exist has no index.
   */
  private async checkMergeIndex(
    target: ReturnType<AggregationCursor['openTarget']>,
    fields: string[]
  ): Promise<void> {
    if (fields.length === 1 && fields[0] === '_id') return;
    const covered = (await target.indexes()).some((idx) => {
      if (!idx.unique || idx.partialFilterExpression) return false;
      const collation = idx.collation as { locale?: string } | undefined;
      if (collation && collation.locale !== 'simple') return false;
      const key = Object.entries(idx.key);
      return (
        key.length === fields.length &&
        key.every(
          ([field, direction]) => (direction === 1 || direction === -1) && fields.includes(field)
        )
      );
    });
    if (!covered) {
      throw stageError('Cannot find index to verify that join fields will be unique', 51183);
    }
  }

  /**
   * $sortByCount - Groups by expression and counts, sorted by count descending.
   * Equivalent to: { $group: { _id: <expression>, count: { $sum: 1 } } }, { $sort: { count: -1 } }
   */
  private execSortByCount(expression: unknown, docs: Document[]): Document[] {
    // Group by the expression value
    const counts = new Map<string, { _id: unknown; count: number }>();

    for (const doc of docs) {
      // A key that evaluates to missing counts under null, as in $group.
      const groupValue = evaluateExpression(expression, doc, this.getSystemVars(doc)) ?? null;
      const key = JSON.stringify(groupValue);

      if (!counts.has(key)) {
        counts.set(key, { _id: groupValue, count: 0 });
      }
      counts.get(key)!.count++;
    }

    // Convert to array and sort by count descending
    const result = Array.from(counts.values());
    result.sort((a, b) => b.count - a.count);

    return result;
  }

  /**
   * $sample - Randomly selects the specified number of documents.
   */
  private parseSample(sampleSpec: unknown): number {
    if (!isPlainObject(sampleSpec)) {
      throw stageError('the $sample stage specification must be an object', 28745);
    }
    let size: number | undefined;
    for (const [key, value] of Object.entries(sampleSpec)) {
      if (key !== 'size') {
        throw stageError(`unrecognized option to $sample: ${key}`, 28748);
      }
      if (typeof value !== 'number') {
        throw stageError('size argument to $sample must be a number', 28746);
      }
      // The server truncates the size to an integer
      size = Math.trunc(value);
      if (!(size > 0)) {
        throw stageError('size argument to $sample must be a positive integer', 28747);
      }
    }
    if (size === undefined) {
      throw stageError('$sample stage must specify a size', 28749);
    }
    return size;
  }

  private execSample(sampleSpec: unknown, docs: Document[]): Document[] {
    const spec = { size: this.parseSample(sampleSpec) };

    if (docs.length === 0) {
      return [];
    }

    if (spec.size >= docs.length) {
      // Return all documents in random order
      const shuffled = [...docs];
      for (let i = shuffled.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [shuffled[i], shuffled[j]] = [shuffled[j], shuffled[i]];
      }
      return shuffled;
    }

    // Random sampling using Fisher-Yates partial shuffle
    const result: Document[] = [];
    const indices = new Set<number>();

    while (indices.size < spec.size) {
      const idx = Math.floor(Math.random() * docs.length);
      if (!indices.has(idx)) {
        indices.add(idx);
        result.push(docs[idx]);
      }
    }

    return result;
  }

  /**
   * $facet - Processes multiple aggregation pipelines within a single stage.
   * Returns a single document where each field contains the array of results from its pipeline.
   */
  /** The facets of a `$facet` argument, checked before any runs. */
  private parseFacet(facetSpec: unknown): Record<string, unknown> {
    if (!isPlainObject(facetSpec) || Object.keys(facetSpec).length === 0) {
      throw stageError(
        `the $facet specification must be a non-empty object, but found: $facet: ${formatBson(facetSpec)}`,
        40169
      );
    }
    // Validate every facet before running any
    for (const [field, pipeline] of Object.entries(facetSpec)) {
      if (!Array.isArray(pipeline)) {
        throw stageError(
          `arguments to $facet must be arrays, ${field} is type ${typeName(pipeline)}`,
          40170
        );
      }
      for (const stage of pipeline) {
        const name = stageName(stage);
        if (name !== undefined && FACET_DISALLOWED.has(name)) {
          throw stageError(`${name} is not allowed to be used within a $facet stage`, 40600);
        }
      }
    }
    return facetSpec;
  }

  private async execFacet(spec: unknown, docs: Document[]): Promise<Document[]> {
    const facetSpec = this.parseFacet(spec);
    const result: Document = {};
    for (const [field, pipeline] of Object.entries(facetSpec)) {
      const subCursor = this.subCursor(async () => [...docs], pipeline as PipelineStage[]);
      setOwn(result, field, await subCursor.toArray());
    }

    return [result];
  }

  /**
   * The accumulators of `$bucket`/`$bucketAuto` `output` (a count by default), parsed by the
   * same functions as `$group`'s. With `visit`, also walks their expressions: the command's
   * preparation does, a stage that runs does not.
   */
  private accumulatorOutput(output: unknown, visit?: (expr: unknown) => void): AccumulatorField[] {
    if (!output) return [{ field: 'count', accumulator: parseAccumulator('$sum', 1) }];
    if (!isPlainObject(output)) return [];
    return parseAccumulatorFields(output, visit);
  }

  /**
   * $bucket - Categorizes documents into groups (buckets) based on boundaries.
   */
  private parseBucket(
    spec: BucketSpec,
    visit?: (expr: unknown) => void
  ): { outputFields: AccumulatorField[] } {
    for (const [key, value] of Object.entries(spec)) {
      if (key === 'boundaries') {
        if (!Array.isArray(value)) {
          throw stageError(
            `The $bucket 'boundaries' field must be an array, but found type: ${typeName(value)}.`,
            40200
          );
        }
        const path = value.find((b) => typeof b === 'string' && b.startsWith('$'));
        if (path !== undefined) {
          throw stageError(
            `The $bucket 'boundaries' field must be an array of constant values, but found value: ${formatBson(path)}.`,
            40191
          );
        }
      } else if (key === 'groupBy') {
        if (!isPlainObject(value) && !(typeof value === 'string' && value.startsWith('$'))) {
          throw stageError(
            `The $bucket 'groupBy' field must be defined as a $-prefixed path or an expression, but found: ${formatBson(value)}.`,
            40202
          );
        }
      } else if (key !== 'default' && key !== 'output') {
        throw stageError(`Unrecognized option to $bucket: ${key}.`, 40197);
      }
    }
    if (spec.groupBy === undefined || spec.boundaries === undefined) {
      throw stageError("$bucket requires 'groupBy' and 'boundaries' to be specified.", 40198);
    }
    if (spec.boundaries.length < 2) {
      throw stageError(
        `The $bucket 'boundaries' field must have at least 2 values, but found ${spec.boundaries.length} value(s).`,
        40192
      );
    }

    // Boundaries must share a type and be in ascending order
    const canonicalType = (v: unknown) => (typeof v === 'number' ? 'number' : typeName(v));
    for (let i = 1; i < spec.boundaries.length; i++) {
      const prev = spec.boundaries[i - 1];
      const curr = spec.boundaries[i];
      if (canonicalType(prev) !== canonicalType(curr)) {
        throw stageError(
          `All values in the the 'boundaries' option to $bucket must have the same type. Found conflicting types ${typeName(prev)} and ${typeName(curr)}.`,
          40193
        );
      }
      if (compareValuesForSort(prev, curr, 1) >= 0) {
        throw stageError(
          `The 'boundaries' option to $bucket must be sorted, but elements ${i - 1} and ${i} are not in ascending order (${formatValue(prev)} is not less than ${formatValue(curr)}).`,
          40194
        );
      }
    }

    // After the boundaries are known good: `default` is parsed, then it must be a constant
    // outside them (a path is not constant; the last boundary is exclusive, so it is outside).
    if (spec.default !== undefined) {
      visit?.(spec.default);
      if (typeof spec.default === 'string' && spec.default.startsWith('$')) {
        throw stageError(
          `The $bucket 'default' field must be a constant expression, but found: ${formatBson(spec.default)}.`,
          40195
        );
      }
      const lowest = spec.boundaries[0];
      const highest = spec.boundaries[spec.boundaries.length - 1];
      if (
        compareValuesForSort(spec.default, lowest, 1) >= 0 &&
        compareValuesForSort(spec.default, highest, 1) < 0
      ) {
        throw stageError(
          "The $bucket 'default' field must be less than the lowest boundary or greater than or equal to the highest boundary.",
          40199
        );
      }
    }
    visit?.(spec.groupBy);
    return { outputFields: this.accumulatorOutput(spec.output, visit) };
  }

  private execBucket(spec: BucketSpec, docs: Document[]): Document[] {
    const { outputFields } = this.parseBucket(spec);

    const hasDefault = spec.default !== undefined;
    const buckets = new Map<
      string,
      {
        _id: unknown;
        docs: Document[];
        accumulators: Map<string, Accumulator>;
      }
    >();

    // Initialize buckets for each boundary range
    for (let i = 0; i < spec.boundaries.length - 1; i++) {
      const key = JSON.stringify(spec.boundaries[i]);
      const accumulators = buildAccumulators(outputFields);

      buckets.set(key, {
        _id: spec.boundaries[i],
        docs: [],
        accumulators,
      });
    }

    // Initialize default bucket if specified
    if (hasDefault) {
      const defaultKey = JSON.stringify(spec.default);
      const accumulators = buildAccumulators(outputFields);

      buckets.set(defaultKey, {
        _id: spec.default,
        docs: [],
        accumulators,
      });
    }

    // Categorize each document
    for (const doc of docs) {
      const value = evaluateExpression(spec.groupBy, doc, this.getSystemVars(doc));
      let bucketKey: string | null = null;

      // Find which bucket this value belongs to
      for (let i = 0; i < spec.boundaries.length - 1; i++) {
        const lower = spec.boundaries[i];
        const upper = spec.boundaries[i + 1];

        // Value is in bucket if lower <= value < upper
        if (typeof value === 'number' && typeof lower === 'number' && typeof upper === 'number') {
          if (value >= lower && value < upper) {
            bucketKey = JSON.stringify(lower);
            break;
          }
        }
      }

      if (bucketKey === null) {
        if (hasDefault) {
          bucketKey = JSON.stringify(spec.default);
        } else {
          throw this.executorError(
            '$switch could not find a matching branch for an input, and no default was specified.',
            7158303
          );
        }
      }

      const bucket = buckets.get(bucketKey)!;
      bucket.docs.push(doc);

      for (const [, accumulator] of bucket.accumulators) {
        accumulator.accumulate(doc, this.getSystemVars(doc));
      }
    }

    // Build results, only include non-empty buckets
    const result: Document[] = [];
    for (const bucket of buckets.values()) {
      if (bucket.docs.length > 0) {
        const doc: Document = { _id: bucket._id };
        for (const [field, accumulator] of bucket.accumulators) {
          setOwn(doc, field, accumulator.getResult());
        }
        result.push(doc);
      }
    }

    // Sort by _id for consistent output
    result.sort((a, b) => {
      const aId = a._id as number;
      const bId = b._id as number;
      if (typeof aId === 'number' && typeof bId === 'number') {
        return aId - bId;
      }
      return 0;
    });

    return result;
  }

  /**
   * $bucketAuto - Automatically creates bucket boundaries.
   */
  /**
   * The server reads `$bucketAuto` in key order, and walks `groupBy` and `output` where it
   * finds them: `{groupBy: <bad>, buckets: 'x'}` is the expression's error, not the type's.
   */
  private parseBucketAuto(
    spec: BucketAutoSpec,
    visit?: (expr: unknown) => void
  ): { outputFields: AccumulatorField[] } {
    let outputFields: AccumulatorField[] | undefined;
    for (const [key, value] of Object.entries(spec)) {
      if (key === 'groupBy') {
        if (!isPlainObject(value) && !(typeof value === 'string' && value.startsWith('$'))) {
          throw stageError(
            `The $bucketAuto 'groupBy' field must be defined as a $-prefixed path or an expression object, but found: ${formatBson(value)}`,
            40239
          );
        }
        visit?.(value);
      } else if (key === 'output') {
        outputFields = this.accumulatorOutput(value, visit);
      } else if (key === 'granularity') {
        if (typeof value !== 'string') {
          throw stageError(
            `The $bucketAuto 'granularity' field must be a string, but found type: ${typeName(value)}`,
            40261
          );
        }
        if (!ROUNDING_GRANULARITIES.has(value)) {
          throw stageError(`Unknown rounding granularity '${value}'`, 40257);
        }
      } else if (key !== 'buckets') {
        throw stageError(`Unrecognized option to $bucketAuto: ${key}`, 40245);
      } else {
        if (typeof value !== 'number') {
          throw stageError(
            `The $bucketAuto 'buckets' field must be a numeric value, but found type: ${typeName(value)}`,
            40241
          );
        }
        if (!Number.isInteger(value)) {
          throw stageError(
            `The $bucketAuto 'buckets' field must be representable as a 32-bit integer, but found ${formatBson(value)}`,
            40242
          );
        }
        if (value <= 0) {
          throw stageError(
            `The $bucketAuto 'buckets' field must be greater than 0, but found: ${value}`,
            40243
          );
        }
      }
    }
    if (spec.groupBy === undefined || spec.buckets === undefined) {
      throw stageError("$bucketAuto requires 'groupBy' and 'buckets' to be specified", 40246);
    }
    return { outputFields: outputFields ?? this.accumulatorOutput(undefined) };
  }

  private execBucketAuto(spec: BucketAutoSpec, docs: Document[]): Document[] {
    const { outputFields } = this.parseBucketAuto(spec);

    if (docs.length === 0) {
      return [];
    }

    // Extract and sort values
    const valuesWithDocs: { value: unknown; doc: Document }[] = [];
    for (const doc of docs) {
      const value = evaluateExpression(spec.groupBy, doc, this.getSystemVars(doc));
      if (value !== null && value !== undefined) {
        valuesWithDocs.push({ value, doc });
      }
    }

    if (valuesWithDocs.length === 0) {
      return [];
    }

    // Sort by value
    valuesWithDocs.sort((a, b) => {
      const aVal = a.value as number;
      const bVal = b.value as number;
      if (typeof aVal === 'number' && typeof bVal === 'number') {
        return aVal - bVal;
      }
      return 0;
    });

    // Calculate items per bucket
    const numBuckets = Math.min(spec.buckets, valuesWithDocs.length);
    const itemsPerBucket = Math.ceil(valuesWithDocs.length / numBuckets);

    // Create buckets
    const bucketResults: Array<{
      min: unknown;
      max: unknown;
      docs: Document[];
      accumulators: Map<string, Accumulator>;
    }> = [];

    for (let i = 0; i < numBuckets; i++) {
      const start = i * itemsPerBucket;
      const end = Math.min(start + itemsPerBucket, valuesWithDocs.length);
      const bucketDocs = valuesWithDocs.slice(start, end);

      if (bucketDocs.length === 0) continue;

      const accumulators = buildAccumulators(outputFields);

      // Accumulate for each doc in bucket
      for (const { doc } of bucketDocs) {
        for (const [, accumulator] of accumulators) {
          accumulator.accumulate(doc, this.getSystemVars(doc));
        }
      }

      bucketResults.push({
        min: bucketDocs[0].value,
        max: bucketDocs[bucketDocs.length - 1].value,
        docs: bucketDocs.map(({ doc }) => doc),
        accumulators,
      });
    }

    // Build output documents
    const result: Document[] = [];
    for (let i = 0; i < bucketResults.length; i++) {
      const bucket = bucketResults[i];
      const nextBucket = bucketResults[i + 1];

      const doc: Document = {
        _id: {
          min: bucket.min,
          max: nextBucket ? nextBucket.min : bucket.max,
        },
      };

      for (const [field, accumulator] of bucket.accumulators) {
        setOwn(doc, field, accumulator.getResult());
      }

      result.push(doc);
    }

    return result;
  }

  /**
   * $unionWith - Combines documents from two collections.
   */
  /** The collection and pipeline of a `$unionWith` argument, checked before it runs. */
  private parseUnionWith(spec: unknown): { collName: string | undefined; pipeline: unknown } {
    let collName: string | undefined;
    let pipeline: PipelineStage[] | undefined;
    if (typeof spec === 'string') {
      collName = spec;
    } else if (isPlainObject(spec)) {
      collName = spec.coll as string | undefined;
      pipeline = spec.pipeline as PipelineStage[] | undefined;
    } else {
      throw stageError(
        `the $unionWith stage specification must be an object or string, but found ${typeName(spec)}`,
        9
      );
    }
    if (pipeline !== undefined) checkPipelineArray(pipeline);
    if (collName === undefined && stageName(pipeline?.[0]) !== '$documents') {
      throw stageError(
        '$unionWith stage without explicit collection must have a pipeline with $documents as first stage',
        9
      );
    }
    for (const stage of pipeline ?? []) {
      const name = stageName(stage);
      if (name === '$out' || name === '$merge') {
        throw stageError(`${name} is not allowed within a $unionWith's sub-pipeline`, 31441);
      }
    }
    return { collName, pipeline };
  }

  private async execUnionWith(spec: unknown, docs: Document[]): Promise<Document[]> {
    const { collName, pipeline } = this.parseUnionWith(spec) as {
      collName: string | undefined;
      pipeline: PipelineStage[] | undefined;
    };

    if (!this.dbContext) {
      throw new Error('$unionWith requires database context');
    }

    // The server refuses an empty name only when it runs the stage, as an executor error,
    // and with the database name run into the text.
    if (collName === '') {
      throw this.executorError(
        `Namespace ${this.databaseName()}is not a valid collection name`,
        73
      );
    }

    // Without a collection the sub-pipeline starts with $documents
    let foreignDocs =
      collName === undefined ? [] : await this.openCollection(collName).find({}).toArray();

    // Apply pipeline to foreign docs if specified
    if (pipeline && pipeline.length > 0) {
      const source = foreignDocs;
      foreignDocs = await this.subCursor(async () => source, pipeline).toArray();
    }

    // Combine documents
    return [...docs, ...foreignDocs];
  }

  /**
   * Execute $geoNear stage.
   * Returns documents sorted by distance from the specified point.
   */
  /**
   * Parse a `$geoNear` argument, without a document and before the stage looks for an index
   * (the server parses first). Given a `scope`, it also parses `query`, a filter whose errors
   * are the filter's own.
   */
  private parseGeoNear(spec: GeoNearSpec, scope?: Scope): void {
    if (!isPlainObject(spec)) {
      throw stageError('invalid parameter: expected an object ($geoNear)', 10065);
    }
    for (const [key, value] of Object.entries(spec)) {
      switch (key) {
        case 'query':
          if (!isPlainObject(value)) throw stageError('query must be an object', 14);
          if (scope) {
            try {
              prepareFilter(value, 'query', scope);
            } catch (err) {
              throw err instanceof MongoServerError ? finalError(err) : err;
            }
          }
          break;
        case 'key':
          if (typeof value !== 'string') {
            throw stageError(
              `$geoNear parameter 'key' must be of type string but found type: ${typeName(value)}`,
              14
            );
          }
          break;
        case 'distanceMultiplier':
          if (typeof value !== 'number')
            throw stageError('distanceMultiplier must be a number', 14);
          break;
        case 'includeLocs':
          if (typeof value !== 'string') {
            throw stageError("$geoNear requires that 'includeLocs' option is a String", 16607);
          }
          break;
        case 'num':
        case 'limit':
          throw stageError(
            `$geoNear no longer supports the '${key}' parameter. Use a $limit stage instead.`,
            key === 'num' ? 50857 : 50858
          );
        case 'near':
        case 'distanceField':
        case 'spherical':
        case 'maxDistance':
        case 'minDistance':
        case 'uniqueDocs':
          break;
        default:
          throw stageError(`Unknown argument to $geoNear: ${key}`, 2);
      }
    }
    if (spec.near === undefined) {
      throw stageError("$geoNear requires a 'near' argument", 5860400);
    }
  }

  private async execGeoNear(spec: GeoNearSpec, docs: Document[]): Promise<Document[]> {
    this.parseGeoNear(spec);

    // The server looks for a geo index before parsing 'near'
    const geoIndexes = this.dbContext?.getGeoIndexes ? await this.dbContext.getGeoIndexes() : [];
    if (geoIndexes.length === 0) {
      throw finalError(new GeoNearIndexRequiredError());
    }

    if (typeof spec.near !== 'object' || spec.near === null) {
      throw stageError(
        '$geoNear requires near argument to be a GeoJSON object or a legacy point(array)',
        5860401
      );
    }
    const nearQuery = parseNearQuery(spec.near);
    if (!nearQuery) {
      throw stageError(invalidNearPointMessage(spec.near), 2);
    }

    // Determine the geo field - either specified by 'key' or find from index
    let geoField: string;
    let indexType: '2d' | '2dsphere' = '2dsphere'; // default to spherical

    if (spec.key) {
      geoField = spec.key;
      // Look up the index type for the specified key
      const matchingIndex = geoIndexes.find((idx) => idx.field === geoField);
      if (matchingIndex) {
        indexType = matchingIndex.type;
      }
    } else {
      // Find the first geo-indexed field
      const firstGeoIndex = geoIndexes[0];
      geoField = firstGeoIndex.field;
      indexType = firstGeoIndex.type;
    }

    // Use spherical if specified or if using 2dsphere index
    const useSpherical = spec.spherical ?? indexType === '2dsphere';
    const multiplier = spec.distanceMultiplier ?? 1;

    // Apply optional query filter first
    let filtered = docs;
    if (spec.query && Object.keys(spec.query).length > 0) {
      filtered = docs.filter((doc) => matchesFilter(doc, spec.query!));
    }

    // Calculate distances and filter
    const withDistances: Array<{ doc: Document; distance: number; location: unknown }> = [];

    for (const doc of filtered) {
      const docValue = getValueByPath(doc, geoField!);
      if (docValue === undefined) continue;

      // Distance to the nearest point of the stored geometry, whatever its type; a value that
      // is not a usable geometry has none and is skipped.
      const rawDistance = distanceToGeometry(nearQuery.point, docValue, useSpherical);
      if (rawDistance === null) continue;

      // Apply distance filters
      if (spec.maxDistance !== undefined && rawDistance > spec.maxDistance) continue;
      if (spec.minDistance !== undefined && rawDistance < spec.minDistance) continue;

      const distance = rawDistance * multiplier;
      withDistances.push({ doc, distance, location: docValue });
    }

    // Sort by distance ascending
    withDistances.sort((a, b) => a.distance - b.distance);

    // Build result documents with distance field (and optionally includeLocs)
    return withDistances.map(({ doc, distance, location }) => {
      const result = cloneDocument(doc);
      if (spec.distanceField) {
        setValueByPath(result, spec.distanceField, distance);
      }
      if (spec.includeLocs) {
        setValueByPath(result, spec.includeLocs, location);
      }
      return result;
    });
  }
}
