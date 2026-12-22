/**
 * Pipeline-style updates (MAN-73, finding-1d9d7d93): `update` is an array of
 * stages, run by the aggregation engine on each matched document.
 *
 * The synchronous `MangoCollection.prepareUpdate` calls `validateUpdatePipeline`
 * before anything matches; the update core (`MangoCollection.runUpdate`) then runs
 * `runUpdatePipeline` and `settlePipelineOutput` for the documents it picked. The checks,
 * their order and their texts were probed on mongod 8.2 (see docs/COMPATIBILITY.md).
 */
import { AggregationCursor } from './aggregation/index.ts';
import { checkStageShapes } from './aggregation/cursor.ts';
import type { AggregationDbContext } from './aggregation/types.ts';
import { MongoInvalidArgumentError, MongoServerError } from './errors.ts';
import { formatBsonValue } from './bson-format.ts';
import { cloneDocument, isPlainObject, setOwn, valuesEqual } from './document-utils.ts';
import type { ArrayFilter, Document } from './types.ts';

const COMMAND_LEVEL = new WeakSet<object>();

function markCommandLevel(error: unknown): unknown {
  if (error instanceof MongoServerError) COMMAND_LEVEL.add(error);
  return error;
}

/**
 * Whether the server fails the whole command for this error (a pipeline it cannot
 * parse: code 14, 40323, 40324), not one write of it. The driver then reports it as
 * a command error, with its `codeName`, and a bulk write reports it with no write errors.
 */
export function isCommandLevelUpdateError(error: unknown): boolean {
  return typeof error === 'object' && error !== null && COMMAND_LEVEL.has(error);
}

/** The command a failure is reported under: `update` for updateOne/updateMany/replaceOne/bulk, `findAndModify` for findOneAnd*. */
export type UpdateCommand = 'update' | 'findAndModify';

/** An update that is an array of stages, not a document of operators. */
export function isPipelineUpdate(update: unknown): update is Document[] {
  return Array.isArray(update);
}

/**
 * The driver's own check, made before it sends anything: an update array needs a
 * stage whose first key is an operator (`$...`). `[]`, `[5]` and `[{ a: 1 }]` fail it
 * with a `MongoInvalidArgumentError` and no code; the server itself accepts `[]`.
 */
export function assertDriverAcceptsPipeline(pipeline: readonly unknown[]): void {
  const hasOperator = pipeline.some((stage) => {
    if (stage === null || typeof stage !== 'object') return false;
    const first = Object.keys(stage)[0];
    return first !== undefined && first.startsWith('$');
  });
  if (!hasOperator) {
    throw new MongoInvalidArgumentError('Update document requires atomic operators');
  }
}

/** Stages an update pipeline may hold, the ones that map one document to one document. */
const ALLOWED_STAGES = new Set([
  '$addFields',
  '$set',
  '$project',
  '$unset',
  '$replaceRoot',
  '$replaceWith',
]);

/**
 * Stages the server rewrites into another before it checks them, so the refusal
 * names the other one (probed: `{ $count: 'n' }` is refused as `$group`).
 */
const REWRITTEN_AS: Record<string, string> = {
  $count: '$group',
  $bucket: '$group',
  $sortByCount: '$group',
  $densify: '$sort',
  $setWindowFields: '$_internalSetWindowFields',
};

/** `$fill` with a constant `value` is a `$addFields` to the server; any other `$fill` is not allowed. */
function isValueOnlyFill(spec: unknown): boolean {
  if (!isPlainObject(spec) || spec.sortBy !== undefined || spec.partitionBy !== undefined) {
    return false;
  }
  if (spec.partitionByFields !== undefined) return false;
  const output = spec.output;
  if (!isPlainObject(output)) return false;
  return Object.values(output).every((o) => isPlainObject(o) && 'value' in o);
}

function disallowedStageError(name: string, spec: unknown): MongoServerError | null {
  if (ALLOWED_STAGES.has(name)) return null;
  if (name === '$fill' && isValueOnlyFill(spec)) return null;
  if (name === '$documents') {
    return new MongoServerError(
      "'$documents' can only be run with database or cluster-level aggregation {aggregate: 1}",
      73
    );
  }
  const shown = name === '$fill' ? '$_internalSetWindowFields' : (REWRITTEN_AS[name] ?? name);
  return new MongoServerError(`${shown} is not allowed to be used within an update`, 72);
}

/** The namespace the pipeline runs under: a marker `rewriteRuntimeError` finds in run-time errors. */
const UPDATE_NAMESPACE = '$update';
const RUNTIME_PREFIX = `Executor error during aggregate command on namespace: ${UPDATE_NAMESPACE} :: caused by :: `;

const NO_COLLECTIONS: AggregationDbContext = {
  namespace: UPDATE_NAMESPACE,
  getCollection() {
    throw new MongoServerError('A collection is not available inside an update', 73);
  },
};

/**
 * Check an update pipeline before any document is matched, in the server's order:
 * the driver's check; every stage an object (code 14); every stage one known field
 * (40323, 40324); `arrayFilters` (9); the parse of the stages that are allowed; then
 * the first stage that is not allowed (72). The texts for `arrayFilters` differ by
 * command.
 *
 * The allowed stages are parsed by the same stage preparation `aggregate` makes at its
 * command (`AggregationCursor.prepareCommand`): no document is read and no stage runs, yet
 * every argument and expression the server parses is refused whether or not anything
 * matches. Only the stage envelope (14, 40323, 40324) fails the whole command; an
 * error in a stage's arguments is raised while the write is applied, so it is a write error
 * (`updateOne`, bulk) or has a `codeName` (`findOneAndUpdate`), which the caller shapes by
 * command. A disallowed stage whose own specification is also invalid is refused as
 * not allowed, not for its specification.
 */
export function validateUpdatePipeline(
  pipeline: readonly unknown[],
  options: { arrayFilters?: ArrayFilter[]; command: UpdateCommand }
): void {
  assertDriverAcceptsPipeline(pipeline);
  let names: string[];
  try {
    if (!pipeline.every((stage) => stage !== null && typeof stage === 'object')) {
      throw new MongoServerError("Each element of the 'pipeline' array must be an object", 14);
    }
    names = checkStageShapes(pipeline);
  } catch (error) {
    throw markCommandLevel(error);
  }

  if (options.arrayFilters !== undefined && options.arrayFilters.length > 0) {
    throw new MongoServerError(
      options.command === 'update'
        ? 'arrayFilters may not be specified for pipeline-style updates'
        : "Cannot specify 'arrayFilters' and a pipeline update",
      9
    );
  }

  const specs = pipeline.map((stage, i) => (stage as Document)[names[i]]);
  const refusals = names.map((name, i) => disallowedStageError(name, specs[i]));
  const allowed = pipeline.filter((_, i) => refusals[i] === null);
  if (allowed.length > 0) AggregationCursor.prepareCommand(allowed, NO_COLLECTIONS);
  const refused = refusals.find((r) => r !== null);
  if (refused) throw refused;
}

/**
 * Run the pipeline over `docs` and return one output per document, in order. One
 * cursor serves the whole call, so `$$NOW` is one instant for every document.
 * `$$CLUSTER_TIME` is an error here as in an aggregate: a standalone mongod 8.3 refuses it
 * in an update (code 10071200); 8.2 gave a fixed optime.
 *
 * A run-time error is returned with the bare message, for the caller to name the
 * command (`Plan executor error during update :: caused by :: ...`); an error the
 * server raises while parsing keeps its own final form.
 */
export async function runUpdatePipeline(
  pipeline: readonly unknown[],
  docs: readonly Document[]
): Promise<Document[]> {
  const cursor = new AggregationCursor(
    async () => docs.map((doc) => cloneDocument(doc)),
    pipeline as never,
    NO_COLLECTIONS,
    { wholeDocumentInErrors: true }
  );
  try {
    return (await cursor.toArray()).map((doc) => withoutUndefined(doc) as Document);
  } catch (error) {
    throw rewriteRuntimeError(error);
  }
}

/**
 * The value as storage keeps it: the engine leaves a field it computed from a missing
 * field as `undefined`, which a file cannot hold (an object drops it, an array keeps a null).
 */
function withoutUndefined(value: unknown): unknown {
  if (Array.isArray(value)) return value.map((v) => (v === undefined ? null : withoutUndefined(v)));
  if (!isPlainObject(value)) return value;
  const out: Document = {};
  for (const [key, v] of Object.entries(value)) {
    if (v !== undefined) setOwn(out, key, withoutUndefined(v));
  }
  return out;
}

function rewriteRuntimeError(error: unknown): unknown {
  if (error instanceof MongoServerError && error.message.startsWith(RUNTIME_PREFIX)) {
    return new MongoServerError(
      error.message.slice(RUNTIME_PREFIX.length),
      error.code,
      error.codeName
    );
  }
  return error;
}

/**
 * What the pipeline made of one document, as the server stores it. `before` is the
 * document the pipeline ran on (for an upsert, the one built from the filter, which
 * has an `_id` only if the filter gave one).
 *
 * - An `_id` the pipeline removed is put back, first; one it changed is refused (66).
 * - `changed` compares the pipeline's own output with `before`, so removing `_id`
 *   counts as a change although the stored document comes out the same (probed:
 *   `[{ $unset: '_id' }]` reports modified 2 of 2).
 */
export function settlePipelineOutput(
  before: Document,
  output: Document
): { doc: Document; changed: boolean } {
  const changed = !valuesEqual(before, output);
  if (!('_id' in before)) return { doc: output, changed };
  if (!('_id' in output)) return { doc: { _id: before._id, ...output }, changed };
  if (!valuesEqual(before._id, output._id)) {
    throw new MongoServerError(
      `After applying the update, the (immutable) field '_id' was found to have been altered to _id: ${formatBsonValue(output._id)}`,
      66
    );
  }
  return { doc: output, changed };
}
