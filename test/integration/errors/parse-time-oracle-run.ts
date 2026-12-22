/**
 * MAN-47 parse-time oracle: how a row is run.
 *
 * A row is `{ entry point, operand }`. `runEntry` calls the entry point with the
 * operand on a collection in one of the states below, and `outcomeOf` reduces what
 * happened to a plain value (the error's identity, or `{ ok: result }`), so the test
 * and the probe script compare the same thing on both targets.
 */
import { BSONRegExp } from 'bson';
import type { Document, TestCollection, TestDb } from '../../test-harness.ts';

/**
 * The collection a row runs on. The server refuses an invalid operand when it parses
 * the command, whatever the collection holds, so every error row runs on all four.
 * `populated` is for valid-input rows only: documents the operands actually evaluate.
 */
export type CollectionState = 'absent' | 'empty' | 'nonmatching' | 'indexed' | 'populated';

export const ERROR_STATES: readonly CollectionState[] = [
  'absent',
  'empty',
  'nonmatching',
  'indexed',
];
export const VALID_STATES: readonly CollectionState[] = [...ERROR_STATES, 'populated'];

/** Every non-aggregate entry point that takes a filter, plus the pipeline entry points. */
export type EntryPoint =
  | 'find'
  | 'findOne'
  | 'countDocuments'
  | 'distinct'
  | 'deleteOne'
  | 'deleteMany'
  | 'updateOne'
  | 'updateMany'
  | 'replaceOne'
  | 'findOneAndDelete'
  | 'findOneAndUpdate'
  | 'findOneAndReplace'
  | 'bulkWrite'
  /** `updateOne({}, { $set: { 'arr.$[e]': 1 } }, { arrayFilters: operand })` */
  | 'arrayFilters'
  /** `updateOne({}, { $pull: { arr: operand } })` */
  | 'pull'
  /** `find({}, { projection: { arr: { $elemMatch: operand } } })` */
  | 'elemMatchProjection'
  /** `db.listCollections(operand)` */
  | 'listCollections'
  /** `find(operand).hint('bogus')`: the filter is parsed before the hint is looked at */
  | 'findWithBadHint'
  /** `find(operand, { projection: { a: 1, b: 0 } })`: a mixed projection comes second */
  | 'findWithMixedProjection'
  /** `find(operand).skip(-1)`: the one error that comes before the filter */
  | 'findWithNegativeSkip'
  /** `countDocuments(operand, { skip: -1 })`: here the filter comes first */
  | 'countDocumentsWithNegativeSkip'
  | 'countDocumentsWithBadHint'
  | 'distinctWithBadHint'
  | 'deleteOneWithBadHint'
  | 'updateOneWithBadHint'
  | 'findOneAndUpdateWithBadHint'
  /** `updateOne(operand, { $inc: { z: 'x' } })`: an update document error comes before the filter */
  | 'updateWithBadDocument'
  /** `updateOne({ a: { $size: 'x' } }, { $set: ... }, { arrayFilters: operand })` */
  | 'arrayFiltersBeforeFilter'
  /** `updateOne({ a: { $size: 'x' } }, { $pull: { arr: operand } })` */
  | 'pullBeforeFilter'
  /** `bulkWrite([insertOne, deleteOne(filter: operand), insertOne])`, in order */
  | 'bulkWriteSecondOperation'
  /** The same, `ordered: false` */
  | 'bulkWriteSecondOperationUnordered'
  /** `aggregate(operand)` */
  | 'aggregate'
  /** `updateOne({}, operand)` where operand is an update pipeline */
  | 'updatePipeline'
  /** `findOneAndUpdate({}, operand)` where operand is an update pipeline */
  | 'findOneAndUpdatePipeline'
  /** `bulkWrite([insertOne, updateOne({}, operand), insertOne])`, in order */
  | 'bulkWriteUpdatePipeline'
  /** `updateOne({ a: { $in: 1 } }, operand)`: the pipeline is parsed before the filter */
  | 'updatePipelineBeforeFilter';

/** Documents of the `nonmatching` and `indexed` states: no row's filter matches them. */
const NONMATCHING_DOCS: Document[] = [
  { _id: 1, a: 'zz', arr: [100, 200], s: 'zz' },
  { _id: 2, a: 'yy', arr: [300], s: 'yy' },
];

/** Documents of the `populated` state, which valid-input rows evaluate. */
export const POPULATED_DOCS: Document[] = [
  { _id: 1, a: 1, b: 2, s: 'abc', arr: [1, 2, 3], tags: ['x', 'y'], o: { p: 1 }, k: 'k1' },
  { _id: 2, a: 4, b: 2, s: 'def', arr: [4, 5], tags: [], o: { p: 2 }, k: 'k2' },
];

/** The collection a `$lookup`, `$unionWith` or `$merge` row names; it always holds these. */
export const OTHER_DOCS: Document[] = [
  { _id: 1, k: 'k1', v: 10 },
  { _id: 2, k: 'k2', v: 20 },
];

/** Name of the collection a row's own collection is set up under. */
export function collectionName(state: CollectionState, index: number): string {
  return `${state}_${index}`;
}

/**
 * Put `name` into `state`. The sibling collection `other_<name>` is always created, since
 * a pipeline names it with `from` / `coll`; a row that wants `from` to be absent or empty
 * names a different collection.
 */
export async function prepareCollection(
  db: TestDb,
  name: string,
  state: CollectionState
): Promise<TestCollection<Document>> {
  const coll = db.collection(name);
  switch (state) {
    case 'absent':
      break;
    case 'empty':
      // No createCollection on the shared interface: create it by inserting, then empty it.
      await coll.insertOne({ _id: 0 });
      await coll.deleteMany({});
      break;
    case 'nonmatching':
      await coll.insertMany(NONMATCHING_DOCS.map((d) => ({ ...d })));
      break;
    case 'indexed':
      await coll.insertMany(NONMATCHING_DOCS.map((d) => ({ ...d })));
      await coll.createIndex({ a: 1 });
      await coll.createIndex({ arr: 1 });
      break;
    case 'populated':
      await coll.insertMany(POPULATED_DOCS.map((d) => ({ ...d })));
      break;
  }
  await db.collection(`other_${name}`).insertMany(OTHER_DOCS.map((d) => ({ ...d })));
  return coll;
}

/**
 * Pipelines name the sibling collection with this placeholder; `runEntry` swaps in the
 * real name (`other_<collection>`), so a row's operand stays plain data.
 */
export const OTHER = '$$OTHER_COLLECTION';

/**
 * An operand is plain data. The one BSON value a row needs, a regex, is written
 * `{ $regularExpression: { pattern, options } }` (extended JSON) and revived here; the rest
 * of extended JSON is not read, since `{ $regex, $options }` is a filter, not a legacy regex.
 */
function withOther<T>(value: T, name: string): T {
  return JSON.parse(
    JSON.stringify(value).split(OTHER).join(`other_${name}`),
    (_key, revived: unknown) => {
      const regex = (
        revived as { $regularExpression?: { pattern: string; options: string } } | null
      )?.$regularExpression;
      return regex ? new BSONRegExp(regex.pattern, regex.options) : revived;
    }
  ) as T;
}

/**
 * Call `entry` with `operand`. Returns the call's result, which is only inspected for
 * valid-input rows; error rows only care that it throws.
 */
export async function runEntry(
  db: TestDb,
  coll: TestCollection<Document>,
  name: string,
  entry: EntryPoint,
  operandIn: unknown
): Promise<unknown> {
  const operand = withOther(operandIn, name) as never;
  switch (entry) {
    case 'find':
      return coll.find(operand).toArray();
    case 'findOne':
      return coll.findOne(operand);
    case 'countDocuments':
      return coll.countDocuments(operand);
    case 'distinct':
      return coll.distinct('a', operand);
    case 'deleteOne':
      return coll.deleteOne(operand);
    case 'deleteMany':
      return coll.deleteMany(operand);
    case 'updateOne':
      return coll.updateOne(operand, { $set: { z: 1 } });
    case 'updateMany':
      return coll.updateMany(operand, { $set: { z: 1 } });
    case 'replaceOne':
      return coll.replaceOne(operand, { a: 1 });
    case 'findOneAndDelete':
      return coll.findOneAndDelete(operand);
    case 'findOneAndUpdate':
      return coll.findOneAndUpdate(operand, { $set: { z: 1 } });
    case 'findOneAndReplace':
      return coll.findOneAndReplace(operand, { a: 1 });
    case 'bulkWrite':
      return coll.bulkWrite([{ updateOne: { filter: operand, update: { $set: { z: 1 } } } }]);
    case 'arrayFilters':
      return coll.updateOne({}, { $set: { 'arr.$[e]': 1 } }, { arrayFilters: operand });
    case 'pull':
      return coll.updateOne({}, { $pull: { arr: operand } });
    case 'elemMatchProjection':
      return coll.find({}, { projection: { arr: { $elemMatch: operand } } }).toArray();
    case 'listCollections':
      return db.listCollections(operand).toArray();
    case 'findWithBadHint':
      return coll.find(operand).hint('bogus').toArray();
    case 'findWithMixedProjection':
      return coll.find(operand, { projection: { a: 1, b: 0 } }).toArray();
    case 'findWithNegativeSkip':
      return coll.find(operand).skip(-1).toArray();
    case 'countDocumentsWithNegativeSkip':
      return coll.countDocuments(operand, { skip: -1 });
    case 'countDocumentsWithBadHint':
      return coll.countDocuments(operand, { hint: 'bogus' });
    case 'distinctWithBadHint':
      return coll.distinct('a', operand, { hint: 'bogus' });
    case 'deleteOneWithBadHint':
      return coll.deleteOne(operand, { hint: 'bogus' });
    case 'updateOneWithBadHint':
      return coll.updateOne(operand, { $set: { z: 1 } }, { hint: 'bogus' });
    case 'findOneAndUpdateWithBadHint':
      return coll.findOneAndUpdate(operand, { $set: { z: 1 } }, { hint: 'bogus' });
    case 'updateWithBadDocument':
      return coll.updateOne(operand, { $inc: { z: 'x' } } as never);
    case 'arrayFiltersBeforeFilter':
      return coll.updateOne(
        { a: { $size: 'x' } },
        { $set: { 'arr.$[e]': 1 } },
        { arrayFilters: operand as never }
      );
    case 'pullBeforeFilter':
      return coll.updateOne({ a: { $size: 'x' } }, { $pull: { arr: operand } });
    case 'bulkWriteSecondOperation':
      return coll.bulkWrite([
        { insertOne: { document: { _id: 9001 } } },
        { deleteOne: { filter: operand } },
        { insertOne: { document: { _id: 9002 } } },
      ]);
    case 'bulkWriteSecondOperationUnordered':
      return coll.bulkWrite(
        [
          { insertOne: { document: { _id: 9001 } } },
          { deleteOne: { filter: operand } },
          { insertOne: { document: { _id: 9002 } } },
        ],
        { ordered: false }
      );
    case 'aggregate':
      return coll.aggregate(operand).toArray();
    case 'updatePipeline':
      return coll.updateOne({}, operand);
    case 'findOneAndUpdatePipeline':
      return coll.findOneAndUpdate({}, operand);
    case 'bulkWriteUpdatePipeline':
      // The update goes first so no document exists when it runs on an absent or empty
      // collection: only the command-level parse can raise the error (finding-d9ca9518).
      return coll.bulkWrite([
        { updateOne: { filter: {}, update: operand } },
        { insertOne: { document: { _id: 9001 } } },
        { insertOne: { document: { _id: 9002 } } },
      ]);
    case 'updatePipelineBeforeFilter':
      return coll.updateOne({ a: { $in: 1 } }, operand);
  }
}

/** What an error looks like to the oracle: the identity a caller can branch on. */
export interface ErrorShape {
  name: string;
  code: number | undefined;
  codeName: string | undefined;
  message: string;
  /** Only a bulk error carries these; one entry per write error. */
  writeErrors?: { index: number; code: number | undefined; errmsg: string | undefined }[];
}

export type Outcome = { threw: ErrorShape } | { ok: unknown };

/** Run `fn` and reduce it to an `Outcome`. */
export async function outcomeOf(fn: () => Promise<unknown>): Promise<Outcome> {
  try {
    return { ok: await fn() };
  } catch (error) {
    const err = error as {
      name?: string;
      code?: unknown;
      codeName?: unknown;
      message?: string;
      writeErrors?: unknown;
    };
    const shape: ErrorShape = {
      name: String(err.name),
      code: typeof err.code === 'number' ? err.code : undefined,
      codeName: typeof err.codeName === 'string' ? err.codeName : undefined,
      message: String(err.message),
    };
    const writeErrors = Array.isArray(err.writeErrors)
      ? err.writeErrors
      : err.writeErrors === undefined
        ? undefined
        : [err.writeErrors];
    if (writeErrors) {
      shape.writeErrors = writeErrors.map((w) => {
        const we = w as { index?: number; code?: number; errmsg?: string };
        return { index: Number(we.index), code: we.code, errmsg: we.errmsg };
      });
    }
    return { threw: shape };
  }
}
