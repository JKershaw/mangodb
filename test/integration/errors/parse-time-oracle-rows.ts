/**
 * MAN-47 parse-time oracle table.
 *
 * The server refuses an invalid query-operator or expression argument when it parses the
 * command: on an absent collection, an empty one, one whose documents all fail to match,
 * an indexed one, in a branch that never runs, and in a nested pipeline whose outer input
 * is empty. MangoDB checks lazily, per document, so on those inputs it raises nothing.
 *
 * Each row is `{ entry point, operand }` and the server's error. `parse-time-oracle.test.ts`
 * runs every row on all four collection states, on both targets:
 *
 *   - against a server (`MONGODB_URI`, CI's `mongo:8.3`) every row must raise `expected`,
 *     which is how the table was captured and how it stays honest;
 *   - against MangoDB a row with an `owner` is KNOWN-RED: it must still NOT raise
 *     `expected`, and the test fails the day it does, telling the owner to remove the
 *     `owner` line. A row without an `owner` is green and must raise `expected`.
 *
 * A piece that makes rows green deletes their `owner` (and its entries from the
 * allow-list in `parse-time-allow-list.ts`); it never edits `expected` without re-probing
 * a server (docs/areas/errors.md: probe, never write a message from memory).
 *
 * `covers` names what the row proves, in the inventory's vocabulary (see
 * `parse-time-inventory.test.ts`): `matcher:$in`, `top:$and`, `operator:$arrayElemAt`,
 * `stage:$project`. The inventory test checks each name occurs in the row's operand.
 *
 * Owners are the landing order of the MAN-47 plan (`OWNERS`). A row that needs two pieces
 * names the later one: the row cannot go green before it.
 */
import type { EntryPoint } from './parse-time-oracle-run.ts';
import { OTHER } from './parse-time-oracle-run.ts';

/** The pieces of the MAN-47 plan that fix rows (plan-f3dd1317, slices in landing order). */
export const OWNERS = {
  'MAN-87': 'piece 2: filter preparation at every non-aggregate entry point',
  'MAN-88': 'piece 3: expression parse contract, binders, $expr and $project/$addFields/$set',
  'MAN-89': 'piece 4: family 4a, arithmetic / comparison / boolean operators',
  'MAN-90': 'piece 5: family 4b, string and regex operators',
  'MAN-91': 'piece 6: family 4c, array and set operators',
  'piece-7': 'piece 7: family 4d, date operators',
  'piece-8': 'piece 8: family 4e, type conversion, object and trigonometry',
  'piece-9': 'piece 9: family 4f, accumulators: $group, windows, $project',
  'piece-10': 'piece 10: stage preparation, nested pipelines, scope',
  'piece-11': 'piece 11: update pipelines',
  'piece-12': 'piece 12: close, tripwire, docs',
} as const;
export type Owner = keyof typeof OWNERS;

/** What the server answers. `codeName` is absent for write errors (docs/areas/errors.md). */
export interface ExpectedError {
  /** Error class name; defaults to `MongoServerError`. */
  name?: string;
  code: number;
  codeName?: string;
  message: string;
  /** For a bulk error: its write errors. */
  writeErrors?: { index: number; code: number; errmsg: string }[];
}

export interface OracleRow {
  id: string;
  entry: EntryPoint;
  operand: unknown;
  /** Names this row proves are checked at parse time. */
  covers: string[];
  expected: ExpectedError;
  /** Known-red: the piece that makes this row green. Absent: it is green today. */
  owner?: Owner;
  note?: string;
}

const NOT_ARRAY = '$in needs an array';

/** A command error (find, count, distinct, findAndModify, aggregate, listCollections). */
function cmd(code: number, codeName: string, message: string): ExpectedError {
  return { code, codeName, message };
}
/** A write error: the driver rethrows it without a `codeName` (docs/areas/errors.md). */
function write(code: number, message: string): ExpectedError {
  return { code, message };
}
const BAD_VALUE = (message: string): ExpectedError => cmd(2, 'BadValue', message);

const rows: OracleRow[] = [];

function add(row: OracleRow): void {
  rows.push(row);
}

// ---- Filters: `{a: {$in: 1}}` at every non-aggregate entry point (MAN-87) ----------------

const IN_BAD = { a: { $in: 1 } };
const IN_ENTRIES: [EntryPoint, ExpectedError][] = [
  ['find', BAD_VALUE(NOT_ARRAY)],
  ['findOne', BAD_VALUE(NOT_ARRAY)],
  ['countDocuments', BAD_VALUE(NOT_ARRAY)],
  ['distinct', BAD_VALUE(NOT_ARRAY)],
  ['findOneAndDelete', BAD_VALUE(NOT_ARRAY)],
  ['findOneAndUpdate', BAD_VALUE(NOT_ARRAY)],
  ['findOneAndReplace', BAD_VALUE(NOT_ARRAY)],
  ['deleteOne', write(2, NOT_ARRAY)],
  ['deleteMany', write(2, NOT_ARRAY)],
  ['updateOne', write(2, NOT_ARRAY)],
  ['updateMany', write(2, NOT_ARRAY)],
  ['replaceOne', write(2, NOT_ARRAY)],
];
for (const [entry, expected] of IN_ENTRIES) {
  add({
    id: `filter/in-not-array/${entry}`,
    entry,
    operand: IN_BAD,
    covers: ['matcher:$in'],
    expected,
  });
}
add({
  id: 'filter/in-not-array/bulkWrite',
  entry: 'bulkWrite',
  operand: IN_BAD,
  covers: ['matcher:$in'],
  // The server reports a bad operation as that operation's write error.
  expected: {
    name: 'MongoBulkWriteError',
    code: 2,
    message: NOT_ARRAY,
    writeErrors: [{ index: 0, code: 2, errmsg: NOT_ARRAY }],
  },
});
add({
  id: 'filter/in-not-array/arrayFilters',
  entry: 'arrayFilters',
  operand: [{ e: { $in: 1 } }],
  covers: ['matcher:$in'],
  expected: write(2, `Error parsing array filter :: caused by :: ${NOT_ARRAY}`),
});
add({
  id: 'filter/in-not-array/pull',
  entry: 'pull',
  operand: { $in: 1 },
  covers: ['matcher:$in'],
  expected: write(2, NOT_ARRAY),
});
add({
  id: 'filter/in-not-array/elemMatchProjection',
  entry: 'elemMatchProjection',
  operand: { x: { $in: 1 } },
  covers: ['matcher:$in'],
  expected: BAD_VALUE(NOT_ARRAY),
});
add({
  // Green before MAN-87 too: a listCollections filter is run against the collections that
  // exist, and the error only needed one to be listed.
  id: 'filter/in-not-array/listCollections',
  entry: 'listCollections',
  operand: { name: { $in: 1 } },
  covers: ['matcher:$in'],
  expected: BAD_VALUE(NOT_ARRAY),
});

// ---- Filters: the other operators the plan's baseline names (MAN-87) --------------------

function filterRow(
  id: string,
  operand: unknown,
  covers: string[],
  expected: ExpectedError,
  note?: string
): void {
  add({ id: `filter/${id}`, entry: 'find', operand, covers, expected, note });
}
filterRow(
  'and-empty',
  { $and: [] },
  ['top:$and'],
  BAD_VALUE('$and argument must be a non-empty array')
);
filterRow(
  'not-scalar',
  { a: { $not: 1 } },
  ['matcher:$not'],
  BAD_VALUE('$not argument must be a regex or an object')
);
filterRow(
  'regex-unclosed',
  { a: { $regex: '(' } },
  ['matcher:$regex'],
  cmd(51091, 'Location51091', 'Regular expression is invalid: missing closing parenthesis')
);
filterRow(
  'size-string',
  { a: { $size: 'x' } },
  ['matcher:$size'],
  BAD_VALUE('Failed to parse $size. Expected a number in: $size: "x"')
);
filterRow(
  'type-unknown-alias',
  { a: { $type: 'nope' } },
  ['matcher:$type'],
  BAD_VALUE('Unknown type name alias: nope')
);
filterRow(
  'elemMatch-bad-in',
  { arr: { $elemMatch: { $in: 1 } } },
  ['matcher:$elemMatch', 'matcher:$in'],
  BAD_VALUE(NOT_ARRAY)
);
filterRow(
  'or-second-branch',
  { $or: [{ a: 1 }, { a: { $in: 1 } }] },
  ['top:$or', 'matcher:$in'],
  BAD_VALUE(NOT_ARRAY),
  'the first branch is valid: the walk must reach the second'
);

// ---- Filters: every other operator and top-level key the matcher accepts (MAN-87) --------
//
// Each row is one invalid argument the server refuses at parse time. The operators the server
// checks nothing about (`$eq`, `$exists`, `$comment`) are in the allow-list as probed: none.

const REGEX_X = { $regularExpression: { pattern: 'x', options: '' } };
const FAILED_TO_PARSE = (message: string): ExpectedError => cmd(9, 'FailedToParse', message);
const TYPE_MISMATCH = (message: string): ExpectedError => cmd(14, 'TypeMismatch', message);

filterRow('all-not-array', { a: { $all: 1 } }, ['matcher:$all'], BAD_VALUE('$all needs an array'));
filterRow(
  'all-elemMatch-mixed',
  { a: { $all: [{ $elemMatch: { x: 1 } }, 1] } },
  ['matcher:$all', 'matcher:$elemMatch'],
  BAD_VALUE('$all/$elemMatch has to be consistent')
);
filterRow(
  'all-elemMatch-bad-body',
  { a: { $all: [{ $elemMatch: { $in: 1 } }] } },
  ['matcher:$all', 'matcher:$elemMatch', 'matcher:$in'],
  BAD_VALUE(NOT_ARRAY)
);
filterRow(
  'all-operator-document',
  { a: { $all: [{ $gt: 1 }] } },
  ['matcher:$all', 'matcher:$gt'],
  BAD_VALUE('no $ expressions in $all')
);
for (const op of ['$and', '$or', '$nor']) {
  filterRow(
    `field-level-${op.slice(1)}`,
    { a: { [op]: [{ b: 1 }] } },
    [`matcher:${op}`],
    BAD_VALUE(`unknown operator: ${op}`),
    'a logical operator is a top-level key, not a field operator'
  );
}
filterRow(
  'nor-empty',
  { $nor: [] },
  ['top:$nor'],
  BAD_VALUE('$nor argument must be a non-empty array')
);
filterRow(
  'or-entry-not-object',
  { $or: [1] },
  ['top:$or'],
  BAD_VALUE("$or argument's entries must be objects")
);
filterRow(
  'and-nested-in-nor',
  { $nor: [{ $and: [{ a: { $in: 1 } }] }] },
  ['top:$nor', 'top:$and', 'matcher:$in'],
  BAD_VALUE(NOT_ARRAY)
);
filterRow(
  'bitsAllSet-string',
  { a: { $bitsAllSet: 'x' } },
  ['matcher:$bitsAllSet'],
  BAD_VALUE('a takes an Array, a number, or a BinData but received: $bitsAllSet: "x"')
);
filterRow(
  'bitsAllClear-negative-position',
  { a: { $bitsAllClear: [-1] } },
  ['matcher:$bitsAllClear'],
  BAD_VALUE('Failed to parse bit position. Expected a non-negative number in: 0: -1')
);
filterRow(
  'bitsAnySet-fraction',
  { a: { $bitsAnySet: 1.5 } },
  ['matcher:$bitsAnySet'],
  FAILED_TO_PARSE('Expected an integer: $bitsAnySet: 1.5')
);
filterRow(
  'bitsAnyClear-object',
  { a: { $bitsAnyClear: {} } },
  ['matcher:$bitsAnyClear'],
  BAD_VALUE('a takes an Array, a number, or a BinData but received: $bitsAnyClear: {}')
);
const NON_EQUALITY = "Can't have RegEx as arg to non-equality predicate over field 'a'.";
for (const op of ['$gt', '$gte', '$lt', '$lte']) {
  filterRow(
    `${op.slice(1)}-regex`,
    { a: { [op]: REGEX_X } },
    [`matcher:${op}`],
    BAD_VALUE(NON_EQUALITY)
  );
}
filterRow(
  'ne-regex',
  { a: { $ne: REGEX_X } },
  ['matcher:$ne'],
  BAD_VALUE("Can't have regex as arg to $ne.")
);
filterRow(
  'mod-zero-divisor',
  { a: { $mod: [0, 1] } },
  ['matcher:$mod'],
  BAD_VALUE('divisor cannot be 0')
);
filterRow('nin-not-array', { a: { $nin: 1 } }, ['matcher:$nin'], BAD_VALUE('$nin needs an array'));
filterRow(
  'in-nested-operator',
  { a: { $in: [{ $gt: 1 }] } },
  ['matcher:$in', 'matcher:$gt'],
  BAD_VALUE('cannot nest $ under $in')
);
filterRow(
  'options-alone',
  { a: { $options: 'i' } },
  ['matcher:$options'],
  BAD_VALUE('$options needs a $regex')
);
filterRow(
  'options-not-string',
  { a: { $regex: 'a', $options: 1 } },
  ['matcher:$regex', 'matcher:$options'],
  BAD_VALUE('$options has to be a string')
);
filterRow(
  'where-on-field',
  { a: { $where: '1' } },
  ['matcher:$where'],
  BAD_VALUE('$where cannot be applied to a field')
);
filterRow('where-bad-type', { $where: 1 }, ['top:$where'], BAD_VALUE('$where got bad type'));
filterRow(
  'alwaysTrue-not-one',
  { $alwaysTrue: 2 },
  ['top:$alwaysTrue'],
  FAILED_TO_PARSE('$alwaysTrue must be an integer value of 1')
);
filterRow(
  'alwaysFalse-not-one',
  { $alwaysFalse: 2 },
  ['top:$alwaysFalse'],
  FAILED_TO_PARSE('$alwaysFalse must be an integer value of 1')
);
filterRow(
  'sampleRate-string',
  { $sampleRate: 'x' },
  ['top:$sampleRate'],
  BAD_VALUE('argument to $sampleRate must be a numeric type')
);
filterRow(
  'sampleRate-out-of-range',
  { $sampleRate: 2 },
  ['top:$sampleRate'],
  BAD_VALUE('numeric argument to $sampleRate must be in [0, 1]')
);
filterRow(
  'jsonSchema-not-object',
  { $jsonSchema: 'x' },
  ['top:$jsonSchema'],
  TYPE_MISMATCH('$jsonSchema must be an object')
);
filterRow(
  'jsonSchema-nested-bad-type',
  { $jsonSchema: { properties: { x: { type: 'nope' } } } },
  ['top:$jsonSchema'],
  BAD_VALUE('Unknown type name alias: nope'),
  'a sub-schema no document reaches is still parsed'
);
filterRow(
  'jsonSchema-allOf-empty',
  { $jsonSchema: { allOf: [] } },
  ['top:$jsonSchema'],
  BAD_VALUE("$jsonSchema keyword 'allOf' must be a non-empty array")
);
filterRow(
  'text-not-object',
  { $text: 1 },
  ['top:$text'],
  BAD_VALUE('$text expects an object'),
  'no text index exists on any of the four collections: the argument is refused first'
);
filterRow(
  'text-missing-search',
  { $text: {} },
  ['top:$text'],
  cmd(4, 'NoSuchKey', 'Missing expected field "$search"')
);
filterRow(
  'text-wrong-type',
  { $text: { $search: 'x', $caseSensitive: 'x' } },
  ['top:$text'],
  TYPE_MISMATCH('"$caseSensitive" had the wrong type. Expected bool, found string')
);
filterRow(
  'geoWithin-not-object',
  { a: { $geoWithin: 1 } },
  ['matcher:$geoWithin'],
  BAD_VALUE('geometry must be an object')
);
filterRow(
  'geoIntersects-not-object',
  { a: { $geoIntersects: 1 } },
  ['matcher:$geoIntersects'],
  BAD_VALUE('geometry must be an object')
);
filterRow(
  'near-not-object',
  { a: { $near: 1 } },
  ['matcher:$near'],
  BAD_VALUE('near must be first in: { $near: 1 }')
);
filterRow(
  'nearSphere-empty-spec',
  { a: { $nearSphere: {} } },
  ['matcher:$nearSphere'],
  BAD_VALUE('invalid point provided to geo near query: {}')
);
filterRow(
  'elemMatch-top-level-only',
  { a: { $elemMatch: { $where: '1' } } },
  ['matcher:$elemMatch', 'matcher:$where'],
  BAD_VALUE('$where can only be applied to the top-level document')
);
filterRow(
  'not-nested-bad-in',
  { a: { $not: { $in: 1 } } },
  ['matcher:$not', 'matcher:$in'],
  BAD_VALUE(NOT_ARRAY)
);
filterRow(
  'elemMatch-field-operator',
  { a: { $elemMatch: { b: { $in: 1 } } } },
  ['matcher:$elemMatch', 'matcher:$in'],
  BAD_VALUE(NOT_ARRAY)
);
filterRow(
  'type-bad-in-not',
  { a: { $not: { $type: 'nope' } } },
  ['matcher:$not', 'matcher:$type'],
  BAD_VALUE('Unknown type name alias: nope')
);
filterRow(
  'untaken-and-branch-in-or',
  { $or: [{ a: 'zz' }, { $and: [{ b: 1 }, { c: { $mod: [1] } }] }] },
  ['top:$or', 'top:$and', 'matcher:$mod'],
  BAD_VALUE('malformed mod, not enough elements'),
  'the first branch matches the non-matching documents; the walk still reaches the second'
);

// `listCollections` parses a filter in a context that cannot scan documents.
add({
  id: 'filter/listCollections/where-not-allowed',
  entry: 'listCollections',
  operand: { $where: '1' },
  covers: ['top:$where'],
  expected: BAD_VALUE('$where is not allowed in this context'),
});
add({
  id: 'filter/listCollections/text-not-allowed',
  entry: 'listCollections',
  operand: { $text: { $search: 'x' } },
  covers: ['top:$text'],
  expected: BAD_VALUE('$text is not allowed in this context'),
});
add({
  id: 'filter/listCollections/near-not-allowed',
  entry: 'listCollections',
  operand: { name: { $near: [1, 2] } },
  covers: ['matcher:$near'],
  expected: cmd(
    5626500,
    'Location5626500',
    '$geoNear, $near, and $nearSphere are not allowed in this context, as these operators require sorting geospatial data. If you do not need sort, consider using $geoWithin instead. Check out https://dochub.mongodb.org/core/near-sort-operation and https://dochub.mongodb.org/core/nearSphere-sort-operationfor more details.'
  ),
});
add({
  id: 'filter/listCollections/top-level-and-empty',
  entry: 'listCollections',
  operand: { $and: [] },
  covers: ['top:$and'],
  expected: BAD_VALUE('$and argument must be a non-empty array'),
});

// ---- Filters: where the filter sits in the command (MAN-87) ------------------------------
//
// A malformed filter is refused before the hint, a mixed projection and a negative count
// skip; a negative `find` skip and an update document error come before it, and so do a
// malformed array filter and `$pull` condition. Probed against mongo:8.3.

function placeRow(
  id: string,
  entry: EntryPoint,
  operand: unknown,
  covers: string[],
  expected: ExpectedError,
  owner?: Owner,
  note?: string
): void {
  add({ id: `filter-order/${id}`, entry, operand, covers, expected, owner, note });
}
const IN_ERR = BAD_VALUE(NOT_ARRAY);
const IN_WRITE_ERR = write(2, NOT_ARRAY);
placeRow('find-hint', 'findWithBadHint', IN_BAD, ['matcher:$in'], IN_ERR);
placeRow('find-projection', 'findWithMixedProjection', IN_BAD, ['matcher:$in'], IN_ERR);
placeRow(
  'find-negative-skip-first',
  'findWithNegativeSkip',
  IN_BAD,
  ['matcher:$in'],
  BAD_VALUE("BSON field 'skip' value must be >= 0, actual value '-1'"),
  undefined,
  'on find the skip is checked before the filter; on countDocuments the filter comes first'
);
placeRow('count-negative-skip', 'countDocumentsWithNegativeSkip', IN_BAD, ['matcher:$in'], IN_ERR);
placeRow('count-hint', 'countDocumentsWithBadHint', IN_BAD, ['matcher:$in'], IN_ERR);
placeRow('distinct-hint', 'distinctWithBadHint', IN_BAD, ['matcher:$in'], IN_ERR);
placeRow('deleteOne-hint', 'deleteOneWithBadHint', IN_BAD, ['matcher:$in'], IN_WRITE_ERR);
placeRow('updateOne-hint', 'updateOneWithBadHint', IN_BAD, ['matcher:$in'], IN_WRITE_ERR);
placeRow('findOneAndUpdate-hint', 'findOneAndUpdateWithBadHint', IN_BAD, ['matcher:$in'], IN_ERR);
placeRow(
  'update-document-first',
  'updateWithBadDocument',
  IN_BAD,
  ['matcher:$in'],
  write(14, 'Cannot increment with non-numeric argument: {z: "x"}'),
  undefined,
  'an update document error beats the filter'
);
placeRow(
  'arrayFilters-before-filter',
  'arrayFiltersBeforeFilter',
  [{ e: { $in: 1 } }],
  ['matcher:$in'],
  write(2, `Error parsing array filter :: caused by :: ${NOT_ARRAY}`),
  undefined,
  'the filter { a: { $size: "x" } } is malformed too; the array filter is parsed first'
);
placeRow(
  'pull-before-filter',
  'pullBeforeFilter',
  { $in: 1 },
  ['matcher:$in'],
  IN_WRITE_ERR,
  undefined,
  'the filter { a: { $size: "x" } } is malformed too; the $pull condition is parsed first'
);
const BULK_SECOND: ExpectedError = {
  name: 'MongoBulkWriteError',
  code: 2,
  message: NOT_ARRAY,
  writeErrors: [{ index: 1, code: 2, errmsg: NOT_ARRAY }],
};
placeRow(
  'bulkWrite-ordered-second-operation',
  'bulkWriteSecondOperation',
  IN_BAD,
  ['matcher:$in'],
  BULK_SECOND,
  undefined,
  'the first insert has run; the third has not (see the bulkWrite ordering test)'
);
placeRow(
  'bulkWrite-unordered-second-operation',
  'bulkWriteSecondOperationUnordered',
  IN_BAD,
  ['matcher:$in'],
  BULK_SECOND
);

// ---- $expr and the expression positions of $project / $addFields / $set ------------------

add({
  id: 'expr/undefined-variable',
  entry: 'find',
  operand: { $expr: '$$no' },
  covers: ['top:$expr'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: no'),
  owner: 'MAN-88',
});
add({
  id: 'expr/unknown-operator',
  entry: 'find',
  operand: { $expr: { $nope: 1 } },
  covers: ['top:$expr'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
  owner: 'MAN-88',
});
add({
  id: 'expr/arrayElemAt-one-argument',
  entry: 'find',
  operand: { $expr: { $arrayElemAt: [[1]] } },
  covers: ['top:$expr', 'operator:$arrayElemAt'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $arrayElemAt takes exactly 2 arguments. 1 were passed in.'
  ),
  owner: 'MAN-91',
  note: 'needs MAN-88 to wire $expr to the walk, and the $arrayElemAt parse function from MAN-91',
});

const PROJECT = 'Invalid $project :: caused by :: ';
for (const [stage, prefix] of [
  ['$project', PROJECT],
  ['$addFields', 'Invalid $addFields :: caused by :: '],
  ['$set', 'Invalid $set :: caused by :: '],
] as const) {
  add({
    id: `expression/${stage}/undefined-variable`,
    entry: 'aggregate',
    operand: [{ [stage]: { x: '$$no' } }],
    covers: [`stage:${stage}`],
    expected: cmd(17276, 'Location17276', `${prefix}Use of undefined variable: no`),
    owner: 'MAN-88',
  });
}
add({
  id: 'expression/$project/undefined-variable-in-map-with-other-as',
  entry: 'aggregate',
  operand: [{ $project: { x: { $map: { input: '$arr', as: 'e', in: '$$f' } } } }],
  // `as: 'e'` binds `e` only: `$$f` stays undefined inside the $map.
  covers: ['stage:$project', 'operator:$map'],
  expected: cmd(17276, 'Location17276', `${PROJECT}Use of undefined variable: f`),
  owner: 'MAN-88',
});
add({
  id: 'expression/$project/unknown-operator-in-untaken-cond-branch',
  entry: 'aggregate',
  operand: [{ $project: { x: { $cond: ['$a', 1, { $nope: 1 }] } } }],
  covers: ['stage:$project', 'operator:$cond'],
  expected: cmd(168, 'InvalidPipelineOperator', `${PROJECT}Unrecognized expression '$nope'`),
  owner: 'MAN-88',
  note: 'no document reaches the else branch; the walk must still descend into it',
});
add({
  id: 'expression/$project/arrayElemAt-one-argument-in-untaken-cond-branch',
  entry: 'aggregate',
  operand: [{ $project: { x: { $cond: [true, 1, { $arrayElemAt: [[1]] }] } } }],
  covers: ['stage:$project', 'operator:$cond', 'operator:$arrayElemAt'],
  expected: cmd(
    16020,
    'Location16020',
    `${PROJECT}Expression $arrayElemAt takes exactly 2 arguments. 1 were passed in.`
  ),
  owner: 'MAN-91',
  note: 'the plan baseline row; MAN-88 walks the branch, MAN-91 owns the $arrayElemAt check',
});
add({
  // Already green: MangoDB refuses an unknown operator in a $project field position.
  id: 'expression/$project/unknown-operator',
  entry: 'aggregate',
  operand: [{ $project: { x: { $nope: 1 } } }],
  covers: ['stage:$project'],
  expected: cmd(31325, 'Location31325', `${PROJECT}Unknown expression $nope`),
});

// ---- Stage arguments and nested pipelines (piece 10) -------------------------------------

add({
  id: 'stage/$match/in-not-array',
  entry: 'aggregate',
  operand: [{ $match: IN_BAD }],
  covers: ['stage:$match', 'matcher:$in'],
  expected: BAD_VALUE(NOT_ARRAY),
  owner: 'piece-10',
});
add({
  id: 'stage/$lookup/pipeline-bad-filter',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $match: IN_BAD }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$match'],
  expected: BAD_VALUE(NOT_ARRAY),
  owner: 'piece-10',
  note: 'empty outer input: no document ever runs the inner pipeline',
});
add({
  id: 'stage/$facet/bad-filter',
  entry: 'aggregate',
  operand: [{ $facet: { f: [{ $match: IN_BAD }] } }],
  covers: ['stage:$facet', 'stage:$match'],
  expected: BAD_VALUE(NOT_ARRAY),
  owner: 'piece-10',
});
add({
  // Not a baseline row: the plan names $lookup and $facet. $unionWith is the third stage
  // that runs a nested pipeline, and MangoDB already walks it eagerly, so it is green today.
  id: 'stage/$unionWith/pipeline-bad-filter',
  entry: 'aggregate',
  operand: [{ $unionWith: { coll: OTHER, pipeline: [{ $match: IN_BAD }] } }],
  covers: ['stage:$unionWith', 'stage:$match'],
  expected: BAD_VALUE(NOT_ARRAY),
});
add({
  id: 'stage/$group/sum-is-unary',
  entry: 'aggregate',
  operand: [{ $group: { _id: null, x: { $sum: [1, 2] } } }],
  covers: ['stage:$group'],
  expected: cmd(40237, 'Location40237', 'The $sum accumulator is a unary operator'),
  owner: 'piece-10',
  note: 'the accumulator check is family 4f (piece 9); $group must call it (piece 10)',
});

// ---- Update pipelines: a malformed expression is a write error (piece 11) ----------------

add({
  id: 'update-pipeline/$set/arrayElemAt-one-argument',
  entry: 'updatePipeline',
  operand: [{ $set: { x: { $arrayElemAt: [[1]] } } }],
  covers: ['stage:$set', 'operator:$arrayElemAt'],
  expected: write(
    16020,
    'Invalid $set :: caused by :: Expression $arrayElemAt takes exactly 2 arguments. 1 were passed in.'
  ),
  owner: 'piece-11',
  note: 'needs MAN-91 ($arrayElemAt) and MAN-88 (walk) before this piece can make it green',
});
add({
  id: 'update-pipeline/$set/unknown-operator',
  entry: 'updatePipeline',
  operand: [{ $set: { x: { $nope: 1 } } }],
  covers: ['stage:$set'],
  expected: write(168, "Invalid $set :: caused by :: Unrecognized expression '$nope'"),
  owner: 'piece-11',
});

export const ORACLE_ROWS: readonly OracleRow[] = rows;
