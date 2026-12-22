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
import { DATE_PART_OPERATORS } from '../../../src/aggregation/operators/date.ts';
import { operators } from '../../../src/aggregation/operators/index.ts';

/** The pieces of the MAN-47 plan that fix rows (plan-f3dd1317, slices in landing order). */
export const OWNERS = {
  'MAN-87': 'piece 2: filter preparation at every non-aggregate entry point',
  'MAN-88': 'piece 3: expression parse contract, binders, $expr and $project/$addFields/$set',
  'MAN-89': 'piece 4: family 4a, arithmetic / comparison / boolean operators',
  'MAN-90': 'piece 5: family 4b, string and regex operators',
  'MAN-91': 'piece 6: family 4c, array and set operators',
  'MAN-92': 'piece 7: family 4d, date operators',
  'MAN-93': 'piece 8: family 4e, type conversion, object and trigonometry',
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
});
add({
  id: 'expr/unknown-operator',
  entry: 'find',
  operand: { $expr: { $nope: 1 } },
  covers: ['top:$expr'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'expr/arrayElemAt-one-argument-constant-array',
  entry: 'find',
  operand: { $expr: { $arrayElemAt: [[1]] } },
  covers: ['top:$expr', 'operator:$arrayElemAt'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $arrayElemAt takes exactly 2 arguments. 1 were passed in.'
  ),
  note: 'green since MAN-91: $arrayElemAt has a parse function and $expr walks it',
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
  });
}
add({
  id: 'expression/$project/undefined-variable-in-map-with-other-as',
  entry: 'aggregate',
  operand: [{ $project: { x: { $map: { input: '$arr', as: 'e', in: '$$f' } } } }],
  // `as: 'e'` binds `e` only: `$$f` stays undefined inside the $map.
  covers: ['stage:$project', 'operator:$map'],
  expected: cmd(17276, 'Location17276', `${PROJECT}Use of undefined variable: f`),
});
add({
  id: 'expression/$project/unknown-operator-in-untaken-cond-branch',
  entry: 'aggregate',
  operand: [{ $project: { x: { $cond: ['$a', 1, { $nope: 1 }] } } }],
  covers: ['stage:$project', 'operator:$cond'],
  expected: cmd(168, 'InvalidPipelineOperator', `${PROJECT}Unrecognized expression '$nope'`),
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

// ---- The expression grammar and the exemplar operators (MAN-88) -------------------------
//
// Every row here is a single error in one expression, in a field-path position (`'$a'`, never
// a literal: the server folds literals and the prefix changes, docs/areas/errors.md). The
// operators migrated by MAN-88 are `$cond`, `$ifNull`, `$switch`, `$let`, `$map`, `$filter`
// and `$reduce`; a row's `covers` names the operator whose parse function it exercises.

const STAGE_PREFIX = {
  $project: PROJECT,
  $addFields: 'Invalid $addFields :: caused by :: ',
  $set: 'Invalid $set :: caused by :: ',
} as const;

/** A row that wraps `expr` as the field `x` of a stage and expects the stage's prefix. */
function stageRow(
  id: string,
  expr: unknown,
  covers: string[],
  code: number,
  codeName: string,
  message: string,
  stage: keyof typeof STAGE_PREFIX = '$project',
  note?: string
): void {
  add({
    id: `expression/${stage}/${id}`,
    entry: 'aggregate',
    operand: [{ [stage]: { x: expr } }],
    covers: [`stage:${stage}`, ...covers],
    expected: cmd(code, codeName, `${STAGE_PREFIX[stage]}${message}`),
    note,
  });
}
/** The same expression as `$expr` of a `find`: no stage, so no prefix. */
function exprRow(
  id: string,
  expr: unknown,
  covers: string[],
  code: number,
  codeName: string,
  message: string
): void {
  add({
    id: `expr/${id}`,
    entry: 'find',
    operand: { $expr: expr },
    covers: ['top:$expr', ...covers],
    expected: cmd(code, codeName, message),
  });
}
const loc = (code: number) => `Location${code}`;
const NO = 'Use of undefined variable: no';

// The plan's rows, in every stage that takes an expression and in `$expr`.
for (const stage of ['$addFields', '$set'] as const) {
  stageRow(
    'undefined-variable-in-map-with-other-as',
    { $map: { input: '$arr', as: 'e', in: '$$f' } },
    ['operator:$map'],
    17276,
    loc(17276),
    'Use of undefined variable: f',
    stage,
    '`as: e` binds `e` only'
  );
  stageRow(
    'unknown-operator-in-untaken-cond-branch',
    { $cond: ['$a', 1, { $nope: 1 }] },
    ['operator:$cond'],
    168,
    'InvalidPipelineOperator',
    "Unrecognized expression '$nope'",
    stage
  );
}
for (const stage of ['$project', '$addFields', '$set'] as const) {
  stageRow(
    'unknown-operator-in-argument',
    { $ifNull: [{ $nope: 1 }, 1] },
    ['operator:$ifNull'],
    168,
    'InvalidPipelineOperator',
    "Unrecognized expression '$nope'",
    stage
  );
}
stageRow(
  'unknown-operator',
  { $nope: 1 },
  [],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'",
  '$addFields',
  '$project names an unknown operator in a field position as 31325 (the row above)'
);
exprRow(
  'undefined-variable-in-map-with-other-as',
  { $map: { input: '$arr', as: 'e', in: '$$f' } },
  ['operator:$map'],
  17276,
  loc(17276),
  'Use of undefined variable: f'
);
exprRow(
  'unknown-operator-in-untaken-cond-branch',
  { $cond: ['$a', 1, { $nope: 1 }] },
  ['operator:$cond'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
add({
  id: 'expr/undefined-variable-in-or-branch',
  entry: 'find',
  operand: { $or: [{ a: 1 }, { $expr: '$$no' }] },
  covers: ['top:$expr', 'top:$or'],
  expected: cmd(17276, loc(17276), NO),
});

// Scope: a binder binds for its own body only, and the system variables the server defines.
stageRow(
  'map-this-is-not-bound-when-as-is-given',
  { $map: { input: '$arr', as: 'e', in: '$$this' } },
  ['operator:$map'],
  17276,
  loc(17276),
  'Use of undefined variable: this'
);
stageRow(
  'map-input-does-not-see-its-own-variable',
  { $map: { input: '$$e', as: 'e', in: 1 } },
  ['operator:$map'],
  17276,
  loc(17276),
  'Use of undefined variable: e'
);
stageRow(
  'filter-limit-does-not-see-this',
  { $filter: { input: '$arr', cond: true, limit: '$$this' } },
  ['operator:$filter'],
  17276,
  loc(17276),
  'Use of undefined variable: this'
);
stageRow(
  'reduce-initial-value-does-not-see-value',
  { $reduce: { input: '$arr', initialValue: '$$value', in: 1 } },
  ['operator:$reduce'],
  17276,
  loc(17276),
  'Use of undefined variable: value'
);
stageRow(
  'reduce-input-does-not-see-this',
  { $reduce: { input: '$$this', initialValue: 0, in: 1 } },
  ['operator:$reduce'],
  17276,
  loc(17276),
  'Use of undefined variable: this'
);
stageRow(
  'let-body-sees-only-its-own-variables',
  { $let: { vars: { a: 1 }, in: '$$b' } },
  ['operator:$let'],
  17276,
  loc(17276),
  'Use of undefined variable: b'
);
stageRow(
  'let-variable-is-not-visible-to-a-sibling',
  { $let: { vars: { a: 1, b: '$$a' }, in: '$$b' } },
  ['operator:$let'],
  17276,
  loc(17276),
  'Use of undefined variable: a'
);
exprRow(
  'let-body-sees-only-its-own-variables',
  { $let: { vars: { a: 1 }, in: '$$b' } },
  ['operator:$let'],
  17276,
  loc(17276),
  'Use of undefined variable: b'
);
stageRow(
  'redact-variable-outside-redact',
  '$$DESCEND',
  [],
  17276,
  loc(17276),
  'Use of undefined variable: DESCEND',
  '$project',
  '$$DESCEND, $$PRUNE and $$KEEP exist only in $redact'
);
stageRow('undefined-variable-in-nested-object', { y: { z: '$$no' } }, [], 17276, loc(17276), NO);

// Field path and variable name syntax.
stageRow(
  'field-path-dollar-only',
  { $cond: ['$', 1, 2] },
  ['operator:$cond'],
  16872,
  loc(16872),
  "'$' by itself is not a valid FieldPath"
);
const GETFIELD_HINT =
  "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: ";
stageRow(
  'field-path-empty-segment',
  { $cond: ['$a..b', 1, 2] },
  ['operator:$cond'],
  15998,
  loc(15998),
  `${GETFIELD_HINT}FieldPath field names may not be empty strings.`
);
stageRow(
  'field-path-trailing-dot',
  { $cond: ['$a.', 1, 2] },
  ['operator:$cond'],
  40353,
  loc(40353),
  "FieldPath must not end with a '.'."
);
stageRow(
  'field-path-dollar-segment',
  { $cond: ['$a.$b', 1, 2] },
  ['operator:$cond'],
  16410,
  loc(16410),
  `${GETFIELD_HINT}FieldPath field names may not start with '$', given '$b'.`
);
stageRow(
  'variable-path-dollar-segment',
  { $cond: ['$$ROOT.$a', 1, 2] },
  ['operator:$cond'],
  16410,
  loc(16410),
  `${GETFIELD_HINT}FieldPath field names may not start with '$', given '$a'.`
);
stageRow(
  'variable-name-empty',
  { $cond: ['$$', 1, 2] },
  ['operator:$cond'],
  9,
  'FailedToParse',
  'empty variable names are not allowed'
);
stageRow(
  'variable-name-bad-character',
  { $cond: ['$$a-b', 1, 2] },
  ['operator:$cond'],
  9,
  'FailedToParse',
  "'a-b' contains an invalid character for a variable name: '-'"
);
stageRow(
  'variable-name-bad-first-character',
  { $cond: ['$$1a', 1, 2] },
  ['operator:$cond'],
  9,
  'FailedToParse',
  "'1a' starts with an invalid character for a user variable name"
);
exprRow(
  'field-path-dollar-only',
  '$',
  [],
  16872,
  loc(16872),
  "'$' by itself is not a valid FieldPath"
);
exprRow(
  'field-path-empty-segment',
  '$a..b',
  [],
  15998,
  loc(15998),
  `${GETFIELD_HINT}FieldPath field names may not be empty strings.`
);
exprRow(
  'variable-name-bad-character',
  '$$a-b',
  [],
  9,
  'FailedToParse',
  "'a-b' contains an invalid character for a variable name: '-'"
);

// Object literals: an operator object has one key; a literal's keys are field names.
exprRow(
  'operator-object-with-two-keys',
  { a: { $b: 1, c: 2 } },
  [],
  15983,
  loc(15983),
  'An object representing an expression must have exactly one field: { $b: 1, c: 2 }'
);
exprRow(
  'literal-key-starts-with-dollar',
  { a: 1, $b: 2 },
  [],
  16410,
  loc(16410),
  `${GETFIELD_HINT}FieldPath field names may not start with '$', given '$b'.`
);
exprRow(
  'literal-key-contains-dot',
  { a: { 'b.c': 1 } },
  [],
  16412,
  loc(16412),
  `${GETFIELD_HINT}FieldPath field names may not contain '.', given 'b.c'.`
);
stageRow(
  'operator-object-with-two-keys-in-argument',
  { $ifNull: ['$a', { $b: 1, c: 2 }] },
  ['operator:$ifNull'],
  15983,
  loc(15983),
  'An object representing an expression must have exactly one field: { $b: 1, c: 2 }'
);
add({
  id: 'expression/$addFields/field-object-with-two-keys',
  entry: 'aggregate',
  operand: [{ $addFields: { x: { $b: 1, c: 2 } } }],
  covers: ['stage:$addFields'],
  expected: cmd(
    40181,
    loc(40181),
    'Invalid $addFields :: caused by :: an expression specification must contain exactly one field, the name of the expression. Found 2 fields in { $b: 1, c: 2 }, while parsing object { x: { $b: 1, c: 2 } }'
  ),
});
add({
  id: 'expression/$addFields/field-object-with-dotted-key',
  entry: 'aggregate',
  operand: [{ $addFields: { x: { 'a.b': 1 } } }],
  covers: ['stage:$addFields'],
  expected: cmd(
    40183,
    loc(40183),
    "Invalid $addFields :: caused by :: cannot use dotted field name 'a.b' in a sub object: { x: { a.b: 1 } }"
  ),
});
add({
  id: 'expression/$project/field-object-with-dollar-key',
  entry: 'aggregate',
  operand: [{ $project: { x: { y: { $b: 1, c: 2 } } } }],
  covers: ['stage:$project'],
  expected: cmd(
    16410,
    loc(16410),
    `${PROJECT}${GETFIELD_HINT}FieldPath field names may not start with '$', given '$b'.`
  ),
});
add({
  id: 'expression/$project/nested-field-unknown-operator',
  entry: 'aggregate',
  operand: [{ $project: { x: { y: { $nope: 1 } } } }],
  covers: ['stage:$project'],
  expected: cmd(31325, loc(31325), `${PROJECT}Unknown expression $nope`),
  note: 'a field position of $project is a projection: the code differs from an operand position',
});

// $cond (covered since the plan's baseline rows; its own argument checks).
stageRow(
  'cond-array-arity',
  { $cond: ['$a', 1] },
  ['operator:$cond'],
  16020,
  loc(16020),
  'Expression $cond takes exactly 3 arguments. 2 were passed in.'
);
stageRow(
  'cond-scalar-arity',
  { $cond: '$a' },
  ['operator:$cond'],
  16020,
  loc(16020),
  'Expression $cond takes exactly 3 arguments. 1 were passed in.'
);
stageRow(
  'cond-unknown-parameter',
  { $cond: { if: 1, then: 2, else: 3, z: 1 } },
  ['operator:$cond'],
  17083,
  loc(17083),
  'Unrecognized parameter to $cond: z'
);
stageRow(
  'cond-missing-if',
  { $cond: { then: 1, else: 2 } },
  ['operator:$cond'],
  17080,
  loc(17080),
  "Missing 'if' parameter to $cond"
);
exprRow(
  'cond-array-arity',
  { $cond: ['$a', 1] },
  ['operator:$cond'],
  16020,
  loc(16020),
  'Expression $cond takes exactly 3 arguments. 2 were passed in.'
);

// $ifNull
stageRow(
  'ifNull-one-argument',
  { $ifNull: ['$a'] },
  ['operator:$ifNull'],
  1257300,
  loc(1257300),
  '$ifNull needs at least two arguments, had: 1'
);
stageRow(
  'ifNull-scalar',
  { $ifNull: '$a' },
  ['operator:$ifNull'],
  1257300,
  loc(1257300),
  '$ifNull needs at least two arguments, had: 1'
);
stageRow(
  'ifNull-unknown-operator-in-later-argument',
  { $ifNull: ['$a', '$b', { $nope: 1 }] },
  ['operator:$ifNull'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
exprRow(
  'ifNull-one-argument',
  { $ifNull: ['$a'] },
  ['operator:$ifNull'],
  1257300,
  loc(1257300),
  '$ifNull needs at least two arguments, had: 1'
);

// $switch
const SW = '$switch';
const BRANCH = { case: '$a', then: 1 };
for (const [id, arg, code, message] of [
  ['not-an-object', '$a', 40060, '$switch requires an object as an argument, found: string'],
  ['array', [1], 40060, '$switch requires an object as an argument, found: array'],
  [
    'branches-not-an-array',
    { branches: '$a' },
    40061,
    "$switch expected an array for 'branches', found: string",
  ],
  [
    'branch-not-an-object',
    { branches: [1] },
    40062,
    '$switch expected each branch to be an object, found: int',
  ],
  [
    'branch-unknown-argument',
    { branches: [{ ...BRANCH, z: 1 }] },
    40063,
    '$switch found an unknown argument to a branch: z',
  ],
  [
    'branch-without-case',
    { branches: [{ then: 1 }] },
    40064,
    "$switch requires each branch have a 'case' expression",
  ],
  [
    'branch-without-then',
    { branches: [{ case: '$a' }] },
    40065,
    "$switch requires each branch have a 'then' expression.",
  ],
  [
    'unknown-argument',
    { branches: [BRANCH], foo: 1 },
    40067,
    '$switch found an unknown argument: foo',
  ],
  ['no-branches', { branches: [] }, 40068, '$switch requires at least one branch'],
  ['only-default', { default: 1 }, 40068, '$switch requires at least one branch'],
] as [string, unknown, number, string][]) {
  stageRow(`switch-${id}`, { [SW]: arg }, ['operator:$switch'], code, loc(code), message);
}
stageRow(
  'switch-unknown-operator-in-default',
  { $switch: { branches: [BRANCH], default: { $nope: 1 } } },
  ['operator:$switch'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
stageRow(
  'switch-undefined-variable-in-later-branch',
  { $switch: { branches: [BRANCH, { case: '$b', then: '$$no' }] } },
  ['operator:$switch'],
  17276,
  loc(17276),
  NO
);
exprRow(
  'switch-no-branches',
  { $switch: { branches: [] } },
  ['operator:$switch'],
  40068,
  loc(40068),
  '$switch requires at least one branch'
);

// $let
for (const [id, arg, code, message] of [
  ['not-an-object', '$a', 16874, '$let only supports an object as its argument'],
  ['unknown-parameter', { vars: {}, in: 1, z: 1 }, 16875, 'Unrecognized parameter to $let: z'],
  ['without-vars', { in: 1 }, 16876, "Missing 'vars' parameter to $let"],
  ['without-in', { vars: {} }, 16877, "Missing 'in' parameter to $let"],
  ['vars-not-an-object', { vars: 1, in: 1 }, 10065, 'invalid parameter: expected an object (vars)'],
] as [string, unknown, number, string][]) {
  stageRow(`let-${id}`, { $let: arg }, ['operator:$let'], code, loc(code), message);
}
stageRow(
  'let-variable-name-upper-case',
  { $let: { vars: { A: 1 }, in: 1 } },
  ['operator:$let'],
  9,
  'FailedToParse',
  "'A' starts with an invalid character for a user variable name"
);
stageRow(
  'let-variable-name-root',
  { $let: { vars: { ROOT: 1 }, in: 1 } },
  ['operator:$let'],
  9,
  'FailedToParse',
  "'ROOT' starts with an invalid character for a user variable name"
);
stageRow(
  'let-unknown-operator-in-vars',
  { $let: { vars: { a: { $nope: 1 } }, in: 1 } },
  ['operator:$let'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
exprRow(
  'let-without-in',
  { $let: { vars: {} } },
  ['operator:$let'],
  16877,
  loc(16877),
  "Missing 'in' parameter to $let"
);

// $map
for (const [id, arg, code, message] of [
  ['not-an-object', '$a', 16878, '$map only supports an object as its argument'],
  ['unknown-parameter', { input: '$a', in: 1, z: 1 }, 16879, 'Unrecognized parameter to $map: z'],
  ['without-input', { as: 'e', in: 1 }, 16880, "Missing 'input' parameter to $map"],
  ['without-in', { input: '$a' }, 16882, "Missing 'in' parameter to $map"],
] as [string, unknown, number, string][]) {
  stageRow(`map-${id}`, { $map: arg }, ['operator:$map'], code, loc(code), message);
}
stageRow(
  'map-as-upper-case',
  { $map: { input: '$a', as: 'E', in: 1 } },
  ['operator:$map'],
  9,
  'FailedToParse',
  "'E' starts with an invalid character for a user variable name"
);
stageRow(
  'map-as-field-path',
  { $map: { input: '$a', as: '$a', in: 1 } },
  ['operator:$map'],
  9,
  'FailedToParse',
  "'$a' starts with an invalid character for a user variable name"
);
stageRow(
  'map-as-not-a-string',
  { $map: { input: '$a', as: 1, in: 1 } },
  ['operator:$map'],
  9,
  'FailedToParse',
  'empty variable names are not allowed'
);
exprRow(
  'map-without-in',
  { $map: { input: '$a' } },
  ['operator:$map'],
  16882,
  loc(16882),
  "Missing 'in' parameter to $map"
);

// $filter
for (const [id, arg, code, message] of [
  ['not-an-object', '$a', 28646, '$filter only supports an object as its argument'],
  [
    'unknown-parameter',
    { input: '$a', cond: true, z: 1 },
    28647,
    'Unrecognized parameter to $filter: z',
  ],
  ['without-input', { cond: true }, 28648, "Missing 'input' parameter to $filter"],
  ['without-cond', { input: '$a' }, 28650, "Missing 'cond' parameter to $filter"],
] as [string, unknown, number, string][]) {
  stageRow(`filter-${id}`, { $filter: arg }, ['operator:$filter'], code, loc(code), message);
}
stageRow(
  'filter-as-upper-case',
  { $filter: { input: '$a', as: 'A', cond: true } },
  ['operator:$filter'],
  9,
  'FailedToParse',
  "'A' starts with an invalid character for a user variable name"
);
exprRow(
  'filter-without-cond',
  { $filter: { input: '$a' } },
  ['operator:$filter'],
  28650,
  loc(28650),
  "Missing 'cond' parameter to $filter"
);

// $reduce
for (const [id, arg, code, message] of [
  ['not-an-object', '$a', 40075, '$reduce requires an object as an argument, found: string'],
  [
    'unknown-argument',
    { input: '$a', initialValue: 0, in: 1, z: 1 },
    40076,
    '$reduce found an unknown argument: z',
  ],
  ['without-input', { initialValue: 0, in: 1 }, 40077, "$reduce requires 'input' to be specified"],
  [
    'without-initial-value',
    { input: '$a', in: 1 },
    40078,
    "$reduce requires 'initialValue' to be specified",
  ],
  ['without-in', { input: '$a', initialValue: 0 }, 40079, "$reduce requires 'in' to be specified"],
] as [string, unknown, number, string][]) {
  stageRow(`reduce-${id}`, { $reduce: arg }, ['operator:$reduce'], code, loc(code), message);
}
exprRow(
  'reduce-without-in',
  { $reduce: { input: '$a', initialValue: 0 } },
  ['operator:$reduce'],
  40079,
  loc(40079),
  "$reduce requires 'in' to be specified"
);

// ---- Family 4a: arithmetic, comparison and boolean operators (MAN-89) ----------------------
//
// Probed on a server, on an empty collection, in a `$project` field position and in `$expr`
// (the stage prefix and the bare message). What the server checks at parse is the argument
// count (16020, or 28667 for `$round`/`$trunc`), `$rand`'s argument, and the children of every
// operator (an unknown operator, an undefined variable, a bad path). What it leaves to the
// document: the type of a value, a zero divisor or modulus, a non-positive `$log` argument,
// the precision of `$round`/`$trunc`; those stay in the handlers. A CONSTANT argument that is
// wrong (`{$sqrt: -1}`, `{$abs: [[1]]}`) is refused when the pipeline is optimized, which is
// MAN-48; every row here uses a field path.

const arityMessage = (op: string, expected: number, passed: number): string =>
  `Expression ${op} takes exactly ${expected} arguments. ${passed} were passed in.`;
const argCount = (arg: unknown): number => (Array.isArray(arg) ? arg.length : 1);

/** One wrong-arity argument per operator, in a stage's field position and in `$expr`. */
function arityRows(
  ops: readonly string[],
  expected: number,
  wrong: readonly (readonly [string, unknown])[]
): void {
  for (const op of ops) {
    for (const [label, arg] of wrong) {
      const message = arityMessage(op, expected, argCount(arg));
      stageRow(
        `${op.slice(1)}-${label}`,
        { [op]: arg },
        [`operator:${op}`],
        16020,
        loc(16020),
        message
      );
      exprRow(
        `${op.slice(1)}-${label}`,
        { [op]: arg },
        [`operator:${op}`],
        16020,
        loc(16020),
        message
      );
    }
  }
}
/** Operators that take between `min` and `max` arguments (28667). */
function rangeRows(
  ops: readonly string[],
  min: number,
  max: number,
  wrong: readonly (readonly [string, unknown])[]
): void {
  for (const op of ops) {
    for (const [label, arg] of wrong) {
      const message = `Expression ${op} takes at least ${min} arguments, and at most ${max}, but ${argCount(arg)} were passed in.`;
      const id = `${op.slice(1)}-${label}`;
      stageRow(id, { [op]: arg }, [`operator:${op}`], 28667, loc(28667), message);
      exprRow(id, { [op]: arg }, [`operator:${op}`], 28667, loc(28667), message);
    }
  }
}
arityRows(['$abs', '$ceil', '$floor', '$exp', '$ln', '$log10', '$sqrt', '$not'], 1, [
  ['no-arguments', []],
  ['two-arguments', ['$a', '$b']],
]);
arityRows(
  [
    '$subtract',
    '$divide',
    '$mod',
    '$pow',
    '$log',
    '$eq',
    '$ne',
    '$gt',
    '$gte',
    '$lt',
    '$lte',
    '$cmp',
  ],
  2,
  [
    ['one-argument', ['$a']],
    ['bare-argument', '$a'],
    ['three-arguments', ['$a', '$b', '$c']],
  ]
);
// An empty array is the other count the server names, for the operators that are not variadic.
for (const op of ['$subtract', '$divide', '$eq', '$cmp']) {
  stageRow(
    `${op.slice(1)}-no-arguments`,
    { [op]: [] },
    [`operator:${op}`],
    16020,
    loc(16020),
    arityMessage(op, 2, 0)
  );
}
rangeRows(['$round', '$trunc'], 1, 2, [
  ['no-arguments', []],
  ['three-arguments', ['$a', '$b', '$c']],
]);
for (const [label, arg, code, message] of [
  ['not-an-object', 1, 10065, 'invalid parameter: expected an object ($rand)'],
  ['field-path', '$a', 10065, 'invalid parameter: expected an object ($rand)'],
  ['object-with-a-field', { a: 1 }, 3040501, '$rand does not currently accept arguments'],
  ['array-with-an-element', [1], 3040501, '$rand does not currently accept arguments'],
] as const) {
  stageRow(`rand-${label}`, { $rand: arg }, ['operator:$rand'], code, loc(code), message);
  exprRow(`rand-${label}`, { $rand: arg }, ['operator:$rand'], code, loc(code), message);
}

// The variadic operators have no argument check of their own, but their operands are parsed.
for (const op of ['$add', '$multiply', '$and', '$or']) {
  stageRow(
    `${op.slice(1)}-undefined-variable`,
    { [op]: ['$a', '$$no'] },
    [`operator:${op}`],
    17276,
    loc(17276),
    NO
  );
  exprRow(
    `${op.slice(1)}-undefined-variable`,
    { [op]: ['$a', '$$no'] },
    [`operator:${op}`],
    17276,
    loc(17276),
    NO
  );
  stageRow(
    `${op.slice(1)}-unknown-operator-in-argument`,
    { [op]: ['$a', { $nope: 1 }] },
    [`operator:${op}`],
    168,
    'InvalidPipelineOperator',
    "Unrecognized expression '$nope'"
  );
}
// A bare argument is one operand, as on the server.
stageRow(
  'and-bare-argument-is-parsed',
  { $and: { $not: [] } },
  ['operator:$and', 'operator:$not'],
  16020,
  loc(16020),
  arityMessage('$not', 1, 0)
);
stageRow(
  'or-bare-argument-is-parsed',
  { $or: { $not: [] } },
  ['operator:$or', 'operator:$not'],
  16020,
  loc(16020),
  arityMessage('$not', 1, 0)
);
stageRow(
  'add-bare-argument-is-parsed',
  { $add: { $abs: [] } },
  ['operator:$add', 'operator:$abs'],
  16020,
  loc(16020),
  arityMessage('$abs', 1, 0)
);

// An operand is parsed whatever its position, its operator and its siblings.
stageRow('abs-undefined-variable', { $abs: '$$no' }, ['operator:$abs'], 17276, loc(17276), NO);
stageRow('not-undefined-variable', { $not: '$$no' }, ['operator:$not'], 17276, loc(17276), NO);
stageRow(
  'round-undefined-variable-in-precision',
  { $round: ['$a', '$$no'] },
  ['operator:$round'],
  17276,
  loc(17276),
  NO
);
stageRow(
  'trunc-undefined-variable-in-precision',
  { $trunc: ['$a', '$$no'] },
  ['operator:$trunc'],
  17276,
  loc(17276),
  NO
);
stageRow(
  'eq-unknown-operator-in-argument',
  { $eq: ['$a', { $nope: 1 }] },
  ['operator:$eq'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
stageRow(
  'divide-unknown-operator-in-argument',
  { $divide: ['$a', { $nope: 1 }] },
  ['operator:$divide'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
stageRow(
  'abs-bad-path',
  { $abs: '$a..' },
  ['operator:$abs'],
  40353,
  loc(40353),
  "FieldPath must not end with a '.'."
);
stageRow(
  'eq-two-expressions-in-one-object',
  { $eq: ['$a', { $b: 1, $c: 2 }] },
  ['operator:$eq'],
  15983,
  loc(15983),
  'An object representing an expression must have exactly one field: { $b: 1, $c: 2 }'
);

// Nesting: in an untaken branch, a binder's body and inside each other.
stageRow(
  'divide-in-untaken-cond-branch',
  { $cond: [true, 1, { $divide: ['$a'] }] },
  ['operator:$cond', 'operator:$divide'],
  16020,
  loc(16020),
  arityMessage('$divide', 2, 1)
);
stageRow(
  'abs-in-ifNull-default',
  { $ifNull: ['$a', { $abs: [] }] },
  ['operator:$ifNull', 'operator:$abs'],
  16020,
  loc(16020),
  arityMessage('$abs', 1, 0)
);
stageRow(
  'mod-in-map-body',
  { $map: { input: '$arr', as: 'e', in: { $mod: ['$$e'] } } },
  ['operator:$map', 'operator:$mod'],
  16020,
  loc(16020),
  arityMessage('$mod', 2, 1)
);
stageRow(
  'abs-in-let-body',
  { $let: { vars: { v: '$a' }, in: { $abs: ['$$v', '$$v'] } } },
  ['operator:$let', 'operator:$abs'],
  16020,
  loc(16020),
  arityMessage('$abs', 1, 2)
);
stageRow(
  'undefined-variable-beside-a-bound-one',
  { $let: { vars: { v: '$a' }, in: { $add: ['$$v', '$$w'] } } },
  ['operator:$let', 'operator:$add'],
  17276,
  loc(17276),
  'Use of undefined variable: w'
);
stageRow(
  'not-in-or-in-and',
  { $and: [{ $or: [{ $not: [] }] }] },
  ['operator:$and', 'operator:$or', 'operator:$not'],
  16020,
  loc(16020),
  arityMessage('$not', 1, 0)
);
stageRow(
  'eq-in-not',
  { $not: [{ $eq: ['$a'] }] },
  ['operator:$not', 'operator:$eq'],
  16020,
  loc(16020),
  arityMessage('$eq', 2, 1)
);
for (const stage of ['$addFields', '$set'] as const) {
  stageRow(
    'abs-no-arguments',
    { $abs: [] },
    ['operator:$abs'],
    16020,
    loc(16020),
    arityMessage('$abs', 1, 0),
    stage
  );
  stageRow(
    'gt-one-argument',
    { $gt: ['$a'] },
    ['operator:$gt'],
    16020,
    loc(16020),
    arityMessage('$gt', 2, 1),
    stage
  );
}
exprRow(
  'eq-in-untaken-cond-branch',
  { $cond: [true, 1, { $eq: ['$a'] }] },
  ['operator:$cond', 'operator:$eq'],
  16020,
  loc(16020),
  arityMessage('$eq', 2, 1)
);
add({
  id: 'expr/abs-no-arguments-in-or-branch',
  entry: 'find',
  operand: { $or: [{ a: 1 }, { $expr: { $abs: [] } }] },
  covers: ['top:$expr', 'top:$or', 'operator:$abs'],
  expected: cmd(16020, loc(16020), arityMessage('$abs', 1, 0)),
});
add({
  id: 'update-pipeline/$set/abs-no-arguments',
  entry: 'updatePipeline',
  operand: [{ $set: { x: { $abs: [] } } }],
  covers: ['stage:$set', 'operator:$abs'],
  expected: write(16020, `Invalid $set :: caused by :: ${arityMessage('$abs', 1, 0)}`),
});

// ---- Family 4b: string and regex operators (MAN-90) ----------------------------------------
//
// Probed on a server (mongod 8.2.4 locally, mongo:8.3 in CI), on an empty collection, in a
// `$project` field position and in `$expr`. What the server checks at parse is the argument
// count (16020; 28667 for `$indexOfCP`/`$indexOfBytes`; 50723 for `$toString`), the shape of
// the named-parameter operators (`$trim` family 50694-50696, `$regex*` 51103 and 31022-31024,
// `$replaceOne`/`$replaceAll` 51747-51751) and the children of every operator. What it leaves
// to the document, so it stays in the handlers: the type of a value. A CONSTANT argument that
// is wrong (a regex that does not compile, `{$toUpper: {}}`, an `options` that is not a
// string) is refused when the pipeline is optimized, under "Failed to optimize pipeline", which
// is MAN-48; every row here uses a field path. `$concat` has no argument check of its own:
// its row proves its children are parsed.

const UNARY_STRING = ['$toUpper', '$toLower', '$strLenCP', '$strLenBytes'];
arityRows(UNARY_STRING, 1, [
  ['no-arguments', []],
  ['two-arguments', ['$a', '$b']],
]);
arityRows(['$substrCP', '$substrBytes'], 3, [
  ['one-argument', ['$a']],
  ['bare-argument', '$a'],
  ['four-arguments', ['$a', '$b', '$c', '$d']],
]);
arityRows(['$strcasecmp', '$split'], 2, [
  ['one-argument', ['$a']],
  ['bare-argument', '$a'],
  ['three-arguments', ['$a', '$b', '$c']],
]);
rangeRows(['$indexOfCP', '$indexOfBytes'], 2, 4, [
  ['one-argument', ['$a']],
  ['bare-argument', '$a'],
  ['five-arguments', ['$a', '$b', '$c', '$d', '$e']],
]);
for (const [label, arg] of [
  ['no-arguments', []],
  ['two-arguments', ['$a', '$b']],
] as const) {
  const message = `$toString requires a single argument, got ${argCount(arg)}`;
  stageRow(
    `toString-${label}`,
    { $toString: arg },
    ['operator:$toString'],
    50723,
    loc(50723),
    message
  );
  exprRow(
    `toString-${label}`,
    { $toString: arg },
    ['operator:$toString'],
    50723,
    loc(50723),
    message
  );
}

/** The named-parameter operators: the argument must be an object with the right names. */
function namedRows(
  ops: readonly string[],
  shape: (op: string) => [string, unknown, number, string][]
): void {
  for (const op of ops) {
    for (const [label, arg, code, message] of shape(op)) {
      stageRow(
        `${op.slice(1)}-${label}`,
        { [op]: arg },
        [`operator:${op}`],
        code,
        loc(code),
        message
      );
      exprRow(
        `${op.slice(1)}-${label}`,
        { [op]: arg },
        [`operator:${op}`],
        code,
        loc(code),
        message
      );
    }
  }
}
namedRows(['$trim', '$ltrim', '$rtrim'], (op) => [
  ['bare-argument', '$a', 50696, `${op} only supports an object as an argument, found string`],
  ['array-argument', ['$a'], 50696, `${op} only supports an object as an argument, found array`],
  ['number-argument', 1, 50696, `${op} only supports an object as an argument, found int`],
  ['no-input', {}, 50695, `${op} requires an 'input' field`],
  ['chars-without-input', { chars: '$a' }, 50695, `${op} requires an 'input' field`],
  ['unknown-argument', { input: '$a', x: 1 }, 50694, `${op} found an unknown argument: x`],
]);
namedRows(['$regexMatch', '$regexFind', '$regexFindAll'], (op) => [
  ['bare-argument', '$a', 51103, `${op} expects an object of named arguments but found: string`],
  ['no-input', {}, 31022, `${op} requires 'input' parameter`],
  ['regex-without-input', { regex: '$a' }, 31022, `${op} requires 'input' parameter`],
  ['no-regex', { input: '$a' }, 31023, `${op} requires 'regex' parameter`],
  [
    'options-without-regex',
    { input: '$a', options: 'i' },
    31023,
    `${op} requires 'regex' parameter`,
  ],
  [
    'unknown-argument',
    { input: '$a', regex: '$b', x: 1 },
    31024,
    `${op} found an unknown argument: x`,
  ],
  ['unknown-argument-first', { x: 1 }, 31024, `${op} found an unknown argument: x`],
]);
namedRows(['$replaceOne', '$replaceAll'], (op) => [
  ['bare-argument', '$a', 51751, `${op} requires an object as an argument, found: string`],
  ['no-input', {}, 51749, `${op} requires 'input' to be specified`],
  ['no-find', { input: '$a' }, 51748, `${op} requires 'find' to be specified`],
  [
    'no-replacement',
    { input: '$a', find: '$b' },
    51747,
    `${op} requires 'replacement' to be specified`,
  ],
  [
    'find-before-input',
    { find: '$b', replacement: '$c' },
    51749,
    `${op} requires 'input' to be specified`,
  ],
  [
    'replacement-without-find',
    { input: '$a', replacement: '$c' },
    51748,
    `${op} requires 'find' to be specified`,
  ],
  [
    'unknown-argument',
    { input: '$a', find: '$b', replacement: '$c', x: 1 },
    51750,
    `${op} found an unknown argument: x`,
  ],
]);

// Children: every operand of every operator is parsed, taken or not.
stageRow(
  'concat-unknown-operator-in-argument',
  { $concat: ['$a', { $nope: 1 }] },
  ['operator:$concat'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
exprRow(
  'concat-undefined-variable',
  { $concat: ['$a', '$$no'] },
  ['operator:$concat'],
  17276,
  loc(17276),
  NO
);
stageRow(
  'toUpper-bad-path',
  { $toUpper: '$a..' },
  ['operator:$toUpper'],
  40353,
  loc(40353),
  "FieldPath must not end with a '.'."
);
stageRow(
  'trim-undefined-variable-in-chars',
  { $trim: { input: '$a', chars: '$$no' } },
  ['operator:$trim'],
  17276,
  loc(17276),
  NO
);
stageRow(
  'rtrim-unknown-operator-in-input',
  { $rtrim: { input: { $nope: 1 } } },
  ['operator:$rtrim'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
stageRow(
  'regexFind-undefined-variable-in-options',
  { $regexFind: { input: '$a', regex: '$b', options: '$$no' } },
  ['operator:$regexFind'],
  17276,
  loc(17276),
  NO
);
stageRow(
  'replaceAll-undefined-variable-in-replacement',
  { $replaceAll: { input: '$a', find: '$b', replacement: '$$no' } },
  ['operator:$replaceAll'],
  17276,
  loc(17276),
  NO
);
stageRow(
  'split-unknown-operator-in-argument',
  { $split: ['$a', { $nope: 1 }] },
  ['operator:$split'],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);

// Nesting: an untaken branch, a binder's body, and each other.
stageRow(
  'trim-in-untaken-cond-branch',
  { $cond: [true, 1, { $trim: '$a' }] },
  ['operator:$cond', 'operator:$trim'],
  50696,
  loc(50696),
  '$trim only supports an object as an argument, found string'
);
exprRow(
  'regexMatch-in-untaken-cond-branch',
  { $cond: [true, 1, { $regexMatch: { input: '$a' } }] },
  ['operator:$cond', 'operator:$regexMatch'],
  31023,
  loc(31023),
  "$regexMatch requires 'regex' parameter"
);
stageRow(
  'split-in-map-body',
  { $map: { input: '$arr', as: 'e', in: { $split: ['$$e'] } } },
  ['operator:$map', 'operator:$split'],
  16020,
  loc(16020),
  arityMessage('$split', 2, 1)
);
stageRow(
  'toUpper-in-let-body',
  { $let: { vars: { v: '$a' }, in: { $toUpper: ['$$v', '$$v'] } } },
  ['operator:$let', 'operator:$toUpper'],
  16020,
  loc(16020),
  arityMessage('$toUpper', 1, 2)
);
stageRow(
  'replaceOne-in-concat',
  { $concat: ['$a', { $replaceOne: { input: '$a', find: '$b' } }] },
  ['operator:$concat', 'operator:$replaceOne'],
  51747,
  loc(51747),
  "$replaceOne requires 'replacement' to be specified"
);
stageRow(
  'strLenCP-in-trim-chars',
  { $trim: { input: '$a', chars: { $strLenCP: [] } } },
  ['operator:$trim', 'operator:$strLenCP'],
  16020,
  loc(16020),
  arityMessage('$strLenCP', 1, 0)
);
stageRow(
  'indexOfCP-in-regexFindAll-input',
  { $regexFindAll: { input: { $indexOfCP: ['$a'] }, regex: '$b' } },
  ['operator:$regexFindAll', 'operator:$indexOfCP'],
  28667,
  loc(28667),
  'Expression $indexOfCP takes at least 2 arguments, and at most 4, but 1 were passed in.'
);
for (const stage of ['$addFields', '$set'] as const) {
  stageRow(
    'toUpper-no-arguments',
    { $toUpper: [] },
    ['operator:$toUpper'],
    16020,
    loc(16020),
    arityMessage('$toUpper', 1, 0),
    stage
  );
  stageRow(
    'replaceOne-no-find',
    { $replaceOne: { input: '$a' } },
    ['operator:$replaceOne'],
    51748,
    loc(51748),
    "$replaceOne requires 'find' to be specified",
    stage
  );
}
add({
  id: 'expr/toUpper-no-arguments-in-or-branch',
  entry: 'find',
  operand: { $or: [{ a: 1 }, { $expr: { $toUpper: [] } }] },
  covers: ['top:$expr', 'top:$or', 'operator:$toUpper'],
  expected: cmd(16020, loc(16020), arityMessage('$toUpper', 1, 0)),
});
add({
  id: 'update-pipeline/$set/toUpper-no-arguments',
  entry: 'updatePipeline',
  operand: [{ $set: { x: { $toUpper: [] } } }],
  covers: ['stage:$set', 'operator:$toUpper'],
  expected: write(16020, `Invalid $set :: caused by :: ${arityMessage('$toUpper', 1, 0)}`),
});

// ---- Stage arguments and nested pipelines (MAN-95): the rows that were known-red -------------------------------------

add({
  id: 'stage/$match/in-not-array',
  entry: 'aggregate',
  operand: [{ $match: IN_BAD }],
  covers: ['stage:$match', 'matcher:$in'],
  expected: BAD_VALUE(NOT_ARRAY),
});
add({
  id: 'stage/$lookup/pipeline-bad-filter',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $match: IN_BAD }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$match'],
  expected: BAD_VALUE(NOT_ARRAY),
  note: 'empty outer input: no document ever runs the inner pipeline',
});
add({
  id: 'stage/$facet/bad-filter',
  entry: 'aggregate',
  operand: [{ $facet: { f: [{ $match: IN_BAD }] } }],
  covers: ['stage:$facet', 'stage:$match'],
  expected: BAD_VALUE(NOT_ARRAY),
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
  note: 'green since MAN-94: the accumulator check is family 4f and `$group` calls it before any document',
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
  note: 'green since MAN-91, kept green by MAN-96: the update command prepares its stages with the walk aggregate makes, which reaches $arrayElemAt',
});
add({
  id: 'update-pipeline/$set/unknown-operator',
  entry: 'updatePipeline',
  operand: [{ $set: { x: { $nope: 1 } } }],
  covers: ['stage:$set'],
  expected: write(168, "Invalid $set :: caused by :: Unrecognized expression '$nope'"),
  note: 'green since MAN-88, kept green by MAN-96: the update command prepares its stages with the walk aggregate makes, which raises it',
});

// MAN-96 (piece 11): the same malformed update pipeline through every entry point that takes
// one. The expression error is a write error (no `codeName` on `updateOne`, one on
// `findOneAndUpdate`, one `writeErrors` entry on an ordered `bulkWrite`); a malformed stage
// envelope fails the whole command; and an update pipeline is parsed before the filter.
const UPDATE_EXPRESSION = [{ $set: { x: { $arrayElemAt: [[1]] } } }];
const UPDATE_EXPRESSION_MESSAGE =
  'Invalid $set :: caused by :: Expression $arrayElemAt takes exactly 2 arguments. 1 were passed in.';
add({
  id: 'update-pipeline/$set/arrayElemAt-one-argument/findOneAndUpdate',
  entry: 'findOneAndUpdatePipeline',
  operand: UPDATE_EXPRESSION,
  covers: ['stage:$set', 'operator:$arrayElemAt'],
  expected: cmd(16020, 'Location16020', UPDATE_EXPRESSION_MESSAGE),
});
add({
  id: 'update-pipeline/$set/arrayElemAt-one-argument/bulkWrite',
  entry: 'bulkWriteUpdatePipeline',
  operand: UPDATE_EXPRESSION,
  covers: ['stage:$set', 'operator:$arrayElemAt'],
  expected: {
    name: 'MongoBulkWriteError',
    code: 16020,
    message: UPDATE_EXPRESSION_MESSAGE,
    writeErrors: [{ index: 0, code: 16020, errmsg: UPDATE_EXPRESSION_MESSAGE }],
  },
  note: 'ordered: the update is first, so no document exists for it on an absent or empty collection; the inserts after it did not run',
});
add({
  id: 'update-pipeline/$set/arrayElemAt-one-argument/beats-filter',
  entry: 'updatePipelineBeforeFilter',
  operand: UPDATE_EXPRESSION,
  covers: ['stage:$set', 'operator:$arrayElemAt'],
  expected: write(16020, UPDATE_EXPRESSION_MESSAGE),
  note: 'the filter { a: { $in: 1 } } is malformed too (finding-b25d2d7d)',
});
add({
  id: 'update-pipeline/$project/empty-specification',
  entry: 'updatePipeline',
  operand: [{ $project: {} }],
  covers: ['stage:$project'],
  expected: write(
    51272,
    'Invalid $project :: caused by :: projection specification must have at least one field'
  ),
  note: 'a stage specification check, not an expression: the command parses it (MAN-96)',
});
add({
  id: 'update-pipeline/$project/mixed-modes',
  entry: 'updatePipeline',
  operand: [{ $project: { a: 1, b: 0 } }],
  covers: ['stage:$project'],
  expected: write(
    31254,
    'Invalid $project :: caused by :: Cannot do exclusion on field b in inclusion projection'
  ),
});
const TWO_FIELDS = [{ $set: { x: 1 }, $unset: 'y' }];
const TWO_FIELDS_MESSAGE = 'A pipeline stage specification object must contain exactly one field.';
const UNKNOWN_STAGE = [{ $set: { x: 1 } }, { $nope: 1 }];
const UNKNOWN_STAGE_MESSAGE = "Unrecognized pipeline stage name: '$nope'";
const NOT_OBJECT = [{ $set: { x: 1 } }, 5];
const NOT_OBJECT_MESSAGE = "Each element of the 'pipeline' array must be an object";
for (const [name, operand, code, codeName, message] of [
  ['two-fields', TWO_FIELDS, 40323, 'Location40323', TWO_FIELDS_MESSAGE],
  ['unknown-stage', UNKNOWN_STAGE, 40324, 'Location40324', UNKNOWN_STAGE_MESSAGE],
  ['not-object', NOT_OBJECT, 14, 'TypeMismatch', NOT_OBJECT_MESSAGE],
] as const) {
  const covers = ['stage:$set'];
  add({
    id: `update-pipeline/envelope/${name}/updateOne`,
    entry: 'updatePipeline',
    operand,
    covers,
    expected: cmd(code, codeName, message),
  });
  add({
    id: `update-pipeline/envelope/${name}/findOneAndUpdate`,
    entry: 'findOneAndUpdatePipeline',
    operand,
    covers,
    expected: cmd(code, codeName, message),
  });
  add({
    id: `update-pipeline/envelope/${name}/bulkWrite`,
    entry: 'bulkWriteUpdatePipeline',
    operand,
    covers,
    expected: { name: 'MongoBulkWriteError', code, codeName, message, writeErrors: [] },
    note: 'a command-level failure: the error keeps its codeName and has no write errors',
  });
}

// ---- Family 4c: array, set and object-array operators (MAN-91) ------------------------------
//
// Probed on a server (mongod 8.2.4 locally, mongo:8.3 in CI), on an empty collection, in a
// `$project` field position and in `$expr`. What the server checks at parse is the argument
// count (16020; 28667 for `$slice`, `$range` and `$indexOfArray`; 17045 for `$setEquals`), the
// shape of the named-parameter operators (`$firstN` family 5787801/5787900-5787907, `$zip`
// 34460-34467, `$sortArray` 2942500-2942507) and the children of every operator. What it leaves
// to the document, so it stays in the handlers: the type of a value (`$size: '$a'` on a number,
// `n` of `$firstN`, a `$range` step of 0). A CONSTANT argument of the wrong type
// (`{$size: 1}`, `{$setUnion: {a: 1}}`) is refused when the pipeline is optimized, under
// "Failed to optimize pipeline", which is MAN-48; every row here uses a field path. A bare
// argument is a one-element list for the fixed-arity operators, and `$concatArrays`,
// `$setUnion` and `$setIntersection` take any number, so their rows prove their children are
// parsed.

arityRows(
  [
    '$size',
    '$first',
    '$last',
    '$isArray',
    '$reverseArray',
    '$arrayToObject',
    '$objectToArray',
    '$allElementsTrue',
    '$anyElementTrue',
  ],
  1,
  [
    ['no-arguments', []],
    ['two-arguments', ['$a', '$b']],
  ]
);
arityRows(['$arrayElemAt', '$in', '$setDifference', '$setIsSubset'], 2, [
  ['one-argument', ['$a']],
  ['bare-argument', '$a'],
  ['three-arguments', ['$a', '$b', '$c']],
]);

rangeRows(['$slice', '$range'], 2, 3, [
  ['one-argument', ['$a']],
  ['bare-argument', '$a'],
  ['four-arguments', ['$a', '$b', '$c', '$d']],
]);
rangeRows(['$indexOfArray'], 2, 4, [
  ['one-argument', ['$a']],
  ['bare-argument', '$a'],
  ['five-arguments', ['$a', '$b', '$c', '$d', '$e']],
]);
for (const [label, arg] of [
  ['no-arguments', []],
  ['one-argument', ['$a']],
  ['bare-argument', '$a'],
] as const) {
  const message = `$setEquals needs at least two arguments had: ${argCount(arg)}`;
  stageRow(
    `setEquals-${label}`,
    { $setEquals: arg },
    ['operator:$setEquals'],
    17045,
    loc(17045),
    message
  );
  exprRow(
    `setEquals-${label}`,
    { $setEquals: arg },
    ['operator:$setEquals'],
    17045,
    loc(17045),
    message
  );
}

/** The children of an operator are parsed: an unknown operator, and an undefined variable. */
function childRows(op: string, wrap: (child: unknown) => unknown, tag = ''): void {
  for (const [label, child, code, codeName, message] of [
    [
      'unknown-operator-child',
      { $nope: 1 },
      168,
      'InvalidPipelineOperator',
      "Unrecognized expression '$nope'",
    ],
    ['undefined-variable-child', '$$no', 17276, loc(17276), NO],
  ] as const) {
    const id = `${op.slice(1)}${tag === '' ? '' : `-${tag}`}-${label}`;
    stageRow(id, { [op]: wrap(child) }, [`operator:${op}`], code, codeName, message);
    exprRow(id, { [op]: wrap(child) }, [`operator:${op}`], code, codeName, message);
  }
}
for (const op of ['$concatArrays', '$setUnion', '$setIntersection', '$setEquals']) {
  childRows(op, (child) => ['$a', child]);
}
childRows('$size', (child) => child);
childRows('$arrayElemAt', (child) => ['$a', child]);
childRows('$slice', (child) => ['$a', 1, child]);
childRows('$indexOfArray', (child) => ['$a', 1, 0, child]);
childRows('$range', (child) => [0, child]);
childRows('$zip', (child) => ({ inputs: ['$a', child] }));
childRows('$sortArray', (child) => ({ input: child, sortBy: 1 }));
for (const op of ['$firstN', '$lastN', '$minN', '$maxN']) {
  childRows(op, (child) => ({ n: child, input: '$a' }));
}

/** The `{n, input}` operators: object check, unknown name, then missing `n`, missing `input`. */
for (const [op, specCode] of [
  ['$firstN', 5787801],
  ['$lastN', 5787801],
  ['$minN', 5787900],
  ['$maxN', 5787900],
] as const) {
  for (const [label, arg, code, message] of [
    ['bare-argument', '$a', specCode, `specification must be an object; found ${op}: "$a"`],
    ['array-argument', ['$a'], specCode, `specification must be an object; found ${op}: [ "$a" ]`],
    ['number-argument', 1, specCode, `specification must be an object; found ${op}: 1`],
    ['empty-object', {}, 5787906, "Missing value for 'n'"],
    ['no-n', { input: '$a' }, 5787906, "Missing value for 'n'"],
    ['no-input', { n: '$a' }, 5787907, "Missing value for 'input'"],
    [
      'unknown-argument',
      { n: '$a', input: '$b', x: 1 },
      5787901,
      "Unknown argument for 'n' operator: x",
    ],
    ['unknown-argument-only', { x: 1 }, 5787901, "Unknown argument for 'n' operator: x"],
  ] as const) {
    const id = `${op.slice(1)}-${label}`;
    stageRow(id, { [op]: arg }, [`operator:${op}`], code, loc(code), message);
    exprRow(id, { [op]: arg }, [`operator:${op}`], code, loc(code), message);
  }
}

namedRows(['$zip'], () => [
  ['bare-argument', '$a', 34460, '$zip only supports an object as an argument, found string'],
  ['array-argument', ['$a'], 34460, '$zip only supports an object as an argument, found array'],
  ['empty-object', {}, 34465, '$zip requires at least one input array'],
  ['empty-inputs', { inputs: [] }, 34465, '$zip requires at least one input array'],
  ['unknown-argument', { inputs: ['$a'], x: 1 }, 34464, '$zip found an unknown argument: x'],
  [
    'inputs-not-array',
    { inputs: '$a' },
    34461,
    'inputs must be an array of expressions, found string',
  ],
  [
    'inputs-object',
    { inputs: { x: 1 } },
    34461,
    'inputs must be an array of expressions, found object',
  ],
  ['inputs-null', { inputs: null }, 34461, 'inputs must be an array of expressions, found null'],
  [
    'defaults-not-array',
    { inputs: ['$a'], useLongestLength: true, defaults: '$b' },
    34462,
    'defaults must be an array of expressions, found string',
  ],
  [
    'use-longest-length-not-bool',
    { inputs: ['$a'], useLongestLength: '$b' },
    34463,
    'useLongestLength must be a bool, found object',
  ],
  [
    'defaults-without-use-longest-length',
    { inputs: ['$a'], defaults: ['$b'] },
    34466,
    'cannot specify defaults unless useLongestLength is true',
  ],
  [
    'defaults-with-use-longest-length-false',
    { inputs: ['$a'], useLongestLength: false, defaults: ['$b'] },
    34466,
    'cannot specify defaults unless useLongestLength is true',
  ],
  [
    'defaults-length-differs',
    { inputs: ['$a', '$b'], useLongestLength: true, defaults: ['$c'] },
    34467,
    'defaults and inputs must have the same length',
  ],
  ['unknown-before-bad-inputs', { x: 1, inputs: 1 }, 34464, '$zip found an unknown argument: x'],
]);

const SORT_BY_ELEMENT = 'BadValue: The sort element value must be either 1 or -1';
namedRows(['$sortArray'], () => [
  ['bare-argument', '$a', 2942500, '$sortArray requires an object as an argument, found: string'],
  ['array-argument', ['$a'], 2942500, '$sortArray requires an object as an argument, found: array'],
  ['empty-object', {}, 2942502, "$sortArray requires 'input' to be specified"],
  ['no-input', { sortBy: 1 }, 2942502, "$sortArray requires 'input' to be specified"],
  ['no-sort-by', { input: '$a' }, 2942503, "$sortArray requires 'sortBy' to be specified"],
  [
    'unknown-argument',
    { input: '$a', sortBy: 1, x: 1 },
    2942501,
    '$sortArray found an unknown argument: x',
  ],
  [
    'sort-by-zero',
    { input: '$a', sortBy: 0 },
    2942506,
    'The $sort element value must be either 1 or -1',
  ],
  [
    'sort-by-two',
    { input: '$a', sortBy: 2 },
    2942506,
    'The $sort element value must be either 1 or -1',
  ],
  [
    'sort-by-fraction',
    { input: '$a', sortBy: 0.5 },
    2942506,
    'The $sort element value must be either 1 or -1',
  ],
  [
    'sort-by-checked-before-input-is-missing',
    { sortBy: 0 },
    2942506,
    'The $sort element value must be either 1 or -1',
  ],
  [
    'sort-by-string',
    { input: '$a', sortBy: 'x' },
    2942507,
    'The $sort is invalid: use 1/-1 to sort the whole element, or {field:1/-1} to sort embedded fields',
  ],
  [
    'sort-by-null',
    { input: '$a', sortBy: null },
    2942507,
    'The $sort is invalid: use 1/-1 to sort the whole element, or {field:1/-1} to sort embedded fields',
  ],
  [
    'sort-by-array',
    { input: '$a', sortBy: [1] },
    2942507,
    'The $sort is invalid: use 1/-1 to sort the whole element, or {field:1/-1} to sort embedded fields',
  ],
  [
    'sort-by-empty-object',
    { input: '$a', sortBy: {} },
    2942505,
    'BadValue: The sort pattern is empty when it should be a set of fields.',
  ],
  ['sort-by-field-direction-two', { input: '$a', sortBy: { x: 2 } }, 2942505, SORT_BY_ELEMENT],
  [
    'sort-by-field-direction-string',
    { input: '$a', sortBy: { x: 'asc' } },
    2942505,
    SORT_BY_ELEMENT,
  ],
  ['sort-by-field-direction-true', { input: '$a', sortBy: { x: true } }, 2942505, SORT_BY_ELEMENT],
  ['sort-by-field-direction-null', { input: '$a', sortBy: { x: null } }, 2942505, SORT_BY_ELEMENT],
  ['sort-by-second-field-bad', { input: '$a', sortBy: { x: 1, y: 2 } }, 2942505, SORT_BY_ELEMENT],
  [
    'sort-by-empty-field-name',
    { input: '$a', sortBy: { '': 1 } },
    2942505,
    'BadValue: The sort field cannot be empty',
  ],
  [
    'sort-by-empty-part',
    { input: '$a', sortBy: { 'a..b': 1 } },
    2942505,
    'BadValue: The sort field is a dotted field but has an empty part: a..b',
  ],
  [
    'sort-by-trailing-dot',
    { input: '$a', sortBy: { 'x.': 1 } },
    2942505,
    'BadValue: The sort field is a dotted field but has an empty part: x.',
  ],
  ['sort-by-direction-before-name', { input: '$a', sortBy: { 'x.': 2 } }, 2942505, SORT_BY_ELEMENT],
  [
    'unknown-before-bad-sort-by',
    { x: 1, input: '$a', sortBy: 0 },
    2942501,
    '$sortArray found an unknown argument: x',
  ],
]);

// The untaken branch of a $cond is parsed, for an operator of this family.
for (const [label, expr, code, message] of [
  ['size', { $size: [] }, 16020, arityMessage('$size', 1, 0)],
  [
    'zip',
    { $zip: { inputs: ['$a'], defaults: ['$b'] } },
    34466,
    'cannot specify defaults unless useLongestLength is true',
  ],
  ['firstN', { $firstN: { input: '$a' } }, 5787906, "Missing value for 'n'"],
] as const) {
  stageRow(
    `${label}-in-untaken-cond-branch`,
    { $cond: [true, 1, expr] },
    ['operator:$cond', `operator:$${label}`],
    code,
    loc(code),
    message
  );
}

// ---- Family 4d: date operators (MAN-92) -----------------------------------------------------
//
// Probed on a server (mongod 8.2.4 locally, mongo:8.3 in CI), on an empty collection, in a
// `$project` field position and in `$expr`. What the server checks at parse is the shape of the
// argument (an array of one, a bare expression or `{date, timezone}` for the extractors, 40535-40539
// and 40536; an object with the right names for the others), which names are present, and the
// children of every operator. What it leaves to the document, so it stays in the handlers: the
// type of a value (`amount`, `year`, `format`, `iso8601`, a date). A CONSTANT argument that is
// wrong (a `unit` that is not a time unit, a `timezone` that does not exist, `startOfWeek`, a
// `year` that is not an integer) is refused when the pipeline is optimized, under "Failed to
// optimize pipeline", which is MAN-48; the format string is only read per document. Every row
// here uses a field path where it names a value. MangoDB has no time zones: `timezone` is
// parsed (its operand is walked) and the handlers that never read it keep ignoring it.

for (const op of DATE_PART_OPERATORS) {
  for (const [label, arg, code, message] of [
    [
      'no-arguments',
      [],
      40536,
      `${op} accepts exactly one argument if given an array, but was given 0`,
    ],
    [
      'two-arguments',
      ['$a', '$b'],
      40536,
      `${op} accepts exactly one argument if given an array, but was given 2`,
    ],
    ['empty-object', {}, 40539, `missing 'date' argument to ${op}, provided: ${op}: {}`],
    [
      'timezone-without-date',
      { timezone: '$a' },
      40539,
      `missing 'date' argument to ${op}, provided: ${op}: { timezone: "$a" }`,
    ],
    ['unknown-argument', { date: '$a', x: 1 }, 40535, `unrecognized option to ${op}: "x"`],
    [
      'unknown-argument-before-date',
      { x: 1, date: '$a' },
      40535,
      `unrecognized option to ${op}: "x"`,
    ],
    [
      'dollar-key-beside-date',
      { date: '$a', $add: 1 },
      40535,
      `unrecognized option to ${op}: "$add"`,
    ],
  ] as const) {
    const id = `${op.slice(1)}-${label}`;
    stageRow(id, { [op]: arg }, [`operator:${op}`], code, loc(code), message);
    exprRow(id, { [op]: arg }, [`operator:${op}`], code, loc(code), message);
  }
}
for (const op of ['$year', '$isoWeekYear']) {
  childRows(op, (child) => child, 'bare');
  childRows(op, (child) => [child], 'list');
  childRows(op, (child) => ({ date: child }), 'date');
  childRows(op, (child) => ({ date: '$a', timezone: child }), 'timezone');
}

const DATE_ARITHMETIC = ['$dateAdd', '$dateSubtract'];
namedRows(DATE_ARITHMETIC, (op) => [
  ['bare-argument', '$a', 5166400, `${op} expects an object as its argument`],
  ['array-argument', ['$a'], 5166400, `${op} expects an object as its argument`],
  ['number-argument', 1, 5166400, `${op} expects an object as its argument`],
  ['null-argument', null, 5166400, `${op} expects an object as its argument`],
  ['empty-object', {}, 5166402, `${op} requires startDate, unit, and amount to be present`],
  [
    'only-start-date',
    { startDate: '$a' },
    5166402,
    `${op} requires startDate, unit, and amount to be present`,
  ],
  [
    'no-amount',
    { startDate: '$a', unit: '$b' },
    5166402,
    `${op} requires startDate, unit, and amount to be present`,
  ],
  [
    'no-unit',
    { startDate: '$a', amount: '$b' },
    5166402,
    `${op} requires startDate, unit, and amount to be present`,
  ],
  [
    'no-start-date',
    { unit: '$a', amount: '$b' },
    5166402,
    `${op} requires startDate, unit, and amount to be present`,
  ],
  [
    'unknown-argument',
    { startDate: '$a', unit: 'day', amount: '$b', x: 1 },
    5166401,
    `Unrecognized argument to ${op}: x. Expected arguments are startDate, unit, amount, and optionally timezone.`,
  ],
  [
    'unknown-argument-only',
    { x: 1 },
    5166401,
    `Unrecognized argument to ${op}: x. Expected arguments are startDate, unit, amount, and optionally timezone.`,
  ],
  [
    'dollar-key',
    { $add: ['$a', 1] },
    5166401,
    `Unrecognized argument to ${op}: $add. Expected arguments are startDate, unit, amount, and optionally timezone.`,
  ],
]);
for (const op of DATE_ARITHMETIC) {
  childRows(op, (child) => ({ startDate: child, unit: '$b', amount: '$c' }), 'startDate');
  childRows(op, (child) => ({ startDate: '$a', unit: child, amount: '$c' }), 'unit');
  childRows(op, (child) => ({ startDate: '$a', unit: '$b', amount: child }), 'amount');
  childRows(
    op,
    (child) => ({ startDate: '$a', unit: '$b', amount: '$c', timezone: child }),
    'timezone'
  );
}

namedRows(['$dateDiff'], () => [
  ['bare-argument', '$a', 5166301, '$dateDiff only supports an object as its argument'],
  ['array-argument', ['$a'], 5166301, '$dateDiff only supports an object as its argument'],
  ['null-argument', null, 5166301, '$dateDiff only supports an object as its argument'],
  ['empty-object', {}, 5166303, "Missing 'startDate' parameter to $dateDiff"],
  ['no-end-date', { startDate: '$a' }, 5166304, "Missing 'endDate' parameter to $dateDiff"],
  ['no-unit', { startDate: '$a', endDate: '$b' }, 5166305, "Missing 'unit' parameter to $dateDiff"],
  [
    'no-end-date-with-unit',
    { startDate: '$a', unit: '$b' },
    5166304,
    "Missing 'endDate' parameter to $dateDiff",
  ],
  [
    'no-start-date-with-end-date',
    { endDate: '$a', unit: '$b' },
    5166303,
    "Missing 'startDate' parameter to $dateDiff",
  ],
  [
    'only-unit',
    { unit: '$b', startOfWeek: '$c' },
    5166303,
    "Missing 'startDate' parameter to $dateDiff",
  ],
  [
    'unknown-argument',
    { startDate: '$a', endDate: '$b', unit: 'day', x: 1 },
    5166302,
    'Unrecognized argument to $dateDiff: x',
  ],
  ['unknown-argument-only', { x: 1 }, 5166302, 'Unrecognized argument to $dateDiff: x'],
  ['dollar-key', { $add: 1 }, 5166302, 'Unrecognized argument to $dateDiff: $add'],
]);
childRows('$dateDiff', (child) => ({ startDate: child, endDate: '$b', unit: '$c' }), 'startDate');
childRows('$dateDiff', (child) => ({ startDate: '$a', endDate: child, unit: '$c' }), 'endDate');
childRows('$dateDiff', (child) => ({ startDate: '$a', endDate: '$b', unit: child }), 'unit');
childRows(
  '$dateDiff',
  (child) => ({ startDate: '$a', endDate: '$b', unit: '$c', startOfWeek: child }),
  'startOfWeek'
);
childRows(
  '$dateDiff',
  (child) => ({ startDate: '$a', endDate: '$b', unit: '$c', timezone: child }),
  'timezone'
);

namedRows(['$dateFromParts'], () => [
  ['bare-argument', '$a', 40519, '$dateFromParts only supports an object as its argument'],
  ['array-argument', ['$a'], 40519, '$dateFromParts only supports an object as its argument'],
  ['null-argument', null, 40519, '$dateFromParts only supports an object as its argument'],
  [
    'empty-object',
    {},
    40516,
    "$dateFromParts requires either 'year' or 'isoWeekYear' to be present",
  ],
  [
    'no-year',
    { month: '$a' },
    40516,
    "$dateFromParts requires either 'year' or 'isoWeekYear' to be present",
  ],
  [
    'iso-week-without-iso-week-year',
    { isoWeek: '$a' },
    40516,
    "$dateFromParts requires either 'year' or 'isoWeekYear' to be present",
  ],
  [
    'iso-week-with-month-without-a-year',
    { month: '$a', isoWeek: '$b' },
    40516,
    "$dateFromParts requires either 'year' or 'isoWeekYear' to be present",
  ],
  ['unknown-argument', { year: '$a', x: 1 }, 40518, 'Unrecognized argument to $dateFromParts: x'],
  ['unknown-argument-only', { x: 1 }, 40518, 'Unrecognized argument to $dateFromParts: x'],
  [
    'unknown-argument-before-the-mix',
    { year: '$a', isoWeekYear: '$b', x: 1 },
    40518,
    'Unrecognized argument to $dateFromParts: x',
  ],
  [
    'year-and-iso-week-year',
    { year: '$a', isoWeekYear: '$b' },
    40489,
    '$dateFromParts does not allow mixing natural dates with ISO dates',
  ],
  [
    'iso-week-year-and-year',
    { isoWeekYear: '$a', year: '$b' },
    40489,
    '$dateFromParts does not allow mixing natural dates with ISO dates',
  ],
  [
    'year-and-iso-week',
    { year: '$a', isoWeek: '$b' },
    40489,
    '$dateFromParts does not allow mixing natural dates with ISO dates',
  ],
  [
    'year-and-iso-day-of-week',
    { year: '$a', isoDayOfWeek: '$b' },
    40489,
    '$dateFromParts does not allow mixing natural dates with ISO dates',
  ],
  [
    'year-month-and-iso-week',
    { year: '$a', month: '$b', isoWeek: '$c' },
    40489,
    '$dateFromParts does not allow mixing natural dates with ISO dates',
  ],
  [
    'iso-week-year-month-and-year',
    { isoWeekYear: '$a', month: '$b', year: '$c' },
    40489,
    '$dateFromParts does not allow mixing natural dates with ISO dates',
  ],
  [
    'iso-week-year-and-month',
    { isoWeekYear: '$a', month: '$b' },
    40525,
    '$dateFromParts does not allow mixing ISO dates with natural dates',
  ],
  [
    'iso-week-year-and-day',
    { isoWeekYear: '$a', day: '$b' },
    40525,
    '$dateFromParts does not allow mixing ISO dates with natural dates',
  ],
]);
for (const part of [
  'year',
  'month',
  'day',
  'hour',
  'minute',
  'second',
  'millisecond',
  'timezone',
] as const) {
  childRows('$dateFromParts', (child) => ({ year: '$a', [part]: child }), part);
}
for (const part of ['isoWeekYear', 'isoWeek', 'isoDayOfWeek'] as const) {
  childRows('$dateFromParts', (child) => ({ isoWeekYear: '$a', [part]: child }), part);
}

namedRows(['$dateToParts'], () => [
  ['bare-argument', '$a', 40524, '$dateToParts only supports an object as its argument'],
  ['array-argument', ['$a'], 40524, '$dateToParts only supports an object as its argument'],
  ['null-argument', null, 40524, '$dateToParts only supports an object as its argument'],
  ['empty-object', {}, 40522, "Missing 'date' parameter to $dateToParts"],
  ['iso8601-without-date', { iso8601: true }, 40522, "Missing 'date' parameter to $dateToParts"],
  ['timezone-without-date', { timezone: '$a' }, 40522, "Missing 'date' parameter to $dateToParts"],
  ['unknown-argument', { date: '$a', x: 1 }, 40520, 'Unrecognized argument to $dateToParts: x'],
  ['unknown-argument-only', { x: 1 }, 40520, 'Unrecognized argument to $dateToParts: x'],
  ['dollar-key', { $add: ['$a', 1] }, 40520, 'Unrecognized argument to $dateToParts: $add'],
]);
for (const part of ['date', 'timezone', 'iso8601'] as const) {
  childRows('$dateToParts', (child) => ({ date: '$a', [part]: child }), part);
}

namedRows(['$dateFromString'], () => [
  [
    'bare-argument',
    '$a',
    40540,
    '$dateFromString only supports an object as an argument, found: string',
  ],
  [
    'array-argument',
    ['$a'],
    40540,
    '$dateFromString only supports an object as an argument, found: array',
  ],
  [
    'null-argument',
    null,
    40540,
    '$dateFromString only supports an object as an argument, found: null',
  ],
  ['empty-object', {}, 40542, "Missing 'dateString' parameter to $dateFromString"],
  [
    'format-without-date-string',
    { format: '%Y' },
    40542,
    "Missing 'dateString' parameter to $dateFromString",
  ],
  [
    'unknown-argument',
    { dateString: '$a', x: 1 },
    40541,
    'Unrecognized argument to $dateFromString: x',
  ],
  ['unknown-argument-only', { x: 1 }, 40541, 'Unrecognized argument to $dateFromString: x'],
  ['dollar-key', { $literal: 1 }, 40541, 'Unrecognized argument to $dateFromString: $literal'],
]);
for (const part of ['dateString', 'format', 'timezone', 'onError', 'onNull'] as const) {
  childRows('$dateFromString', (child) => ({ dateString: '$a', [part]: child }), part);
}

namedRows(['$dateToString'], () => [
  ['bare-argument', '$a', 18629, '$dateToString only supports an object as its argument'],
  ['array-argument', ['$a'], 18629, '$dateToString only supports an object as its argument'],
  ['null-argument', null, 18629, '$dateToString only supports an object as its argument'],
  ['empty-object', {}, 18628, "Missing 'date' parameter to $dateToString"],
  ['format-without-date', { format: '%Y' }, 18628, "Missing 'date' parameter to $dateToString"],
  ['unknown-argument', { date: '$a', x: 1 }, 18534, 'Unrecognized argument to $dateToString: x'],
  ['unknown-argument-only', { x: 1 }, 18534, 'Unrecognized argument to $dateToString: x'],
  ['dollar-key', { $add: ['$a', 1] }, 18534, 'Unrecognized argument to $dateToString: $add'],
]);
for (const part of ['date', 'format', 'timezone', 'onNull'] as const) {
  childRows('$dateToString', (child) => ({ date: '$a', [part]: child }), part);
}

// The untaken branch of a $cond is parsed, for an operator of this family.
for (const [label, expr, code, message] of [
  [
    'year',
    { $year: [] },
    40536,
    '$year accepts exactly one argument if given an array, but was given 0',
  ],
  [
    'dateAdd',
    { $dateAdd: { startDate: '$a' } },
    5166402,
    '$dateAdd requires startDate, unit, and amount to be present',
  ],
  [
    'dateFromParts',
    { $dateFromParts: { year: '$a', isoWeek: '$b' } },
    40489,
    '$dateFromParts does not allow mixing natural dates with ISO dates',
  ],
] as const) {
  stageRow(
    `${label}-in-untaken-cond-branch`,
    { $cond: [true, 1, expr] },
    ['operator:$cond', `operator:$${label}`],
    code,
    loc(code),
    message
  );
}

// ---- Family 4e: type conversion, object and trigonometry operators (MAN-93) ----------------
//
// Probed on a server (mongo:8.3.18; mongod 8.2.4 agrees except that `$convert` has no `base`
// there), on an empty collection, in a `$project` field position and in `$expr`. What the
// server checks at parse is the argument count (16020 for the trigonometry operators, `$type`
// and `$isNumber`; 50723 for `$toInt` and the other `$toX`), the shape of `$convert` (an
// object, its names in key order, then a missing `input`, then a missing `to`), of `$getField`
// (an unknown name in key order, then a missing `field`, then a missing `input`) and of
// `$setField` (an object, an unknown name, then a missing `field`, `value`, `input`, in that
// order), what `$setField`'s `field` is (a constant string, checked after every operand is
// parsed), and the children of every operator. What it leaves to the document, so it stays in
// the handlers: the type and range of a value, `$getField`'s `field` type, `$convert`'s `to`.
// A CONSTANT argument that is wrong (`{$toInt: 'abc'}`, `{$asin: 5}`, `{$mergeObjects: 1}`) is
// refused when the pipeline is optimized, under "Failed to optimize pipeline", which is
// MAN-48, so every row here uses a field path. `$mergeObjects` has no argument check of its
// own: its rows prove its children are parsed.

const UNARY_TRIGONOMETRY = [
  '$sin',
  '$cos',
  '$tan',
  '$asin',
  '$acos',
  '$atan',
  '$sinh',
  '$cosh',
  '$tanh',
  '$asinh',
  '$acosh',
  '$atanh',
  '$degreesToRadians',
  '$radiansToDegrees',
];
arityRows([...UNARY_TRIGONOMETRY, '$isNumber', '$type'], 1, [
  ['no-arguments', []],
  ['two-arguments', ['$a', '$b']],
]);
arityRows(['$atan2'], 2, [
  ['no-arguments', []],
  ['one-argument', ['$a']],
  ['bare-argument', '$a'],
  ['three-arguments', ['$a', '$b', '$c']],
]);
for (const op of UNARY_TRIGONOMETRY) {
  childRows(op, (child) => child);
}
childRows('$sin', (child) => [child], 'list');
childRows('$atan2', (child) => [child, '$b'], 'first');
childRows('$atan2', (child) => ['$a', child], 'second');
for (const op of ['$isNumber', '$type']) {
  childRows(op, (child) => child);
  childRows(op, (child) => [child], 'list');
}

const CONVERSIONS = [
  '$toInt',
  '$toDouble',
  '$toBool',
  '$toDate',
  '$toDecimal',
  '$toLong',
  '$toObjectId',
];
for (const op of CONVERSIONS) {
  for (const [label, arg] of [
    ['no-arguments', []],
    ['two-arguments', ['$a', '$b']],
  ] as const) {
    const message = `${op} requires a single argument, got ${argCount(arg)}`;
    stageRow(
      `${op.slice(1)}-${label}`,
      { [op]: arg },
      [`operator:${op}`],
      50723,
      loc(50723),
      message
    );
    exprRow(
      `${op.slice(1)}-${label}`,
      { [op]: arg },
      [`operator:${op}`],
      50723,
      loc(50723),
      message
    );
  }
  childRows(op, (child) => child);
  childRows(op, (child) => [child], 'list');
}

const CONVERT = '$convert';
for (const [label, arg, message] of [
  ['bare-argument', '$a', 'string'],
  ['array-argument', ['$a'], 'array'],
  ['empty-array-argument', [], 'array'],
  ['number-argument', 1, 'int'],
  ['null-argument', null, 'null'],
] as const) {
  const text = `$convert expects an object of named arguments but found: ${message}`;
  const id = `convert-${label}`;
  stageRow(id, { [CONVERT]: arg }, ['operator:$convert'], 9, 'FailedToParse', text);
  exprRow(id, { [CONVERT]: arg }, ['operator:$convert'], 9, 'FailedToParse', text);
}
for (const [label, arg, message] of [
  ['empty-object', {}, "Missing 'input' parameter to $convert"],
  ['only-input', { input: '$a' }, "Missing 'to' parameter to $convert"],
  ['only-to', { to: 'int' }, "Missing 'input' parameter to $convert"],
  ['only-to-field', { to: '$a' }, "Missing 'input' parameter to $convert"],
  [
    'on-error-without-input',
    { to: 'int', onError: '$a', onNull: '$b' },
    "Missing 'input' parameter to $convert",
  ],
  ['unknown-argument', { input: '$a', to: 'int', x: 1 }, '$convert found an unknown argument: x'],
  ['unknown-argument-only', { x: 1 }, '$convert found an unknown argument: x'],
  ['unknown-argument-first', { x: 1, input: '$a' }, '$convert found an unknown argument: x'],
  ['unknown-argument-last', { input: '$a', x: 1 }, '$convert found an unknown argument: x'],
  ['unknown-argument-in-key-order', { y: 1, x: 1 }, '$convert found an unknown argument: y'],
  ['dollar-key', { $literal: 1 }, '$convert found an unknown argument: $literal'],
] as const) {
  const id = `convert-${label}`;
  stageRow(id, { [CONVERT]: arg }, ['operator:$convert'], 9, 'FailedToParse', message);
  exprRow(id, { [CONVERT]: arg }, ['operator:$convert'], 9, 'FailedToParse', message);
}
for (const part of ['input', 'to', 'onError', 'onNull', 'format', 'byteOrder', 'base'] as const) {
  childRows(CONVERT, (child) => ({ input: '$a', to: '$b', ...{ [part]: child } }), part);
}

namedRows(['$getField'], () => [
  ['empty-object', {}, 3041702, "$getField requires 'field' to be specified"],
  ['only-input', { input: '$a' }, 3041702, "$getField requires 'field' to be specified"],
  ['only-field', { field: 'a' }, 3041703, "$getField requires 'input' to be specified"],
  ['only-field-path', { field: '$a' }, 3041703, "$getField requires 'input' to be specified"],
  ['only-null-field', { field: null }, 3041703, "$getField requires 'input' to be specified"],
  [
    'unknown-argument',
    { field: 'a', input: '$a', x: 1 },
    3041701,
    '$getField found an unknown argument: x',
  ],
  ['unknown-argument-only', { x: 1 }, 3041701, '$getField found an unknown argument: x'],
  [
    'unknown-argument-first',
    { x: 1, field: 'a' },
    3041701,
    '$getField found an unknown argument: x',
  ],
  [
    'unknown-argument-in-key-order',
    { y: 1, x: 1 },
    3041701,
    '$getField found an unknown argument: y',
  ],
  [
    'dollar-key-after-field',
    { field: 'a', input: '$a', $literal: 1 },
    3041701,
    '$getField found an unknown argument: $literal',
  ],
  [
    'dollar-key-first-is-an-expression',
    { $literal: 'a', field: 'b' },
    15983,
    'An object representing an expression must have exactly one field: { $literal: "a", field: "b" }',
  ],
]);
childRows('$getField', (child) => child, 'short');
childRows('$getField', (child) => ({ field: child, input: '$a' }), 'field');
childRows('$getField', (child) => ({ field: 'a', input: child }), 'input');

namedRows(['$setField'], () => [
  ['bare-argument', '$a', 4161100, '$setField only supports an object as its argument'],
  ['array-argument', ['$a'], 4161100, '$setField only supports an object as its argument'],
  ['empty-array-argument', [], 4161100, '$setField only supports an object as its argument'],
  ['number-argument', 1, 4161100, '$setField only supports an object as its argument'],
  ['empty-object', {}, 4161102, "$setField requires 'field' to be specified"],
  [
    'input-and-value',
    { input: '$a', value: 1 },
    4161102,
    "$setField requires 'field' to be specified",
  ],
  ['only-field', { field: 'a' }, 4161103, "$setField requires 'value' to be specified"],
  [
    'field-and-input',
    { field: 'a', input: '$a' },
    4161103,
    "$setField requires 'value' to be specified",
  ],
  [
    'field-and-value',
    { field: 'a', value: 1 },
    4161109,
    "$setField requires 'input' to be specified",
  ],
  [
    'unknown-argument',
    { field: 'a', input: '$a', value: 1, x: 1 },
    4161101,
    '$setField found an unknown argument: x',
  ],
  ['unknown-argument-only', { x: 1 }, 4161101, '$setField found an unknown argument: x'],
  [
    'unknown-argument-first',
    { x: 1, field: 'a' },
    4161101,
    '$setField found an unknown argument: x',
  ],
  [
    'unknown-argument-in-key-order',
    { y: 1, x: 1 },
    4161101,
    '$setField found an unknown argument: y',
  ],
  ['dollar-key', { $literal: 1 }, 4161101, '$setField found an unknown argument: $literal'],
  [
    'field-path',
    { field: '$a', input: '$b', value: 1 },
    4161108,
    "'$CURRENT.a' is a field path reference which is not allowed in this context. Did you mean {$literal: '$CURRENT.a'}?",
  ],
  [
    'dotted-field-path',
    { field: '$a.b', input: '$b', value: 1 },
    4161108,
    "'$CURRENT.a.b' is a field path reference which is not allowed in this context. Did you mean {$literal: '$CURRENT.a.b'}?",
  ],
  [
    'root-variable',
    { field: '$$ROOT', input: '$b', value: 1 },
    4161108,
    "'$ROOT' is a field path reference which is not allowed in this context. Did you mean {$literal: '$ROOT'}?",
  ],
  [
    'current-path',
    { field: '$$CURRENT.a', input: '$b', value: 1 },
    4161108,
    "'$CURRENT.a' is a field path reference which is not allowed in this context. Did you mean {$literal: '$CURRENT.a'}?",
  ],
  [
    'remove-variable',
    { field: '$$REMOVE', input: '$b', value: 1 },
    4161108,
    "'$REMOVE' is a field path reference which is not allowed in this context. Did you mean {$literal: '$REMOVE'}?",
  ],
  [
    'non-constant-operator',
    { field: { $concat: ['a', 'b'] }, input: '$b', value: 1 },
    4161106,
    "$setField requires 'field' to evaluate to a constant, but got a non-constant argument",
  ],
  [
    'non-constant-arithmetic',
    { field: { $add: [1, 2] }, input: '$b', value: 1 },
    4161106,
    "$setField requires 'field' to evaluate to a constant, but got a non-constant argument",
  ],
  [
    'non-constant-object',
    { field: { a: 1 }, input: '$b', value: 1 },
    4161106,
    "$setField requires 'field' to evaluate to a constant, but got a non-constant argument",
  ],
  [
    'non-constant-array',
    { field: ['a'], input: '$b', value: 1 },
    4161106,
    "$setField requires 'field' to evaluate to a constant, but got a non-constant argument",
  ],
  [
    'number-field',
    { field: 1, input: '$b', value: 1 },
    4161107,
    "$setField requires 'field' to evaluate to type String, but got int",
  ],
  [
    'null-field',
    { field: null, input: '$b', value: 1 },
    4161107,
    "$setField requires 'field' to evaluate to type String, but got null",
  ],
  [
    'boolean-field',
    { field: true, input: '$b', value: 1 },
    4161107,
    "$setField requires 'field' to evaluate to type String, but got bool",
  ],
  [
    'literal-number-field',
    { field: { $literal: 1 }, input: '$b', value: 1 },
    4161107,
    "$setField requires 'field' to evaluate to type String, but got int",
  ],
]);
// The field check comes after every operand is parsed, so an error in `value` is raised first.
for (const place of [stageRow, exprRow] as const) {
  place(
    'setField-value-error-before-the-field-check',
    { $setField: { field: { $concat: ['a', 'b'] }, input: '$b', value: { $nope: 1 } } },
    ['operator:$setField'],
    168,
    'InvalidPipelineOperator',
    "Unrecognized expression '$nope'"
  );
}
childRows('$setField', (child) => ({ field: 'a', input: child, value: 1 }), 'input');
childRows('$setField', (child) => ({ field: 'a', input: '$b', value: child }), 'value');
childRows('$setField', (child) => ({ field: child, input: '$b', value: 1 }), 'field');
childRows('$setField', (child) => ({ value: child, input: '$b', field: 'a' }), 'value-first');

for (const [label, wrap] of [
  ['bare', (child: unknown) => child],
  ['list', (child: unknown) => ['$a', child]],
  ['object', (child: unknown) => ({ a: child })],
] as const) {
  childRows('$mergeObjects', wrap, label);
}
for (const [label, key, code, message] of [
  [
    'dotted-key',
    'a.b',
    16412,
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not contain '.', given 'a.b'.",
  ],
] as const) {
  stageRow(
    `mergeObjects-${label}`,
    { $mergeObjects: { [key]: 1 } },
    ['operator:$mergeObjects'],
    code,
    loc(code),
    message
  );
  exprRow(
    `mergeObjects-${label}`,
    { $mergeObjects: { [key]: 1 } },
    ['operator:$mergeObjects'],
    code,
    loc(code),
    message
  );
}

// The untaken branch of a $cond is parsed, for an operator of this family.
for (const [label, expr, code, message] of [
  ['sin', { $sin: [] }, 16020, 'Expression $sin takes exactly 1 arguments. 0 were passed in.'],
  ['toInt', { $toInt: [] }, 50723, '$toInt requires a single argument, got 0'],
  ['type', { $type: [] }, 16020, 'Expression $type takes exactly 1 arguments. 0 were passed in.'],
  [
    'getField',
    { $getField: { field: 'a' } },
    3041703,
    "$getField requires 'input' to be specified",
  ],
  [
    'setField',
    { $setField: { field: 'a' } },
    4161103,
    "$setField requires 'value' to be specified",
  ],
] as const) {
  stageRow(
    `${label}-in-untaken-cond-branch`,
    { $cond: [true, 1, expr] },
    ['operator:$cond', `operator:$${label}`],
    code,
    loc(code),
    message
  );
}
stageRow(
  'convert-in-untaken-cond-branch',
  { $cond: [true, 1, { $convert: { input: '$a' } }] },
  ['operator:$cond', 'operator:$convert'],
  9,
  'FailedToParse',
  "Missing 'to' parameter to $convert"
);

// ---- Family 4f: accumulators (MAN-94) -----------------------------------------------------
//
// Probed on a server (mongod 8.2.4 locally, mongo:8.3 in CI), on an empty collection. The
// accumulators have three homes and three grammars:
//
//   - `$group` (and `$bucket`/`$bucketAuto` `output`): one accumulator per field, an array
//     argument is 40237 ("The $sum accumulator is a unary operator", before the name is looked
//     up: `{$bogus: [1, 2]}` is 40237, `{$bogus: 1}` 15952), `$count` takes only `{}` (14, before
//     its argument is read), and the argument is ONE expression, so an object is an object
//     literal (16410, 16412) and its children are parsed. The fields are read in key order and
//     `_id` where it stands: the missing-`_id` error (15955) comes after the last field. The
//     errors carry no stage prefix.
//   - a window function in `$setWindowFields` `output`: the argument is one operand and an array
//     is an array expression (`{$sum: [1, 2]}` is accepted), `$count` takes only `{}` (code 9,
//     "$count only accepts an empty object as input").
//   - the expression operators `$sum`, `$avg`, `$min`, `$max`, `$stdDevPop` and `$stdDevSamp`
//     (`$project`, `$addFields`, `$expr`): a list of operands or one; no arity error. Their rows
//     prove the children are parsed.
//
// Every row uses a field path where it names a value. `$top`, `$bottom`, the `N` family,
// `$median` and `$percentile` are not implemented by MangoDB at all (15952 here, a feature gap
// and not a parse-time one), so they have no row.

/** An aggregate row for one `$group` field `x`, no stage prefix. */
function groupRow(
  id: string,
  spec: unknown,
  covers: string[],
  code: number,
  codeName: string,
  message: string
): void {
  add({
    id: `accumulator/group/${id}`,
    entry: 'aggregate',
    operand: [{ $group: spec }],
    covers: ['stage:$group', ...covers],
    expected: cmd(code, codeName, message),
  });
}

const GROUP_ACCUMULATORS = [
  '$sum',
  '$avg',
  '$min',
  '$max',
  '$first',
  '$last',
  '$push',
  '$addToSet',
  '$stdDevPop',
  '$stdDevSamp',
  '$mergeObjects',
  '$count',
] as const;
/** The ones the expression registry also has: the inventory names them. */
const coversOf = (op: string): string[] => (op in operators ? [`operator:${op}`] : []);

for (const op of GROUP_ACCUMULATORS) {
  const slug = op.slice(1);
  const unary = `The ${op} accumulator is a unary operator`;
  for (const [label, arg] of [
    ['two-element-list', ['$a', '$b']],
    ['empty-list', []],
    ['one-element-list', ['$a']],
  ] as const) {
    groupRow(
      `${slug}-${label}`,
      { _id: null, x: { [op]: arg } },
      coversOf(op),
      40237,
      loc(40237),
      unary
    );
  }
  if (op === '$count') continue;
  groupRow(
    `${slug}-undefined-variable`,
    { _id: null, x: { [op]: '$$no' } },
    coversOf(op),
    17276,
    loc(17276),
    NO
  );
  groupRow(
    `${slug}-unknown-operator-child`,
    { _id: null, x: { [op]: { $nope: 1 } } },
    coversOf(op),
    168,
    'InvalidPipelineOperator',
    "Unrecognized expression '$nope'"
  );
  groupRow(
    `${slug}-nested-arity`,
    { _id: null, x: { [op]: { $abs: [] } } },
    coversOf(op),
    16020,
    loc(16020),
    arityMessage('$abs', 1, 0)
  );
  groupRow(
    `${slug}-dollar-key-in-object-literal`,
    { _id: null, x: { [op]: { a: '$a', $b: 1 } } },
    coversOf(op),
    16410,
    loc(16410),
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$b'."
  );
  groupRow(
    `${slug}-dotted-key-in-object-literal`,
    { _id: null, x: { [op]: { 'a.b': 1 } } },
    coversOf(op),
    16412,
    loc(16412),
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not contain '.', given 'a.b'."
  );
}

const COUNT_TEXT = '$count takes no arguments, i.e. $count:{}';
for (const [label, arg] of [
  ['number', 1],
  ['null', null],
  ['string', '$a'],
  ['non-empty-object', { a: 1 }],
  ['undefined-variable', '$$no'],
  ['unknown-operator', { $nope: 1 }],
] as const) {
  groupRow(`count-${label}`, { _id: null, x: { $count: arg } }, [], 14, 'TypeMismatch', COUNT_TEXT);
}
groupRow(
  'unknown-accumulator',
  { _id: null, x: { $bogus: 1 } },
  [],
  15952,
  loc(15952),
  "unknown group operator '$bogus'"
);
groupRow(
  'unknown-accumulator-after-list',
  { _id: null, x: { $bogus: ['$a', '$b'] } },
  [],
  40237,
  loc(40237),
  'The $bogus accumulator is a unary operator'
);

// The group key is an expression, and the fields are read in key order.
groupRow('id-undefined-variable', { _id: '$$no' }, [], 17276, loc(17276), NO);
groupRow(
  'id-unknown-operator',
  { _id: { $nope: 1 } },
  [],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
groupRow(
  'id-object-child-unknown-operator',
  { _id: { a: { $nope: 1 } } },
  [],
  168,
  'InvalidPipelineOperator',
  "Unrecognized expression '$nope'"
);
groupRow(
  'id-arity',
  { _id: { $abs: [] } },
  ['operator:$abs'],
  16020,
  loc(16020),
  arityMessage('$abs', 1, 0)
);
groupRow(
  'id-two-keys-with-operator',
  { _id: { $add: [1], b: 1 } },
  ['operator:$add'],
  15983,
  loc(15983),
  'An object representing an expression must have exactly one field: { $add: [ 1 ], b: 1 }'
);
groupRow(
  'id-variable-before-accumulator-arity',
  { _id: '$$no', x: { $sum: [1, 2] } },
  ['operator:$sum'],
  17276,
  loc(17276),
  NO
);
groupRow(
  'accumulator-arity-before-id-variable',
  { x: { $sum: [1, 2] }, _id: '$$no' },
  ['operator:$sum'],
  40237,
  loc(40237),
  'The $sum accumulator is a unary operator'
);
groupRow(
  'first-accumulator-variable-before-second-arity',
  { _id: null, x: { $sum: '$$no' }, y: { $sum: [1, 2] } },
  ['operator:$sum'],
  17276,
  loc(17276),
  NO
);
groupRow(
  'first-accumulator-arity-before-second-variable',
  { _id: null, x: { $sum: [1, 2] }, y: { $sum: '$$no' } },
  ['operator:$sum'],
  40237,
  loc(40237),
  'The $sum accumulator is a unary operator'
);
groupRow(
  'unknown-accumulator-before-second-arity',
  { _id: null, y: { $bogus: 1 }, x: { $sum: [1, 2] } },
  ['operator:$sum'],
  15952,
  loc(15952),
  "unknown group operator '$bogus'"
);
groupRow(
  'not-an-accumulator-before-arity',
  { _id: null, y: 1, x: { $sum: [1, 2] } },
  ['operator:$sum'],
  40234,
  loc(40234),
  "The field 'y' must be an accumulator object"
);
groupRow(
  'two-accumulators-before-arity',
  { _id: null, y: { $sum: 1, $avg: 1 }, x: { $sum: [1, 2] } },
  ['operator:$sum', 'operator:$avg'],
  40238,
  loc(40238),
  "The field 'y' must specify one accumulator: y: { $sum: 1, $avg: 1 }"
);
groupRow(
  'accumulator-arity-before-missing-id',
  { x: { $sum: [1, 2] } },
  ['operator:$sum'],
  40237,
  loc(40237),
  'The $sum accumulator is a unary operator'
);
groupRow(
  'untaken-branch-in-id',
  { _id: { $cond: [true, 1, { $sum: { $abs: [] } }] } },
  ['operator:$cond', 'operator:$sum', 'operator:$abs'],
  16020,
  loc(16020),
  arityMessage('$abs', 1, 0)
);
groupRow(
  'untaken-branch-in-accumulator-argument',
  { _id: null, x: { $push: { $cond: [true, 1, { $abs: [] }] } } },
  ['operator:$cond', 'operator:$abs'],
  16020,
  loc(16020),
  arityMessage('$abs', 1, 0)
);

// The same accumulators in the other stages that run the engine, and in nested pipelines.
add({
  id: 'accumulator/bucket/output-arity',
  entry: 'aggregate',
  operand: [
    { $bucket: { groupBy: '$a', boundaries: [0, 1], output: { x: { $sum: ['$a', '$b'] } } } },
  ],
  covers: ['operator:$sum'],
  expected: cmd(40237, loc(40237), 'The $sum accumulator is a unary operator'),
});
add({
  id: 'accumulator/bucket/output-undefined-variable',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [0, 1], output: { x: { $sum: '$$no' } } } }],
  covers: ['operator:$sum'],
  expected: cmd(17276, loc(17276), NO),
});
add({
  id: 'accumulator/bucket/output-not-an-accumulator',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [0, 1], output: { n: { $sum: 1 }, x: 1 } } }],
  covers: ['operator:$sum'],
  expected: cmd(40234, loc(40234), "The field 'x' must be an accumulator object"),
  note: 'the $bucket stage itself has its own rows (stage/$bucket/*, so it is not `covers`); its output is read by the one accumulator parse',
});
add({
  id: 'accumulator/bucket/output-count-argument',
  entry: 'aggregate',
  operand: [
    {
      $bucket: { groupBy: '$a', boundaries: [0, 1], output: { n: { $sum: 1 }, x: { $count: 1 } } },
    },
  ],
  covers: ['operator:$sum'],
  expected: cmd(14, 'TypeMismatch', COUNT_TEXT),
});
add({
  id: 'accumulator/bucketAuto/output-arity',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: '$a', buckets: 2, output: { x: { $sum: ['$a', '$b'] } } } }],
  covers: ['operator:$sum'],
  expected: cmd(40237, loc(40237), 'The $sum accumulator is a unary operator'),
});
add({
  id: 'accumulator/bucketAuto/output-unknown-accumulator',
  entry: 'aggregate',
  operand: [
    { $bucketAuto: { groupBy: '$a', buckets: 2, output: { n: { $sum: 1 }, x: { $bogus: 1 } } } },
  ],
  covers: ['operator:$sum'],
  expected: cmd(15952, loc(15952), "unknown group operator '$bogus'"),
});
for (const [label, wrap] of [
  ['facet', (stage: unknown) => [{ $facet: { f: [stage] } }]],
  ['unionWith', (stage: unknown) => [{ $unionWith: { coll: OTHER, pipeline: [stage] } }]],
] as const) {
  add({
    id: `accumulator/group/arity-in-${label}`,
    entry: 'aggregate',
    operand: wrap({ $group: { _id: null, x: { $sum: [1, 2] } } }),
    covers: ['operator:$sum'],
    expected: cmd(40237, loc(40237), 'The $sum accumulator is a unary operator'),
  });
}
add({
  id: 'accumulator/group/arity-in-lookup-pipeline',
  entry: 'aggregate',
  operand: [
    {
      $lookup: {
        from: OTHER,
        pipeline: [{ $group: { _id: null, x: { $sum: [1, 2] } } }],
        as: 'j',
      },
    },
  ],
  covers: ['stage:$lookup', 'operator:$sum'],
  expected: cmd(40237, loc(40237), 'The $sum accumulator is a unary operator'),
  note: 'empty outer input: no document ever runs the inner pipeline; the command prepares a $lookup pipeline, with `let` in scope',
});

// Window functions: the argument is one operand (an array is an array expression); `$count`
// takes only `{}`. The window stage's own checks have their own rows (stage/$setWindowFields/*), so these rows
// name only the operator.
const WINDOW_ACCUMULATORS = [
  '$sum',
  '$avg',
  '$min',
  '$max',
  '$stdDevPop',
  '$stdDevSamp',
  '$first',
  '$last',
  '$push',
  '$addToSet',
] as const;
function windowRow(
  id: string,
  fn: Record<string, unknown>,
  covers: string[],
  code: number,
  codeName: string,
  message: string
): void {
  // `$push`, `$addToSet` and `$count` are not in the inventory's vocabulary (`stage:$count` is
  // the other stage), and the window stage's own entry has its own rows (stage/$setWindowFields/*): such a row is filed
  // under `$sum`, with a valid window `$sum` field beside the one under test.
  const filed = covers.length > 0;
  add({
    id: `accumulator/window/${id}`,
    entry: 'aggregate',
    operand: [
      {
        $setWindowFields: {
          partitionBy: '$k',
          sortBy: { a: 1 },
          output: {
            ...(filed ? {} : { y: { $sum: '$a' } }),
            x: { ...fn, window: { documents: ['unbounded', 'current'] } },
          },
        },
      },
    ],
    covers: filed ? covers : ['operator:$sum'],
    expected: cmd(code, codeName, message),
  });
}
for (const op of WINDOW_ACCUMULATORS) {
  const slug = op.slice(1);
  windowRow(`${slug}-undefined-variable`, { [op]: '$$no' }, coversOf(op), 17276, loc(17276), NO);
  windowRow(
    `${slug}-unknown-operator-child`,
    { [op]: { $nope: 1 } },
    coversOf(op),
    168,
    'InvalidPipelineOperator',
    "Unrecognized expression '$nope'"
  );
  windowRow(
    `${slug}-list-child-error`,
    { [op]: ['$a', { $abs: [] }] },
    coversOf(op),
    16020,
    loc(16020),
    arityMessage('$abs', 1, 0)
  );
  windowRow(
    `${slug}-dollar-key-in-object-literal`,
    { [op]: { a: 1, $b: 1 } },
    coversOf(op),
    16410,
    loc(16410),
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$b'."
  );
}
for (const [label, arg] of [
  ['number', 1],
  ['string', '$a'],
  ['non-empty-object', { a: 1 }],
  ['list', []],
] as const) {
  windowRow(
    `count-${label}`,
    { $count: arg },
    [],
    9,
    'FailedToParse',
    '$count only accepts an empty object as input'
  );
}

// The expression operators: no arity error, the children are parsed.
for (const op of ['$sum', '$avg', '$min', '$max', '$stdDevPop', '$stdDevSamp']) {
  childRows(op, (child) => child, 'bare');
  childRows(op, (child) => ['$a', child], 'list');
  childRows(op, (child) => [child], 'one-element-list');
  childRows(op, (child) => ({ a: child }), 'object');
  stageRow(
    `${op.slice(1)}-dotted-key`,
    { [op]: { 'a.b': 1 } },
    [`operator:${op}`],
    16412,
    loc(16412),
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not contain '.', given 'a.b'."
  );
  exprRow(
    `${op.slice(1)}-dotted-key`,
    { [op]: { 'a.b': 1 } },
    [`operator:${op}`],
    16412,
    loc(16412),
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not contain '.', given 'a.b'."
  );
  stageRow(
    `${op.slice(1)}-in-untaken-cond-branch`,
    { $cond: [true, 1, { [op]: ['$a', { $abs: [] }] }] },
    ['operator:$cond', `operator:${op}`],
    16020,
    loc(16020),
    arityMessage('$abs', 1, 0)
  );
}
for (const op of ['$push', '$addToSet', '$count']) {
  stageRow(
    `${op.slice(1)}-is-not-an-expression`,
    { [op]: '$a' },
    [],
    31325,
    loc(31325),
    `Unknown expression ${op}`
  );
}

// ---- Stage arguments and nested pipelines (MAN-95, piece 10) ---------------------------------
//
// Probed on mongod 8.2.4 (CI's mongo:8.3 is the oracle that decides), on an empty collection.
// The server parses every stage of the command, and every nested pipeline of `$lookup`,
// `$facet` and `$unionWith`, before it runs the first one, so none of these needs a document.
// A nested pipeline's error carries its own stage's prefix (`Invalid $project :: caused by ::`
// for `$project`, `$addFields`, `$set`, `$unset`; none for `$match`), never the outer stage's.
// Some rows are green on MangoDB already, because the stage reads its argument before it
// looks at a document; they are here for the nested form and as the inventory's rows.

add({
  id: 'stage/$match/expr-unknown-operator',
  entry: 'aggregate',
  operand: [{ $match: { $expr: { $nope: 1 } } }],
  covers: ['stage:$match', 'top:$expr'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$match/expr-undefined-variable',
  entry: 'aggregate',
  operand: [{ $match: { $expr: '$$nope' } }],
  covers: ['stage:$match', 'top:$expr'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$match/expr-arity',
  entry: 'aggregate',
  operand: [{ $match: { $expr: { $gt: ['$a', { $abs: [] }] } } }],
  covers: ['stage:$match', 'top:$expr', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'stage/$match/expr-let-name-out-of-scope',
  entry: 'aggregate',
  operand: [{ $match: { $expr: { $let: { vars: { x: 1 }, in: '$$y' } } } }],
  covers: ['stage:$match', 'top:$expr'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: y'),
});
add({
  id: 'stage/$match/unknown-operator',
  entry: 'aggregate',
  operand: [{ $match: { a: { $bogus: 1 } } }],
  covers: ['stage:$match'],
  expected: cmd(2, 'BadValue', 'unknown operator: $bogus'),
});
add({
  id: 'stage/$match/unknown-top-level-operator',
  entry: 'aggregate',
  operand: [{ $match: { $nope: 1 } }],
  covers: ['stage:$match'],
  expected: cmd(
    2,
    'BadValue',
    "unknown top level operator: $nope. If you have a field name that starts with a '$' symbol, consider using $getField or $setField."
  ),
});
add({
  id: 'stage/$match/and-not-array',
  entry: 'aggregate',
  operand: [{ $match: { $and: 5 } }],
  covers: ['stage:$match', 'top:$and'],
  expected: cmd(2, 'BadValue', '$and argument must be an array'),
});
add({
  id: 'stage/$match/in-nested-in-and',
  entry: 'aggregate',
  operand: [{ $match: { $and: [{ a: { $in: 1 } }] } }],
  covers: ['stage:$match', 'top:$and', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'stage/$match/regex-unclosed',
  entry: 'aggregate',
  operand: [{ $match: { a: { $regex: '(' } } }],
  covers: ['stage:$match', 'matcher:$regex'],
  expected: cmd(
    51091,
    'Location51091',
    'Regular expression is invalid: missing closing parenthesis'
  ),
});
add({
  id: 'stage/$match/type-unknown-alias',
  entry: 'aggregate',
  operand: [{ $match: { a: { $type: 'bogus' } } }],
  covers: ['stage:$match', 'matcher:$type'],
  expected: cmd(2, 'BadValue', 'Unknown type name alias: bogus'),
});
add({
  id: 'nested/$lookup/match-expr-unknown-operator',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $match: { $expr: { $nope: 1 } } }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$match', 'top:$expr'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'nested/$lookup/match-absent-from',
  entry: 'aggregate',
  operand: [
    { $lookup: { from: 'no_such_collection', pipeline: [{ $match: { a: { $in: 1 } } }], as: 'j' } },
  ],
  covers: ['stage:$lookup', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'nested/$lookup/match-with-local-and-foreign-field',
  entry: 'aggregate',
  operand: [
    {
      $lookup: {
        from: OTHER,
        localField: 'a',
        foreignField: 'a',
        pipeline: [{ $match: { a: { $in: 1 } } }],
        as: 'j',
      },
    },
  ],
  covers: ['stage:$lookup', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'nested/$lookup/project-unknown-operator',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $project: { a: { $nope: 1 } } }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$project'],
  expected: cmd(
    31325,
    'Location31325',
    'Invalid $project :: caused by :: Unknown expression $nope'
  ),
});
add({
  id: 'nested/$lookup/addFields-arity',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $addFields: { a: { $abs: [] } } }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$addFields', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Invalid $addFields :: caused by :: Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'nested/$lookup/set-undefined-variable',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $set: { a: '$$nope' } }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$set'],
  expected: cmd(
    17276,
    'Location17276',
    'Invalid $set :: caused by :: Use of undefined variable: nope'
  ),
});
add({
  id: 'nested/$lookup/set-undefined-variable-other-let-name',
  entry: 'aggregate',
  operand: [
    { $lookup: { from: OTHER, pipeline: [{ $set: { a: '$$y' } }], as: 'j', let: { x: '$a' } } },
  ],
  covers: ['stage:$lookup', 'stage:$set'],
  expected: cmd(
    17276,
    'Location17276',
    'Invalid $set :: caused by :: Use of undefined variable: y'
  ),
});
add({
  id: 'nested/$lookup/match-expr-undefined-let-name',
  entry: 'aggregate',
  operand: [
    {
      $lookup: {
        from: OTHER,
        pipeline: [{ $match: { $expr: { $eq: ['$k', '$$y'] } } }],
        as: 'j',
        let: { x: '$a' },
      },
    },
  ],
  covers: ['stage:$lookup', 'stage:$match', 'top:$expr'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: y'),
});
add({
  id: 'nested/$lookup/group-id-unknown-operator',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $group: { _id: { $nope: 1 } } }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$group'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'nested/$lookup/replaceRoot-unknown-operator',
  entry: 'aggregate',
  operand: [
    { $lookup: { from: OTHER, pipeline: [{ $replaceRoot: { newRoot: { $nope: 1 } } }], as: 'j' } },
  ],
  covers: ['stage:$lookup', 'stage:$replaceRoot'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'nested/$lookup/bucket-group-by-unknown-operator',
  entry: 'aggregate',
  operand: [
    {
      $lookup: {
        from: OTHER,
        pipeline: [{ $bucket: { groupBy: { $nope: 1 }, boundaries: [1, 2] } }],
        as: 'j',
      },
    },
  ],
  covers: ['stage:$lookup', 'stage:$bucket'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'nested/$lookup/sort-bad-direction',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $sort: { a: 'x' } }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$sort'],
  expected: cmd(15974, 'Location15974', 'Illegal key in $sort specification: a: "x"'),
});
add({
  id: 'nested/$lookup/limit-not-a-number',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $limit: 'x' }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$limit'],
  expected: cmd(
    5107201,
    'Location5107201',
    'invalid argument to $limit stage: Expected a number in: $limit: "x"'
  ),
});
add({
  id: 'nested/$lookup/skip-negative',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $skip: -1 }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$skip'],
  expected: cmd(
    5107200,
    'Location5107200',
    'invalid argument to $skip stage: Expected a non-negative number in: $skip: -1'
  ),
});
add({
  id: 'nested/$lookup/unwind-not-a-path',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $unwind: 5 }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$unwind'],
  expected: cmd(
    15981,
    'Location15981',
    'expected either a string or an object as specification for $unwind stage, got int'
  ),
});
add({
  id: 'nested/$lookup/count-empty-name',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $count: '' }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$count'],
  expected: cmd(40157, 'Location40157', 'the count field must be a non-empty string'),
});
add({
  id: 'nested/$lookup/sample-no-size',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $sample: {} }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$sample'],
  expected: cmd(28749, 'Location28749', '$sample stage must specify a size'),
});
add({
  id: 'nested/$lookup/unset-dollar-field',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $unset: '$a' }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$unset'],
  expected: cmd(
    16410,
    'Location16410',
    "Invalid $unset :: caused by :: Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$a'."
  ),
});
add({
  id: 'nested/$lookup/lookup-match',
  entry: 'aggregate',
  operand: [
    {
      $lookup: {
        from: OTHER,
        pipeline: [
          { $lookup: { from: OTHER, pipeline: [{ $match: { a: { $in: 1 } } }], as: 'k' } },
        ],
        as: 'j',
      },
    },
  ],
  covers: ['stage:$lookup', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'nested/$lookup/facet-match',
  entry: 'aggregate',
  operand: [
    {
      $lookup: {
        from: OTHER,
        pipeline: [{ $facet: { f: [{ $match: { a: { $in: 1 } } }] } }],
        as: 'j',
      },
    },
  ],
  covers: ['stage:$lookup', 'stage:$facet', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'nested/$lookup/unionWith-match',
  entry: 'aggregate',
  operand: [
    {
      $lookup: {
        from: OTHER,
        pipeline: [{ $unionWith: { coll: OTHER, pipeline: [{ $match: { a: { $in: 1 } } }] } }],
        as: 'j',
      },
    },
  ],
  covers: ['stage:$lookup', 'stage:$unionWith', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'nested/$lookup/facet-in-facet',
  entry: 'aggregate',
  operand: [
    { $lookup: { from: OTHER, pipeline: [{ $facet: { f: [{ $facet: { g: [] } }] } }], as: 'j' } },
  ],
  covers: ['stage:$lookup', 'stage:$facet'],
  expected: cmd(40600, 'Location40600', '$facet is not allowed to be used within a $facet stage'),
});
add({
  id: 'nested/$lookup/documents-unknown-operator',
  entry: 'aggregate',
  operand: [{ $lookup: { pipeline: [{ $documents: [{ a: { $nope: 1 } }] }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$documents'],
  expected: cmd(
    168,
    'InvalidPipelineOperator',
    "Invalid $documents :: caused by :: Unrecognized expression '$nope'"
  ),
});
add({
  id: 'nested/$lookup/let-unknown-operator',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [], as: 'j', let: { x: { $nope: 1 } } } }],
  covers: ['stage:$lookup'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'nested/$lookup/let-undefined-variable',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [], as: 'j', let: { x: '$$nope' } } }],
  covers: ['stage:$lookup'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'nested/$lookup/let-arity',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [], as: 'j', let: { x: { $abs: [] } } } }],
  covers: ['stage:$lookup', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'nested/$lookup/let-name-upper-case',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [], as: 'j', let: { X: 1 } } }],
  covers: ['stage:$lookup'],
  expected: cmd(
    9,
    'FailedToParse',
    "'X' starts with an invalid character for a user variable name"
  ),
});
add({
  id: 'nested/$lookup/let-name-digit',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [], as: 'j', let: { '1x': 1 } } }],
  covers: ['stage:$lookup'],
  expected: cmd(
    9,
    'FailedToParse',
    "'1x' starts with an invalid character for a user variable name"
  ),
});
add({
  id: 'nested/$lookup/let-value-in-nested-lookup-let',
  entry: 'aggregate',
  operand: [
    {
      $lookup: {
        from: OTHER,
        pipeline: [{ $lookup: { from: OTHER, let: { y: '$$z' }, pipeline: [], as: 'k' } }],
        as: 'j',
        let: { x: '$a' },
      },
    },
  ],
  covers: ['stage:$lookup'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: z'),
});
add({
  id: 'nested/$lookup/descend-is-not-defined-outside-redact',
  entry: 'aggregate',
  operand: [{ $lookup: { from: OTHER, pipeline: [{ $set: { a: '$$DESCEND' } }], as: 'j' } }],
  covers: ['stage:$lookup', 'stage:$set'],
  expected: cmd(
    17276,
    'Location17276',
    'Invalid $set :: caused by :: Use of undefined variable: DESCEND'
  ),
});
add({
  id: 'nested/$facet/second-facet-bad-filter',
  entry: 'aggregate',
  operand: [{ $facet: { f: [], g: [{ $match: { a: { $in: 1 } } }] } }],
  covers: ['stage:$facet', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'nested/$facet/set-undefined-variable',
  entry: 'aggregate',
  operand: [{ $facet: { f: [{ $set: { a: '$$nope' } }] } }],
  covers: ['stage:$facet', 'stage:$set'],
  expected: cmd(
    17276,
    'Location17276',
    'Invalid $set :: caused by :: Use of undefined variable: nope'
  ),
});
add({
  id: 'nested/$facet/sort-bad-direction',
  entry: 'aggregate',
  operand: [{ $facet: { f: [{ $sort: { a: 'x' } }] } }],
  covers: ['stage:$facet', 'stage:$sort'],
  expected: cmd(15974, 'Location15974', 'Illegal key in $sort specification: a: "x"'),
});
add({
  id: 'nested/$facet/lookup-match',
  entry: 'aggregate',
  operand: [
    {
      $facet: {
        f: [{ $lookup: { from: OTHER, pipeline: [{ $match: { a: { $in: 1 } } }], as: 'k' } }],
      },
    },
  ],
  covers: ['stage:$facet', 'stage:$lookup', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'nested/$facet/project-unknown-operator',
  entry: 'aggregate',
  operand: [{ $facet: { f: [{ $project: { a: { $nope: 1 } } }] } }],
  covers: ['stage:$facet', 'stage:$project'],
  expected: cmd(
    31325,
    'Location31325',
    'Invalid $project :: caused by :: Unknown expression $nope'
  ),
});
add({
  id: 'nested/$unionWith/set-undefined-variable',
  entry: 'aggregate',
  operand: [{ $unionWith: { coll: OTHER, pipeline: [{ $set: { a: '$$nope' } }] } }],
  covers: ['stage:$unionWith', 'stage:$set'],
  expected: cmd(
    17276,
    'Location17276',
    'Invalid $set :: caused by :: Use of undefined variable: nope'
  ),
});
add({
  id: 'nested/$unionWith/sort-bad-direction',
  entry: 'aggregate',
  operand: [{ $unionWith: { coll: OTHER, pipeline: [{ $sort: { a: 'x' } }] } }],
  covers: ['stage:$unionWith', 'stage:$sort'],
  expected: cmd(15974, 'Location15974', 'Illegal key in $sort specification: a: "x"'),
});
add({
  id: 'nested/$unionWith/match-absent-coll',
  entry: 'aggregate',
  operand: [
    { $unionWith: { coll: 'no_such_collection', pipeline: [{ $match: { a: { $in: 1 } } }] } },
  ],
  covers: ['stage:$unionWith', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'nested/$unionWith/lookup-match',
  entry: 'aggregate',
  operand: [
    {
      $unionWith: {
        coll: OTHER,
        pipeline: [
          { $lookup: { from: OTHER, pipeline: [{ $match: { a: { $in: 1 } } }], as: 'k' } },
        ],
      },
    },
  ],
  covers: ['stage:$unionWith', 'stage:$lookup', 'stage:$match', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'stage/$sort/not-an-object',
  entry: 'aggregate',
  operand: [{ $sort: 'x' }],
  covers: ['stage:$sort'],
  expected: cmd(15973, 'Location15973', 'the $sort key specification must be an object'),
});
add({
  id: 'stage/$sort/number',
  entry: 'aggregate',
  operand: [{ $sort: 5 }],
  covers: ['stage:$sort'],
  expected: cmd(15973, 'Location15973', 'the $sort key specification must be an object'),
});
add({
  id: 'stage/$sort/empty',
  entry: 'aggregate',
  operand: [{ $sort: {} }],
  covers: ['stage:$sort'],
  expected: cmd(15976, 'Location15976', '$sort stage must have at least one sort key'),
});
add({
  id: 'stage/$sort/bad-direction-string',
  entry: 'aggregate',
  operand: [{ $sort: { a: 'x' } }],
  covers: ['stage:$sort'],
  expected: cmd(15974, 'Location15974', 'Illegal key in $sort specification: a: "x"'),
});
add({
  id: 'stage/$sort/bad-direction-asc',
  entry: 'aggregate',
  operand: [{ $sort: { a: 'asc' } }],
  covers: ['stage:$sort'],
  expected: cmd(15974, 'Location15974', 'Illegal key in $sort specification: a: "asc"'),
});
add({
  id: 'stage/$sort/bad-direction-bool',
  entry: 'aggregate',
  operand: [{ $sort: { a: true } }],
  covers: ['stage:$sort'],
  expected: cmd(15974, 'Location15974', 'Illegal key in $sort specification: a: true'),
});
add({
  id: 'stage/$sort/bad-direction-null',
  entry: 'aggregate',
  operand: [{ $sort: { a: null } }],
  covers: ['stage:$sort'],
  expected: cmd(15974, 'Location15974', 'Illegal key in $sort specification: a: null'),
});
add({
  id: 'stage/$sort/zero',
  entry: 'aggregate',
  operand: [{ $sort: { a: 0 } }],
  covers: ['stage:$sort'],
  expected: cmd(
    15975,
    'Location15975',
    '$sort key ordering must be 1 (for ascending) or -1 (for descending)'
  ),
});
add({
  id: 'stage/$sort/two',
  entry: 'aggregate',
  operand: [{ $sort: { a: 2 } }],
  covers: ['stage:$sort'],
  expected: cmd(
    15975,
    'Location15975',
    '$sort key ordering must be 1 (for ascending) or -1 (for descending)'
  ),
});
add({
  id: 'stage/$sort/meta-not-a-name',
  entry: 'aggregate',
  operand: [{ $sort: { a: { $meta: 5 } } }],
  covers: ['stage:$sort'],
  expected: cmd(31138, 'Location31138', 'Illegal $meta sort: $meta: 5'),
});
add({
  id: 'stage/$sort/object-not-meta',
  entry: 'aggregate',
  operand: [{ $sort: { a: { x: 1 } } }],
  covers: ['stage:$sort'],
  expected: cmd(
    17312,
    'Location17312',
    '$meta is the only expression supported by $sort right now'
  ),
});
add({
  id: 'stage/$sort/dollar-field',
  entry: 'aggregate',
  operand: [{ $sort: { $a: 1 } }],
  covers: ['stage:$sort'],
  expected: cmd(
    16410,
    'Location16410',
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$a'."
  ),
});
add({
  id: 'stage/$sort/trailing-dot',
  entry: 'aggregate',
  operand: [{ $sort: { 'a.': 1 } }],
  covers: ['stage:$sort'],
  expected: cmd(40353, 'Location40353', "FieldPath must not end with a '.'."),
});
add({
  id: 'stage/$sort/empty-field',
  entry: 'aggregate',
  operand: [{ $sort: { '': 1 } }],
  covers: ['stage:$sort'],
  expected: cmd(40352, 'Location40352', 'FieldPath cannot be constructed with empty string'),
});
add({
  id: 'stage/$count/null-byte',
  entry: 'aggregate',
  operand: [{ $count: 'a\u0000' }],
  covers: ['stage:$count'],
  expected: cmd(40159, 'Location40159', 'the count field cannot contain a null byte'),
});
add({
  id: 'stage/$replaceRoot/missing-new-root',
  entry: 'aggregate',
  operand: [{ $replaceRoot: {} }],
  covers: ['stage:$replaceRoot'],
  expected: cmd(
    40414,
    'IDLFailedToParse',
    "BSON field '$replaceRoot.newRoot' is missing but a required field"
  ),
});
add({
  id: 'stage/$replaceRoot/unknown-field',
  entry: 'aggregate',
  operand: [{ $replaceRoot: { newRoot: '$a', x: 1 } }],
  covers: ['stage:$replaceRoot'],
  expected: cmd(40415, 'IDLUnknownField', "BSON field '$replaceRoot.x' is an unknown field."),
});
add({
  id: 'stage/$replaceRoot/not-an-object',
  entry: 'aggregate',
  operand: [{ $replaceRoot: '$a' }],
  covers: ['stage:$replaceRoot'],
  expected: cmd(
    40229,
    'Location40229',
    'expected an object as specification for $replaceRoot stage, got string'
  ),
});
add({
  id: 'stage/$replaceRoot/number',
  entry: 'aggregate',
  operand: [{ $replaceRoot: 5 }],
  covers: ['stage:$replaceRoot'],
  expected: cmd(
    40229,
    'Location40229',
    'expected an object as specification for $replaceRoot stage, got int'
  ),
});
add({
  id: 'stage/$replaceRoot/unknown-operator',
  entry: 'aggregate',
  operand: [{ $replaceRoot: { newRoot: { $nope: 1 } } }],
  covers: ['stage:$replaceRoot'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$replaceRoot/undefined-variable',
  entry: 'aggregate',
  operand: [{ $replaceRoot: { newRoot: '$$nope' } }],
  covers: ['stage:$replaceRoot'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$replaceRoot/arity',
  entry: 'aggregate',
  operand: [{ $replaceRoot: { newRoot: { $abs: [] } } }],
  covers: ['stage:$replaceRoot', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'stage/$replaceRoot/unknown-operator-in-object',
  entry: 'aggregate',
  operand: [{ $replaceRoot: { newRoot: { a: { $nope: 1 } } } }],
  covers: ['stage:$replaceRoot'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$replaceRoot/unknown-field-before-expression',
  entry: 'aggregate',
  operand: [{ $replaceRoot: { newRoot: { $abs: [] }, x: 1 } }],
  covers: ['stage:$replaceRoot', 'operator:$abs'],
  expected: cmd(40415, 'IDLUnknownField', "BSON field '$replaceRoot.x' is an unknown field."),
});
add({
  id: 'stage/$replaceWith/unknown-operator',
  entry: 'aggregate',
  operand: [{ $replaceWith: { $nope: 1 } }],
  covers: ['stage:$replaceWith'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$replaceWith/undefined-variable',
  entry: 'aggregate',
  operand: [{ $replaceWith: '$$nope' }],
  covers: ['stage:$replaceWith'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$replaceWith/arity',
  entry: 'aggregate',
  operand: [{ $replaceWith: { $abs: [] } }],
  covers: ['stage:$replaceWith', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'stage/$replaceWith/unknown-operator-in-object',
  entry: 'aggregate',
  operand: [{ $replaceWith: { a: { $nope: 1 } } }],
  covers: ['stage:$replaceWith'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$replaceWith/two-keys',
  entry: 'aggregate',
  operand: [{ $replaceWith: { $abs: [], x: 1 } }],
  covers: ['stage:$replaceWith', 'operator:$abs'],
  expected: cmd(
    15983,
    'Location15983',
    'An object representing an expression must have exactly one field: { $abs: [], x: 1 }'
  ),
});
add({
  id: 'stage/$replaceWith/undefined-variable-in-object',
  entry: 'aggregate',
  operand: [{ $replaceWith: { x: '$$nope' } }],
  covers: ['stage:$replaceWith'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$unset/dollar-field',
  entry: 'aggregate',
  operand: [{ $unset: '$a' }],
  covers: ['stage:$unset'],
  expected: cmd(
    16410,
    'Location16410',
    "Invalid $unset :: caused by :: Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$a'."
  ),
});
add({
  id: 'stage/$unset/dollar-field-in-array',
  entry: 'aggregate',
  operand: [{ $unset: ['$a'] }],
  covers: ['stage:$unset'],
  expected: cmd(
    16410,
    'Location16410',
    "Invalid $unset :: caused by :: Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$a'."
  ),
});
add({
  id: 'stage/$sortByCount/unknown-operator',
  entry: 'aggregate',
  operand: [{ $sortByCount: { $nope: 1 } }],
  covers: ['stage:$sortByCount'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$sortByCount/undefined-variable',
  entry: 'aggregate',
  operand: [{ $sortByCount: '$$nope' }],
  covers: ['stage:$sortByCount'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$sortByCount/arity',
  entry: 'aggregate',
  operand: [{ $sortByCount: { $abs: [] } }],
  covers: ['stage:$sortByCount', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'stage/$sortByCount/number',
  entry: 'aggregate',
  operand: [{ $sortByCount: 5 }],
  covers: ['stage:$sortByCount'],
  expected: cmd(
    40149,
    'Location40149',
    'the sortByCount field must be specified as a string or as an object'
  ),
});
add({
  id: 'stage/$sortByCount/null',
  entry: 'aggregate',
  operand: [{ $sortByCount: null }],
  covers: ['stage:$sortByCount'],
  expected: cmd(
    40149,
    'Location40149',
    'the sortByCount field must be specified as a string or as an object'
  ),
});
add({
  id: 'stage/$sortByCount/array',
  entry: 'aggregate',
  operand: [{ $sortByCount: [1] }],
  covers: ['stage:$sortByCount'],
  expected: cmd(
    40149,
    'Location40149',
    'the sortByCount field must be specified as a string or as an object'
  ),
});
add({
  id: 'stage/$sortByCount/object-not-expression',
  entry: 'aggregate',
  operand: [{ $sortByCount: { a: 1 } }],
  covers: ['stage:$sortByCount'],
  expected: cmd(
    40147,
    'Location40147',
    'the sortByCount field must be defined as a $-prefixed path or an expression inside an object'
  ),
});
add({
  id: 'stage/$sortByCount/string-not-a-path',
  entry: 'aggregate',
  operand: [{ $sortByCount: 'a' }],
  covers: ['stage:$sortByCount'],
  expected: cmd(
    40148,
    'Location40148',
    'the sortByCount field must be defined as a $-prefixed path or an expression inside an object'
  ),
});
add({
  id: 'stage/$sortByCount/trailing-dot',
  entry: 'aggregate',
  operand: [{ $sortByCount: '$a.' }],
  covers: ['stage:$sortByCount'],
  expected: cmd(40353, 'Location40353', "FieldPath must not end with a '.'."),
});
add({
  id: 'stage/$sortByCount/arity-two',
  entry: 'aggregate',
  operand: [{ $sortByCount: { $abs: [1, 2] } }],
  covers: ['stage:$sortByCount', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 2 were passed in.'
  ),
});
add({
  id: 'stage/$redact/unknown-operator',
  entry: 'aggregate',
  operand: [{ $redact: { $nope: 1 } }],
  covers: ['stage:$redact'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$redact/undefined-variable',
  entry: 'aggregate',
  operand: [{ $redact: '$$nope' }],
  covers: ['stage:$redact'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$redact/arity',
  entry: 'aggregate',
  operand: [{ $redact: { $abs: [] } }],
  covers: ['stage:$redact', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'stage/$redact/undefined-variable-in-untaken-branch',
  entry: 'aggregate',
  operand: [{ $redact: { $cond: [{ $gt: ['$a', 1] }, '$$KEEP', '$$nope'] } }],
  covers: ['stage:$redact', 'operator:$cond'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$redact/cond-arity',
  entry: 'aggregate',
  operand: [{ $redact: { $cond: [1, 2] } }],
  covers: ['stage:$redact', 'operator:$cond'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $cond takes exactly 3 arguments. 2 were passed in.'
  ),
});
add({
  id: 'stage/$bucket/group-by-unknown-operator',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: { $nope: 1 }, boundaries: [1, 2] } }],
  covers: ['stage:$bucket'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$bucket/group-by-undefined-variable',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$$nope', boundaries: [1, 2] } }],
  covers: ['stage:$bucket'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$bucket/default-unknown-operator',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [1, 2], default: { $nope: 1 } } }],
  covers: ['stage:$bucket'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$bucket/default-is-a-path',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [1, 2], default: '$a' } }],
  covers: ['stage:$bucket'],
  expected: cmd(
    40195,
    'Location40195',
    'The $bucket \'default\' field must be a constant expression, but found: "$a".'
  ),
});
add({
  id: 'stage/$bucket/default-inside-boundaries',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [1, 2], default: 1 } }],
  covers: ['stage:$bucket'],
  expected: cmd(
    40199,
    'Location40199',
    "The $bucket 'default' field must be less than the lowest boundary or greater than or equal to the highest boundary."
  ),
});
add({
  id: 'stage/$bucket/boundary-is-a-path',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: ['$a', 2] } }],
  covers: ['stage:$bucket'],
  expected: cmd(
    40191,
    'Location40191',
    'The $bucket \'boundaries\' field must be an array of constant values, but found value: "$a".'
  ),
});
add({
  id: 'stage/$bucket/boundaries-not-sorted',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [2, 1] } }],
  covers: ['stage:$bucket'],
  expected: cmd(
    40194,
    'Location40194',
    "The 'boundaries' option to $bucket must be sorted, but elements 0 and 1 are not in ascending order (2 is not less than 1)."
  ),
});
add({
  id: 'stage/$bucketAuto/group-by-unknown-operator',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: { $nope: 1 }, buckets: 2 } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$bucketAuto/group-by-undefined-variable',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: '$$nope', buckets: 2 } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$bucketAuto/granularity-unknown',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: '$a', buckets: 2, granularity: 'x' } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(40257, 'Location40257', "Unknown rounding granularity 'x'"),
});
add({
  id: 'stage/$bucketAuto/granularity-not-a-string',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: '$a', buckets: 2, granularity: 5 } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(
    40261,
    'Location40261',
    "The $bucketAuto 'granularity' field must be a string, but found type: int"
  ),
});
add({
  id: 'stage/$bucketAuto/unknown-option',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: '$a', buckets: 2, x: 1 } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(40245, 'Location40245', 'Unrecognized option to $bucketAuto: x'),
});
add({
  id: 'stage/$bucketAuto/group-by-unknown-operator-before-buckets-type',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: { $nope: 1 }, buckets: 'x' } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$densify/unknown-field',
  entry: 'aggregate',
  operand: [{ $densify: { field: 'a', range: { step: 1, bounds: 'full' }, x: 1 } }],
  covers: ['stage:$densify'],
  expected: cmd(40415, 'IDLUnknownField', "BSON field '$densify.x' is an unknown field."),
});
add({
  id: 'stage/$densify/unknown-range-field',
  entry: 'aggregate',
  operand: [{ $densify: { field: 'a', range: { step: 1, bounds: 'full', x: 1 } } }],
  covers: ['stage:$densify'],
  expected: cmd(40415, 'IDLUnknownField', "BSON field '$densify.range.x' is an unknown field."),
});
add({
  id: 'stage/$densify/partition-field-dollar',
  entry: 'aggregate',
  operand: [
    { $densify: { field: 'a', range: { step: 1, bounds: 'full' }, partitionByFields: ['$b'] } },
  ],
  covers: ['stage:$densify'],
  expected: cmd(
    16410,
    'Location16410',
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$b'."
  ),
});
add({
  id: 'stage/$densify/partition-field-not-a-string',
  entry: 'aggregate',
  operand: [
    { $densify: { field: 'a', range: { step: 1, bounds: 'full' }, partitionByFields: [1] } },
  ],
  covers: ['stage:$densify'],
  expected: cmd(
    14,
    'TypeMismatch',
    "BSON field '$densify.partitionByFields.0' is the wrong type 'int', expected type 'string'"
  ),
});
add({
  id: 'stage/$densify/step-zero',
  entry: 'aggregate',
  operand: [{ $densify: { field: 'a', range: { step: 0, bounds: 'full' } } }],
  covers: ['stage:$densify'],
  expected: cmd(
    5733401,
    'Location5733401',
    'The step parameter in a range statement must be a strictly positive numeric value'
  ),
});
add({
  id: 'stage/$fill/unknown-field',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { method: 'locf' } }, x: 1 } }],
  covers: ['stage:$fill'],
  expected: cmd(40415, 'IDLUnknownField', "BSON field '$fill.x' is an unknown field."),
});
add({
  id: 'stage/$fill/value-arity',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { value: { $abs: [] } } } } }],
  covers: ['stage:$fill', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Invalid $addFields :: caused by :: Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'stage/$fill/value-unknown-operator-in-object',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { value: { x: { $nope: 1 } } } } } }],
  covers: ['stage:$fill'],
  expected: cmd(
    168,
    'InvalidPipelineOperator',
    "Invalid $addFields :: caused by :: Unrecognized expression '$nope'"
  ),
});
add({
  id: 'stage/$fill/value-undefined-variable',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { value: '$$nope' } } } }],
  covers: ['stage:$fill'],
  expected: cmd(
    17276,
    'Location17276',
    'Invalid $addFields :: caused by :: Use of undefined variable: nope'
  ),
});
add({
  id: 'stage/$fill/partition-by-unknown-operator',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { method: 'locf' } }, partitionBy: { $nope: 1 } } }],
  covers: ['stage:$fill'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$fill/partition-by-undefined-variable',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { method: 'locf' } }, partitionBy: '$$nope' } }],
  covers: ['stage:$fill'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$fill/partition-field-dollar',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { method: 'locf' } }, partitionByFields: ['$x'] } }],
  covers: ['stage:$fill'],
  expected: cmd(
    16410,
    'Location16410',
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$x'."
  ),
});
add({
  id: 'stage/$fill/partition-field-not-a-string',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { method: 'locf' } }, partitionByFields: [1] } }],
  covers: ['stage:$fill'],
  expected: cmd(
    14,
    'TypeMismatch',
    "BSON field '$fill.partitionByFields.0' is the wrong type 'int', expected type 'string'"
  ),
});
add({
  id: 'stage/$fill/output-not-an-object',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: 5 } } }],
  covers: ['stage:$fill'],
  expected: cmd(
    6050200,
    'Location6050200',
    'Each fill output specification must be an object with exactly one field'
  ),
});
add({
  id: 'stage/$fill/method-unknown',
  entry: 'aggregate',
  operand: [{ $fill: { output: { a: { method: 'x' } } } }],
  covers: ['stage:$fill'],
  expected: cmd(6050202, 'Location6050202', 'Method must be either locf or linear'),
});
add({
  id: 'stage/$setWindowFields/partition-by-unknown-operator',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { partitionBy: { $nope: 1 }, output: { a: { $sum: 1 } } } }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$setWindowFields/partition-by-undefined-variable',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { partitionBy: '$$nope', output: { a: { $sum: 1 } } } }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$setWindowFields/partition-by-arity',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { partitionBy: { $abs: [] }, output: { a: { $sum: 1 } } } }],
  covers: ['stage:$setWindowFields', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'stage/$setWindowFields/window-bound-not-a-keyword',
  entry: 'aggregate',
  operand: [
    {
      $setWindowFields: {
        sortBy: { a: 1 },
        output: { a: { $sum: '$a', window: { documents: ['x', 1] } } },
      },
    },
  ],
  covers: ['stage:$setWindowFields'],
  expected: cmd(9, 'FailedToParse', "Window bounds must be 'unbounded', 'current', or a number."),
});
add({
  id: 'stage/$setWindowFields/window-bounds-reversed',
  entry: 'aggregate',
  operand: [
    {
      $setWindowFields: {
        sortBy: { a: 1 },
        output: { a: { $sum: '$a', window: { documents: [1, 0] } } },
      },
    },
  ],
  covers: ['stage:$setWindowFields'],
  expected: cmd(5339900, 'Location5339900', 'Lower bound must not exceed upper bound: [1, 0]'),
});
add({
  id: 'stage/$setWindowFields/window-bounds-one-element',
  entry: 'aggregate',
  operand: [
    {
      $setWindowFields: {
        sortBy: { a: 1 },
        output: { a: { $sum: '$a', window: { documents: [1] } } },
      },
    },
  ],
  covers: ['stage:$setWindowFields'],
  expected: cmd(9, 'FailedToParse', 'Window bounds must be a 2-element array: documents: [ 1 ]'),
});
add({
  id: 'stage/$setWindowFields/window-documents-and-range',
  entry: 'aggregate',
  operand: [
    {
      $setWindowFields: {
        sortBy: { a: 1 },
        output: { a: { $sum: '$a', window: { documents: [1, 2], range: [1, 2] } } },
      },
    },
  ],
  covers: ['stage:$setWindowFields'],
  expected: cmd(
    9,
    'FailedToParse',
    "Window bounds can specify either 'documents' or 'unit', not both."
  ),
});
add({
  id: 'stage/$setWindowFields/window-unknown-key',
  entry: 'aggregate',
  operand: [
    {
      $setWindowFields: {
        sortBy: { a: 1 },
        output: { a: { $sum: '$a', window: { foo: [1, 2] } } },
      },
    },
  ],
  covers: ['stage:$setWindowFields'],
  expected: cmd(
    9,
    'FailedToParse',
    "'window' field can only contain 'documents' as the only argument or 'range' with an optional 'unit' field"
  ),
});
add({
  id: 'stage/$setWindowFields/window-not-an-object',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { sortBy: { a: 1 }, output: { a: { $sum: '$a', window: 5 } } } }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(9, 'FailedToParse', "'window' field must be an object"),
});
add({
  id: 'stage/$setWindowFields/range-needs-one-sort-field',
  entry: 'aggregate',
  operand: [
    {
      $setWindowFields: {
        sortBy: { a: 1, b: 1 },
        output: { a: { $sum: '$a', window: { range: [1, 2] } } },
      },
    },
  ],
  covers: ['stage:$setWindowFields'],
  expected: cmd(5339902, 'Location5339902', 'Range-based bounds require sortBy a single field'),
});
add({
  id: 'stage/$setWindowFields/range-without-sort',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { output: { a: { $sum: '$a', window: { range: [1, 2] } } } } }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(5339902, 'Location5339902', 'Range-based bounds require sortBy a single field'),
});
add({
  id: 'stage/$setWindowFields/sort-by-bad-direction',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { sortBy: { a: 'x' }, output: { a: { $sum: '$a' } } } }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(15974, 'Location15974', 'Illegal key in $sort specification: a: "x"'),
});
add({
  id: 'stage/$setWindowFields/sort-by-not-an-object',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { sortBy: 5, output: { a: { $sum: 1 } } } }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(
    14,
    'TypeMismatch',
    "BSON field '$setWindowFields.sortBy' is the wrong type 'int', expected type 'object'"
  ),
});
add({
  id: 'stage/$setWindowFields/derivative-unknown-operator',
  entry: 'aggregate',
  operand: [
    {
      $setWindowFields: {
        sortBy: { a: 1 },
        output: { a: { $derivative: { input: { $nope: 1 } } } },
      },
    },
  ],
  covers: ['stage:$setWindowFields'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$setWindowFields/locf-unknown-operator',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { sortBy: { a: 1 }, output: { a: { $locf: { $nope: 1 } } } } }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$graphLookup/restrict-in-not-array',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        restrictSearchWithMatch: { a: { $in: 1 } },
      },
    },
  ],
  covers: ['stage:$graphLookup', 'matcher:$in'],
  expected: cmd(
    2,
    'BadValue',
    "Failed to parse 'restrictSearchWithMatch' option to $graphLookup :: caused by :: $in needs an array"
  ),
});
add({
  id: 'stage/$graphLookup/restrict-unknown-operator',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        restrictSearchWithMatch: { a: { $bogus: 1 } },
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(
    2,
    'BadValue',
    "Failed to parse 'restrictSearchWithMatch' option to $graphLookup :: caused by :: unknown operator: $bogus"
  ),
});
add({
  id: 'stage/$graphLookup/restrict-unknown-top-level-operator',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        restrictSearchWithMatch: { $nope: 1 },
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(
    2,
    'BadValue',
    "Failed to parse 'restrictSearchWithMatch' option to $graphLookup :: caused by :: unknown top level operator: $nope. If you have a field name that starts with a '$' symbol, consider using $getField or $setField."
  ),
});
add({
  id: 'stage/$graphLookup/restrict-and-not-array',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        restrictSearchWithMatch: { $and: 5 },
      },
    },
  ],
  covers: ['stage:$graphLookup', 'top:$and'],
  expected: cmd(
    2,
    'BadValue',
    "Failed to parse 'restrictSearchWithMatch' option to $graphLookup :: caused by :: $and argument must be an array"
  ),
});
add({
  id: 'stage/$graphLookup/restrict-near',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        restrictSearchWithMatch: { a: { $near: [0, 0] } },
      },
    },
  ],
  covers: ['stage:$graphLookup', 'matcher:$near'],
  expected: cmd(
    5626500,
    'Location5626500',
    "Failed to parse 'restrictSearchWithMatch' option to $graphLookup :: caused by :: $geoNear, $near, and $nearSphere are not allowed in this context, as these operators require sorting geospatial data. If you do not need sort, consider using $geoWithin instead. Check out https://dochub.mongodb.org/core/near-sort-operation and https://dochub.mongodb.org/core/nearSphere-sort-operationfor more details."
  ),
});
add({
  id: 'stage/$graphLookup/restrict-text',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        restrictSearchWithMatch: { $text: { $search: 'x' } },
      },
    },
  ],
  covers: ['stage:$graphLookup', 'top:$text'],
  expected: cmd(
    2,
    'BadValue',
    "Failed to parse 'restrictSearchWithMatch' option to $graphLookup :: caused by :: $text is not allowed in this context"
  ),
});
add({
  id: 'stage/$graphLookup/start-with-unknown-operator',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: { $nope: 1 },
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$graphLookup/start-with-undefined-variable',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$$nope',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$graphLookup/start-with-arity',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: { $abs: [] },
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
      },
    },
  ],
  covers: ['stage:$graphLookup', 'operator:$abs'],
  expected: cmd(
    16020,
    'Location16020',
    'Expression $abs takes exactly 1 arguments. 0 were passed in.'
  ),
});
add({
  id: 'stage/$graphLookup/start-with-undefined-variable-in-object',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: { a: '$$nope' },
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(17276, 'Location17276', 'Use of undefined variable: nope'),
});
add({
  id: 'stage/$graphLookup/start-with-before-restrict',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: { $nope: 1 },
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        restrictSearchWithMatch: { a: { $in: 1 } },
      },
    },
  ],
  covers: ['stage:$graphLookup', 'matcher:$in'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$graphLookup/depth-field-dollar',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        depthField: '$x',
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(
    16410,
    'Location16410',
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$x'."
  ),
});
add({
  id: 'stage/$graphLookup/depth-field-not-a-string',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        depthField: 5,
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(40103, 'Location40103', 'expected string as argument for depthField, found: int'),
});
add({
  id: 'stage/$graphLookup/as-dollar',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: '$x',
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(
    16410,
    'Location16410',
    "Consider using $getField or $setField for a field path with '.' or '$'. :: caused by :: FieldPath field names may not start with '$', given '$x'."
  ),
});
add({
  id: 'stage/$graphLookup/connect-to-not-a-string',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 5,
        as: 'j',
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(
    40103,
    'Location40103',
    'expected string as argument for connectToField, found: int'
  ),
});
add({
  id: 'stage/$graphLookup/max-depth-negative',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        maxDepth: -1,
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(40101, 'Location40101', 'maxDepth requires a nonnegative argument, found: -1'),
});
add({
  id: 'stage/$graphLookup/restrict-before-max-depth',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        restrictSearchWithMatch: { a: { $in: 1 } },
        maxDepth: -1,
      },
    },
  ],
  covers: ['stage:$graphLookup', 'matcher:$in'],
  expected: cmd(
    2,
    'BadValue',
    "Failed to parse 'restrictSearchWithMatch' option to $graphLookup :: caused by :: $in needs an array"
  ),
});
add({
  id: 'stage/$geoNear/query-in-not-array',
  entry: 'aggregate',
  operand: [{ $geoNear: { near: [0, 0], distanceField: 'd', query: { a: { $in: 1 } } } }],
  covers: ['stage:$geoNear', 'matcher:$in'],
  expected: cmd(2, 'BadValue', '$in needs an array'),
});
add({
  id: 'stage/$geoNear/query-unknown-operator',
  entry: 'aggregate',
  operand: [{ $geoNear: { near: [0, 0], distanceField: 'd', query: { $nope: 1 } } }],
  covers: ['stage:$geoNear'],
  expected: cmd(
    2,
    'BadValue',
    "unknown top level operator: $nope. If you have a field name that starts with a '$' symbol, consider using $getField or $setField."
  ),
});
add({
  id: 'stage/$geoNear/query-not-an-object',
  entry: 'aggregate',
  operand: [{ $geoNear: { near: [0, 0], distanceField: 'd', query: 5 } }],
  covers: ['stage:$geoNear'],
  expected: cmd(14, 'TypeMismatch', 'query must be an object'),
});
add({
  id: 'stage/$geoNear/query-expr-unknown-operator',
  entry: 'aggregate',
  operand: [{ $geoNear: { near: [0, 0], distanceField: 'd', query: { $expr: { $nope: 1 } } } }],
  covers: ['stage:$geoNear', 'top:$expr'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$geoNear/key-not-a-string',
  entry: 'aggregate',
  operand: [{ $geoNear: { near: [0, 0], distanceField: 'd', key: 5 } }],
  covers: ['stage:$geoNear'],
  expected: cmd(
    14,
    'TypeMismatch',
    "$geoNear parameter 'key' must be of type string but found type: int"
  ),
});
add({
  id: 'stage/$geoNear/unknown-argument',
  entry: 'aggregate',
  operand: [{ $geoNear: { near: [0, 0], distanceField: 'd', x: 1 } }],
  covers: ['stage:$geoNear'],
  expected: cmd(2, 'BadValue', 'Unknown argument to $geoNear: x'),
});
add({
  id: 'stage/$geoNear/distance-multiplier-not-a-number',
  entry: 'aggregate',
  operand: [{ $geoNear: { near: [0, 0], distanceField: 'd', distanceMultiplier: 'x' } }],
  covers: ['stage:$geoNear'],
  expected: cmd(14, 'TypeMismatch', 'distanceMultiplier must be a number'),
});
add({
  id: 'stage/$geoNear/missing-near',
  entry: 'aggregate',
  operand: [{ $geoNear: { distanceField: 'd' } }],
  covers: ['stage:$geoNear'],
  expected: cmd(5860400, 'Location5860400', "$geoNear requires a 'near' argument"),
});
add({
  id: 'stage/$merge/let-with-merge-mode',
  entry: 'aggregate',
  operand: [{ $merge: { into: OTHER, let: { x: { $nope: 1 } } } }],
  covers: ['stage:$merge'],
  expected: cmd(
    51199,
    'Location51199',
    "Cannot use 'let' variables with 'whenMatched: merge' mode"
  ),
});
add({
  id: 'stage/$merge/let-with-explicit-merge-mode',
  entry: 'aggregate',
  operand: [{ $merge: { into: OTHER, let: { x: 1 }, whenMatched: 'merge' } }],
  covers: ['stage:$merge'],
  expected: cmd(
    51199,
    'Location51199',
    "Cannot use 'let' variables with 'whenMatched: merge' mode"
  ),
});
add({
  id: 'stage/$merge/let-unknown-operator',
  entry: 'aggregate',
  operand: [
    { $merge: { into: OTHER, let: { x: { $nope: 1 } }, whenMatched: [{ $set: { a: '$$x' } }] } },
  ],
  covers: ['stage:$merge', 'stage:$set'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$merge/let-not-an-object',
  entry: 'aggregate',
  operand: [{ $merge: { into: OTHER, let: 5, whenMatched: [{ $set: { a: 1 } }] } }],
  covers: ['stage:$merge', 'stage:$set'],
  expected: cmd(
    14,
    'TypeMismatch',
    "BSON field '$merge.let' is the wrong type 'int', expected type 'object'"
  ),
});
add({
  id: 'stage/$merge/let-name-upper-case',
  entry: 'aggregate',
  operand: [{ $merge: { into: OTHER, let: { X: 1 }, whenMatched: [{ $set: { a: 1 } }] } }],
  covers: ['stage:$merge', 'stage:$set'],
  expected: cmd(
    9,
    'FailedToParse',
    "'X' starts with an invalid character for a user variable name"
  ),
});
add({
  id: 'stage/$merge/when-matched-number',
  entry: 'aggregate',
  operand: [{ $merge: { into: OTHER, whenMatched: 5 } }],
  covers: ['stage:$merge'],
  expected: cmd(
    51191,
    'Location51191',
    "$merge 'whenMatched' field  must be either a string or an array, but found int"
  ),
});
add({
  id: 'stage/$merge/on-number',
  entry: 'aggregate',
  operand: [{ $merge: { into: OTHER, on: 5 } }],
  covers: ['stage:$merge'],
  expected: cmd(
    51186,
    'Location51186',
    "$merge 'on' field  must be either a string or an array of strings, but found int"
  ),
});
add({
  id: 'stage/$merge/when-not-matched-unknown',
  entry: 'aggregate',
  operand: [{ $merge: { into: OTHER, whenNotMatched: 'x' } }],
  covers: ['stage:$merge'],
  expected: cmd(
    2,
    'BadValue',
    "Enumeration value 'x' for field '$merge.whenNotMatched' is not a valid value."
  ),
});
add({
  id: 'stage/$out/number',
  entry: 'aggregate',
  operand: [{ $out: 5 }],
  covers: ['stage:$out'],
  expected: cmd(
    16990,
    'Location16990',
    '$out only supports a string or object argument, but found int'
  ),
});
add({
  id: 'stage/$out/missing-coll',
  entry: 'aggregate',
  operand: [{ $out: {} }],
  covers: ['stage:$out'],
  expected: cmd(
    40414,
    'IDLFailedToParse',
    "BSON field '$out.coll' is missing but a required field"
  ),
});
add({
  id: 'stage/$out/unknown-field',
  entry: 'aggregate',
  operand: [{ $out: { db: 'x', coll: 'x', x: 1 } }],
  covers: ['stage:$out'],
  expected: cmd(40415, 'IDLUnknownField', "BSON field '$out.x' is an unknown field."),
});
add({
  id: 'stage/$out/special-collection',
  entry: 'aggregate',
  operand: [{ $out: 'system.x' }],
  covers: ['stage:$out'],
  expected: cmd(17385, 'Location17385', "Can't $out to special collection: system.x"),
});
add({
  id: 'stage/$limit/not-a-number',
  entry: 'aggregate',
  operand: [{ $limit: 'x' }],
  covers: ['stage:$limit'],
  expected: cmd(
    5107201,
    'Location5107201',
    'invalid argument to $limit stage: Expected a number in: $limit: "x"'
  ),
});
add({
  id: 'stage/$limit/negative',
  entry: 'aggregate',
  operand: [{ $limit: -1 }],
  covers: ['stage:$limit'],
  expected: cmd(
    5107201,
    'Location5107201',
    'invalid argument to $limit stage: Expected a non-negative number in: $limit: -1'
  ),
});
add({
  id: 'stage/$limit/zero',
  entry: 'aggregate',
  operand: [{ $limit: 0 }],
  covers: ['stage:$limit'],
  expected: cmd(15958, 'Location15958', 'the limit must be positive'),
});
add({
  id: 'stage/$limit/fraction',
  entry: 'aggregate',
  operand: [{ $limit: 1.5 }],
  covers: ['stage:$limit'],
  expected: cmd(
    5107201,
    'Location5107201',
    'invalid argument to $limit stage: Expected an integer: $limit: 1.5'
  ),
});
add({
  id: 'stage/$skip/not-a-number',
  entry: 'aggregate',
  operand: [{ $skip: 'x' }],
  covers: ['stage:$skip'],
  expected: cmd(
    5107200,
    'Location5107200',
    'invalid argument to $skip stage: Expected a number in: $skip: "x"'
  ),
});
add({
  id: 'stage/$skip/negative',
  entry: 'aggregate',
  operand: [{ $skip: -1 }],
  covers: ['stage:$skip'],
  expected: cmd(
    5107200,
    'Location5107200',
    'invalid argument to $skip stage: Expected a non-negative number in: $skip: -1'
  ),
});
add({
  id: 'stage/$skip/fraction',
  entry: 'aggregate',
  operand: [{ $skip: 1.5 }],
  covers: ['stage:$skip'],
  expected: cmd(
    5107200,
    'Location5107200',
    'invalid argument to $skip stage: Expected an integer: $skip: 1.5'
  ),
});
add({
  id: 'stage/$count/empty',
  entry: 'aggregate',
  operand: [{ $count: '' }],
  covers: ['stage:$count'],
  expected: cmd(40157, 'Location40157', 'the count field must be a non-empty string'),
});
add({
  id: 'stage/$count/dotted',
  entry: 'aggregate',
  operand: [{ $count: 'a.b' }],
  covers: ['stage:$count'],
  expected: cmd(40160, 'Location40160', "the count field cannot contain '.'"),
});
add({
  id: 'stage/$count/dollar',
  entry: 'aggregate',
  operand: [{ $count: '$a' }],
  covers: ['stage:$count'],
  expected: cmd(40158, 'Location40158', 'the count field cannot be a $-prefixed path'),
});
add({
  id: 'stage/$count/number',
  entry: 'aggregate',
  operand: [{ $count: 5 }],
  covers: ['stage:$count'],
  expected: cmd(40156, 'Location40156', 'the count field must be a non-empty string'),
});
add({
  id: 'stage/$unwind/number',
  entry: 'aggregate',
  operand: [{ $unwind: 5 }],
  covers: ['stage:$unwind'],
  expected: cmd(
    15981,
    'Location15981',
    'expected either a string or an object as specification for $unwind stage, got int'
  ),
});
add({
  id: 'stage/$unwind/no-path',
  entry: 'aggregate',
  operand: [{ $unwind: {} }],
  covers: ['stage:$unwind'],
  expected: cmd(28812, 'Location28812', 'no path specified to $unwind stage'),
});
add({
  id: 'stage/$unwind/path-without-dollar',
  entry: 'aggregate',
  operand: [{ $unwind: { path: 'a' } }],
  covers: ['stage:$unwind'],
  expected: cmd(
    28818,
    'Location28818',
    "path option to $unwind stage should be prefixed with a '$': a"
  ),
});
add({
  id: 'stage/$unwind/index-with-dollar',
  entry: 'aggregate',
  operand: [{ $unwind: { path: '$a', includeArrayIndex: '$x' } }],
  covers: ['stage:$unwind'],
  expected: cmd(
    28822,
    'Location28822',
    "includeArrayIndex option to $unwind stage should not be prefixed with a '$': $x"
  ),
});
add({
  id: 'stage/$unwind/preserve-not-a-bool',
  entry: 'aggregate',
  operand: [{ $unwind: { path: '$a', preserveNullAndEmptyArrays: 1 } }],
  covers: ['stage:$unwind'],
  expected: cmd(
    28809,
    'Location28809',
    'expected a boolean for the preserveNullAndEmptyArrays option to $unwind stage, got int'
  ),
});
add({
  id: 'stage/$unwind/unknown-option',
  entry: 'aggregate',
  operand: [{ $unwind: { path: '$a', foo: 1 } }],
  covers: ['stage:$unwind'],
  expected: cmd(28811, 'Location28811', 'unrecognized option to $unwind stage: foo'),
});
add({
  id: 'stage/$sample/no-size',
  entry: 'aggregate',
  operand: [{ $sample: {} }],
  covers: ['stage:$sample'],
  expected: cmd(28749, 'Location28749', '$sample stage must specify a size'),
});
add({
  id: 'stage/$sample/size-not-a-number',
  entry: 'aggregate',
  operand: [{ $sample: { size: 'x' } }],
  covers: ['stage:$sample'],
  expected: cmd(28746, 'Location28746', 'size argument to $sample must be a number'),
});
add({
  id: 'stage/$sample/size-negative',
  entry: 'aggregate',
  operand: [{ $sample: { size: -1 } }],
  covers: ['stage:$sample'],
  expected: cmd(28747, 'Location28747', 'size argument to $sample must be a positive integer'),
});
add({
  id: 'stage/$sample/unknown-option',
  entry: 'aggregate',
  operand: [{ $sample: { size: 1, x: 1 } }],
  covers: ['stage:$sample'],
  expected: cmd(28748, 'Location28748', 'unrecognized option to $sample: x'),
});
add({
  id: 'stage/$sample/number',
  entry: 'aggregate',
  operand: [{ $sample: 5 }],
  covers: ['stage:$sample'],
  expected: cmd(28745, 'Location28745', 'the $sample stage specification must be an object'),
});
add({
  id: 'stage/$unset/number',
  entry: 'aggregate',
  operand: [{ $unset: 5 }],
  covers: ['stage:$unset'],
  expected: cmd(31002, 'Location31002', '$unset specification must be a string or an array'),
});
add({
  id: 'stage/$unset/empty-array',
  entry: 'aggregate',
  operand: [{ $unset: [] }],
  covers: ['stage:$unset'],
  expected: cmd(
    31119,
    'Location31119',
    '$unset specification must be a string or an array with at least one field'
  ),
});
add({
  id: 'stage/$unset/array-of-numbers',
  entry: 'aggregate',
  operand: [{ $unset: [1] }],
  covers: ['stage:$unset'],
  expected: cmd(
    31120,
    'Location31120',
    '$unset specification must be a string or an array containing only string values'
  ),
});
add({
  id: 'stage/$unset/empty-string',
  entry: 'aggregate',
  operand: [{ $unset: '' }],
  covers: ['stage:$unset'],
  expected: cmd(
    40352,
    'Location40352',
    'Invalid $unset :: caused by :: FieldPath cannot be constructed with empty string'
  ),
});
add({
  id: 'stage/$bucket/empty',
  entry: 'aggregate',
  operand: [{ $bucket: {} }],
  covers: ['stage:$bucket'],
  expected: cmd(
    40198,
    'Location40198',
    "$bucket requires 'groupBy' and 'boundaries' to be specified."
  ),
});
add({
  id: 'stage/$bucket/one-boundary',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [1] } }],
  covers: ['stage:$bucket'],
  expected: cmd(
    40192,
    'Location40192',
    "The $bucket 'boundaries' field must have at least 2 values, but found 1 value(s)."
  ),
});
add({
  id: 'stage/$bucket/unknown-option',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [1, 2], x: 1 } }],
  covers: ['stage:$bucket'],
  expected: cmd(40197, 'Location40197', 'Unrecognized option to $bucket: x.'),
});
add({
  id: 'stage/$bucket/unknown-accumulator',
  entry: 'aggregate',
  operand: [{ $bucket: { groupBy: '$a', boundaries: [1, 2], output: { x: { $bogus: 1 } } } }],
  covers: ['stage:$bucket'],
  expected: cmd(15952, 'Location15952', "unknown group operator '$bogus'"),
});
add({
  id: 'stage/$bucket/accumulator-unknown-operator',
  entry: 'aggregate',
  operand: [
    { $bucket: { groupBy: '$a', boundaries: [1, 2], output: { x: { $sum: { $nope: 1 } } } } },
  ],
  covers: ['stage:$bucket'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$bucketAuto/empty',
  entry: 'aggregate',
  operand: [{ $bucketAuto: {} }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(
    40246,
    'Location40246',
    "$bucketAuto requires 'groupBy' and 'buckets' to be specified"
  ),
});
add({
  id: 'stage/$bucketAuto/buckets-zero',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: '$a', buckets: 0 } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(
    40243,
    'Location40243',
    "The $bucketAuto 'buckets' field must be greater than 0, but found: 0"
  ),
});
add({
  id: 'stage/$bucketAuto/unknown-accumulator',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: '$a', buckets: 2, output: { x: { $bogus: 1 } } } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(15952, 'Location15952', "unknown group operator '$bogus'"),
});
add({
  id: 'stage/$bucketAuto/accumulator-unknown-operator',
  entry: 'aggregate',
  operand: [{ $bucketAuto: { groupBy: '$a', buckets: 2, output: { x: { $sum: { $nope: 1 } } } } }],
  covers: ['stage:$bucketAuto'],
  expected: cmd(168, 'InvalidPipelineOperator', "Unrecognized expression '$nope'"),
});
add({
  id: 'stage/$graphLookup/empty',
  entry: 'aggregate',
  operand: [{ $graphLookup: {} }],
  covers: ['stage:$graphLookup'],
  expected: cmd(
    9,
    'FailedToParse',
    "missing 'from' option to $graphLookup stage specification: {}"
  ),
});
add({
  id: 'stage/$graphLookup/max-depth-string',
  entry: 'aggregate',
  operand: [
    {
      $graphLookup: {
        from: OTHER,
        startWith: '$a',
        connectFromField: 'a',
        connectToField: 'a',
        as: 'j',
        maxDepth: 'x',
      },
    },
  ],
  covers: ['stage:$graphLookup'],
  expected: cmd(40100, 'Location40100', 'maxDepth must be numeric, found type: string'),
});
add({
  id: 'stage/$setWindowFields/empty',
  entry: 'aggregate',
  operand: [{ $setWindowFields: {} }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(
    40414,
    'IDLFailedToParse',
    "BSON field '$setWindowFields.output' is missing but a required field"
  ),
});
add({
  id: 'stage/$setWindowFields/unknown-window-function',
  entry: 'aggregate',
  operand: [{ $setWindowFields: { sortBy: { a: 1 }, output: { a: { $bogus: 1 } } } }],
  covers: ['stage:$setWindowFields'],
  expected: cmd(9, 'FailedToParse', 'Unrecognized window function, $bogus'),
});
add({
  id: 'stage/$fill/empty',
  entry: 'aggregate',
  operand: [{ $fill: {} }],
  covers: ['stage:$fill'],
  expected: cmd(
    40414,
    'IDLFailedToParse',
    "BSON field '$fill.output' is missing but a required field"
  ),
});
add({
  id: 'stage/$densify/empty',
  entry: 'aggregate',
  operand: [{ $densify: {} }],
  covers: ['stage:$densify'],
  expected: cmd(
    40414,
    'IDLFailedToParse',
    "BSON field '$densify.field' is missing but a required field"
  ),
});

export const ORACLE_ROWS: readonly OracleRow[] = rows;
