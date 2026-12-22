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
  'piece-7': 'piece 7: family 4d, date operators (no task yet)',
  'piece-8': 'piece 8: family 4e, type conversion, object and trigonometry (no task yet)',
  'piece-9': 'piece 9: family 4f, accumulators: $group, windows, $project (no task yet)',
  'piece-10': 'piece 10: stage preparation, nested pipelines, scope (no task yet)',
  'piece-11': 'piece 11: update pipelines (no task yet)',
  'piece-12': 'piece 12: close, tripwire, docs (no task yet)',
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
    owner: 'MAN-87',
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
  owner: 'MAN-87',
});
add({
  id: 'filter/in-not-array/arrayFilters',
  entry: 'arrayFilters',
  operand: [{ e: { $in: 1 } }],
  covers: ['matcher:$in'],
  expected: write(2, `Error parsing array filter :: caused by :: ${NOT_ARRAY}`),
  owner: 'MAN-87',
});
add({
  id: 'filter/in-not-array/pull',
  entry: 'pull',
  operand: { $in: 1 },
  covers: ['matcher:$in'],
  expected: write(2, NOT_ARRAY),
  owner: 'MAN-87',
});
add({
  id: 'filter/in-not-array/elemMatchProjection',
  entry: 'elemMatchProjection',
  operand: { x: { $in: 1 } },
  covers: ['matcher:$in'],
  expected: BAD_VALUE(NOT_ARRAY),
  owner: 'MAN-87',
});
add({
  // Green today: MangoDB already walks a listCollections filter eagerly.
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
  add({ id: `filter/${id}`, entry: 'find', operand, covers, expected, owner: 'MAN-87', note });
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
