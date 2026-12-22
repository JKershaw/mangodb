/**
 * The expression parse contract (MAN-88; written at the top of `src/aggregation/operators/index.ts`).
 *
 * Two things are pinned here that the oracle table cannot see:
 *  - for every migrated operator, the handler evaluates exactly the operands its parse function
 *    returned, with exactly the variables the operand declared, so the walk cannot miss a
 *    binder the evaluator honours;
 *  - what the walk accepts: valid input the server accepts (binders at depth, system
 *    variables, `$literal` payloads, names that look like syntax) passes untouched.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { operators, parsers } from '../../../src/aggregation/operators/index.ts';
import { DATE_PART_OPERATORS } from '../../../src/aggregation/operators/date.ts';
import { operandsOf } from '../../../src/aggregation/operand.ts';
import { prepareExpression, prepareStageExpressions } from '../../../src/aggregation/parse.ts';
import { evaluateExpression as evaluateUnprepared } from '../../../src/aggregation/expression.ts';
import { markPreparedDeep } from '../../../src/parse-tripwire.ts';

/**
 * These tests drive the evaluator directly, with expressions (some malformed on purpose) that
 * no command walked, so they tell the parse tripwire that they are data. The walk's own tests
 * use `prepareExpression`.
 */
const evaluateExpression: typeof evaluateUnprepared = (expr, doc, vars) => {
  markPreparedDeep(expr);
  return evaluateUnprepared(expr, doc, vars);
};
import { MongoServerError } from '../../../src/errors.ts';

const STR = { $literal: 'abc' };
const SUB = { $literal: 'b' };
/** A string that reads the outer variable, so the handler must pass its variables on. */
const OUTER_STR = { $toString: '$$outerVar' };

/** Valid arguments of every migrated operator, with a document they can run on. */
/** A date, and one that reads the outer variable, for the date family's samples. */
const DATE = new Date(Date.UTC(2020, 5, 15, 12, 30, 45, 123));
const OUTER_DATE = { $cond: [{ $eq: ['$$outerVar', 1] }, DATE, DATE] };
const HEX = { $literal: '5f0000000000000000000000' };

const SAMPLES: Record<string, unknown[]> = {
  // Family 4d, date (MAN-92): a bare expression, a list of one and the named form, which
  // may hold a `timezone` operand the handlers of the other operators do not read.
  ...Object.fromEntries(
    DATE_PART_OPERATORS.map((op) => [
      op,
      [DATE, [DATE], { date: DATE }, OUTER_DATE, { date: OUTER_DATE }],
    ])
  ),
  $dateAdd: [
    { startDate: DATE, unit: 'day', amount: 1 },
    {
      startDate: OUTER_DATE,
      unit: { $concat: ['da', 'y'] },
      amount: { $add: ['$$outerVar', 1] },
      timezone: 'UTC',
    },
  ],
  $dateSubtract: [
    { startDate: DATE, unit: 'month', amount: 1 },
    { startDate: OUTER_DATE, unit: 'day', amount: '$$outerVar' },
  ],
  $dateDiff: [
    { startDate: DATE, endDate: OUTER_DATE, unit: 'day' },
    {
      startDate: OUTER_DATE,
      endDate: DATE,
      unit: 'week',
      startOfWeek: { $concat: ['mon', 'day'] },
    },
  ],
  $dateFromParts: [
    { year: 2020, month: { $add: ['$$outerVar', 1] }, day: '$a', hour: 3, timezone: 'UTC' },
    { isoWeekYear: 2020, isoWeek: '$a', isoDayOfWeek: { $add: ['$$outerVar', 1] } },
  ],
  $dateToParts: [
    { date: DATE },
    { date: OUTER_DATE, iso8601: true },
    { date: DATE, iso8601: { $eq: ['$$outerVar', 1] }, timezone: 'UTC' },
  ],
  $dateFromString: [
    { dateString: '2020-06-15T12:30:45Z' },
    { dateString: { $concat: ['2020-06-15', 'T12:30:45Z'] }, onError: OUTER_DATE },
    { dateString: '$missing', onNull: OUTER_DATE },
  ],
  $dateToString: [
    { date: DATE },
    { date: OUTER_DATE, format: { $concat: ['%Y', '-%m'] }, onNull: '$$outerVar' },
    { date: '$missing', onNull: { $toString: '$$outerVar' } },
  ],
  // Family 4e, type conversion, object and trigonometry (MAN-93): a bare expression and a list
  // of one are the same argument; `a` is 1 in DOC, which every trigonometric function accepts.
  ...Object.fromEntries(
    [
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
      '$toInt',
      '$toDouble',
      '$toBool',
      '$toLong',
      '$toDecimal',
      '$type',
      '$isNumber',
    ].map((op) => [op, ['$a', ['$a'], '$$outerVar']])
  ),
  $atan2: [
    ['$a', 1],
    ['$a', '$$outerVar'],
  ],
  $toDate: [DATE, [DATE], OUTER_DATE],
  $toObjectId: [HEX, [HEX], { $cond: [{ $eq: ['$$outerVar', 1] }, HEX, HEX] }],
  $convert: [
    { input: '$a', to: 'string' },
    { input: '$$outerVar', to: 'string', onError: '$$outerVar', onNull: '$a' },
    { input: '$missing', to: 'int', onNull: '$$outerVar' },
    { to: { $concat: ['str', 'ing'] }, input: '$a', format: '$$outerVar', byteOrder: 'big' },
  ],
  $getField: [
    'a',
    { field: 'a', input: '$$ROOT' },
    { field: { $concat: ['a', ''] }, input: { x: '$$outerVar', a: 1 } },
  ],
  $setField: [
    { field: 'z', input: { a: '$a' }, value: '$$outerVar' },
    { field: { $literal: '$z' }, input: '$$ROOT', value: { $add: ['$a', 1] } },
    { value: '$$REMOVE', input: { a: '$a' }, field: 'a' },
  ],
  $mergeObjects: [[], { a: '$$outerVar' }, [{ a: '$a' }, { b: '$$outerVar' }, null]],
  // Accumulators as expressions (MAN-94): a list of operands, or one
  $sum: [[], '$a', ['$a', '$$outerVar'], [['$a', 1]], { a: '$$outerVar' }],
  $avg: [[], '$a', ['$a', '$$outerVar'], [['$a', 1]]],
  $min: [[], '$a', ['$a', '$$outerVar'], [['$a', 1]]],
  $max: [[], '$a', ['$a', '$$outerVar'], [['$a', 1]]],
  $stdDevPop: [[], '$a', ['$a', '$$outerVar'], [['$a', 1]]],
  $stdDevSamp: [[], '$a', ['$a', '$$outerVar'], [['$a', 1]]],
  $cond: [['$a', 1, 2], { if: '$a', then: 'yes', else: 'no' }, [0, 1, 2]],
  $ifNull: [
    ['$missing', '$a'],
    ['$missing', '$missing2', 7],
  ],
  $switch: [
    {
      branches: [
        { case: 0, then: 1 },
        { case: '$a', then: 2 },
      ],
      default: 3,
    },
    { branches: [{ case: 0, then: 1 }], default: 3 },
  ],
  $let: [{ vars: { x: '$a', y: { $add: ['$a', 1] } }, in: ['$$x', '$$y'] }],
  $map: [
    { input: '$arr', as: 'e', in: { $add: ['$$e', 1] } },
    { input: '$arr', in: '$$this' },
  ],
  $filter: [
    { input: '$arr', as: 'e', cond: { $gt: ['$$e', 1] } },
    { input: '$arr', cond: '$$this' },
  ],
  $reduce: [{ input: '$arr', initialValue: 0, in: { $add: ['$$value', '$$this'] } }],
  // Family 4a (MAN-89): each in its list form and, where the server allows it, bare.
  $add: [[], '$a', ['$a', 1, { $abs: '$$outerVar' }]],
  $multiply: [[], '$a', ['$a', 2, '$$outerVar']],
  $subtract: [
    ['$a', 1],
    ['$a', '$$outerVar'],
  ],
  $divide: [
    ['$a', 2],
    ['$a', '$$outerVar'],
  ],
  $mod: [
    ['$a', 2],
    ['$a', '$$outerVar'],
  ],
  $pow: [
    ['$a', 2],
    ['$a', '$$outerVar'],
  ],
  $log: [
    ['$a', 10],
    ['$a', 2],
  ],
  $abs: ['$a', ['$a'], '$$outerVar'],
  $ceil: ['$a', ['$a'], '$$outerVar'],
  $floor: ['$a', ['$a'], '$$outerVar'],
  $exp: ['$a', ['$a']],
  $ln: ['$a', ['$a']],
  $log10: ['$a', ['$a']],
  $sqrt: ['$a', ['$a'], '$$outerVar'],
  $round: ['$a', ['$a'], ['$a', 1], ['$a', '$$outerVar']],
  $trunc: ['$a', ['$a'], ['$a', 1], ['$a', '$$outerVar']],
  $rand: [{}, []],
  $eq: [
    ['$a', 1],
    ['$a', '$$outerVar'],
  ],
  $ne: [['$a', 1]],
  $gt: [['$a', 1]],
  $gte: [['$a', 1]],
  $lt: [['$a', 1]],
  $lte: [['$a', 1]],
  $cmp: [['$a', 1]],
  $and: [[], '$a', ['$a', '$$outerVar']],
  $or: [[], '$a', ['$a', '$$outerVar']],
  $not: ['$a', ['$a'], '$$outerVar'],
  // Family 4b, string and regex (MAN-90): strings come from `$literal` and `$toString`, so the
  // handlers run on DOC (`a` is a number) without a type error.
  $concat: [[], STR, [STR, SUB, OUTER_STR]],
  $toUpper: [STR, [STR], OUTER_STR],
  $toLower: [STR, [STR], OUTER_STR],
  $strLenCP: [STR, [STR], OUTER_STR],
  $strLenBytes: [STR, [STR], OUTER_STR],
  $toString: ['$a', ['$a'], '$$outerVar'],
  $substrCP: [
    [STR, 0, 1],
    [STR, '$a', '$$outerVar'],
  ],
  $substrBytes: [
    [STR, 0, 1],
    [STR, '$a', '$$outerVar'],
  ],
  $strcasecmp: [
    [STR, SUB],
    [OUTER_STR, STR],
  ],
  $split: [
    [STR, SUB],
    [OUTER_STR, SUB],
  ],
  $indexOfCP: [
    [STR, SUB],
    [STR, SUB, 0],
    [STR, SUB, 0, '$$outerVar'],
  ],
  $indexOfBytes: [
    [STR, SUB],
    [STR, SUB, 0],
    [STR, SUB, 0, '$$outerVar'],
  ],
  $trim: [{ input: STR }, { input: STR, chars: SUB }, { input: OUTER_STR, chars: SUB }],
  $ltrim: [{ input: STR }, { input: STR, chars: SUB }, { input: OUTER_STR, chars: SUB }],
  $rtrim: [{ input: STR }, { input: STR, chars: SUB }, { input: OUTER_STR, chars: SUB }],
  $regexMatch: [
    { input: STR, regex: SUB },
    { input: STR, regex: SUB, options: { $literal: 'i' } },
    { input: OUTER_STR, regex: SUB },
  ],
  $regexFind: [
    { input: STR, regex: SUB },
    { input: STR, regex: SUB, options: { $literal: 'i' } },
    { input: OUTER_STR, regex: SUB },
  ],
  $regexFindAll: [
    { input: STR, regex: SUB },
    { input: STR, regex: SUB, options: { $literal: 'i' } },
    { input: OUTER_STR, regex: SUB },
  ],
  $replaceOne: [
    { input: STR, find: SUB, replacement: { $literal: 'x' } },
    { input: OUTER_STR, find: SUB, replacement: SUB },
  ],
  $replaceAll: [
    { input: STR, find: SUB, replacement: { $literal: 'x' } },
    { input: OUTER_STR, find: SUB, replacement: SUB },
  ],
  // Family 4c, array, set and object-array (MAN-91): `arr` is an array in DOC, and
  // `['$$outerVar']` is an array literal that reads the outer variable.
  $size: ['$arr', ['$arr'], { $concatArrays: ['$arr', ['$$outerVar']] }],
  $arrayElemAt: [
    ['$arr', 1],
    ['$arr', '$$outerVar'],
  ],
  $slice: [
    ['$arr', 2],
    ['$arr', 1, 1],
    ['$arr', '$$outerVar', '$$outerVar'],
  ],
  $concatArrays: [[], '$arr', ['$arr', ['$$outerVar']]],
  $in: [
    ['$a', '$arr'],
    ['$$outerVar', '$arr'],
  ],
  $first: ['$arr', ['$arr'], { $concatArrays: ['$arr', ['$$outerVar']] }],
  $last: ['$arr', ['$arr'], { $concatArrays: ['$arr', ['$$outerVar']] }],
  $indexOfArray: [
    ['$arr', 2],
    ['$arr', 2, 0],
    ['$arr', '$$outerVar', 0, '$$outerVar'],
  ],
  $isArray: ['$arr', ['$arr'], '$$outerVar'],
  $range: [
    [0, 3],
    [0, 3, '$$outerVar'],
  ],
  $reverseArray: ['$arr', ['$arr'], { $concatArrays: ['$arr', ['$$outerVar']] }],
  $arrayToObject: [{ $literal: [['k', 1]] }, [{ $literal: [{ k: 'k', v: 1 }] }]],
  $objectToArray: [{ $literal: { x: 1 } }, [{ $literal: { x: 1 } }]],
  $zip: [
    { inputs: ['$arr', { $literal: [1] }] },
    { inputs: ['$arr', ['$$outerVar']], useLongestLength: true, defaults: [0, '$a'] },
  ],
  $sortArray: [
    { input: '$arr', sortBy: 1 },
    { input: '$arr', sortBy: -1 },
    { input: [{ x: '$$outerVar' }, { x: 0 }], sortBy: { x: 1 } },
  ],
  $firstN: [
    { n: 2, input: '$arr' },
    { n: '$$outerVar', input: ['$$outerVar', '$a'] },
  ],
  $lastN: [
    { n: 2, input: '$arr' },
    { n: '$$outerVar', input: ['$$outerVar', '$a'] },
  ],
  $minN: [
    { n: 2, input: '$arr' },
    { n: '$$outerVar', input: ['$$outerVar', '$a'] },
  ],
  $maxN: [
    { n: 2, input: '$arr' },
    { n: '$$outerVar', input: ['$$outerVar', '$a'] },
  ],
  $setUnion: [[], '$arr', ['$arr', ['$$outerVar']]],
  $setIntersection: [[], '$arr', ['$arr', ['$$outerVar']]],
  $setDifference: [
    ['$arr', ['$a']],
    ['$arr', ['$$outerVar']],
  ],
  $setEquals: [
    ['$arr', '$arr'],
    ['$arr', ['$$outerVar'], '$arr'],
  ],
  $setIsSubset: [
    ['$arr', '$arr'],
    [['$$outerVar'], '$arr'],
  ],
  $allElementsTrue: ['$arr', ['$arr'], [['$$outerVar']]],
  $anyElementTrue: ['$arr', ['$arr'], [['$$outerVar']]],
};

const DOC = { a: 1, arr: [1, 2, 3] };

describe('Expression parse contract', () => {
  it('has samples for every migrated operator', () => {
    assert.deepStrictEqual(Object.keys(SAMPLES).sort(), Object.keys(parsers).sort());
  });

  for (const [name, samples] of Object.entries(SAMPLES)) {
    it(`${name}: the handler evaluates only its parse function's operands, binding only their names`, () => {
      for (const args of samples) {
        const declared = operandsOf(parsers[name]!(args));
        const seen: { expr: unknown; names: string[] }[] = [];
        const outer = { outerVar: 1 };
        const recorder = (expr: unknown, doc: unknown, vars?: Record<string, unknown>) => {
          seen.push({
            expr,
            names: Object.keys(vars ?? {}).filter((k) => !(k in outer)),
          });
          return evaluateExpression(expr, doc as never, vars);
        };
        const handler = operators[name as keyof typeof operators] as (
          a: unknown,
          d: unknown,
          v: unknown,
          e: unknown
        ) => unknown;
        handler(args, DOC, outer, recorder);

        // An operator with no operands ($rand, an empty $add) evaluates nothing.
        assert.strictEqual(seen.length > 0, declared.length > 0);
        for (const call of seen) {
          const match = declared.find((o) => o.expr === call.expr);
          assert.ok(
            match,
            `${name} evaluated ${JSON.stringify(call.expr)}, which it never declared`
          );
          assert.deepStrictEqual(
            call.names.sort(),
            [...match.binds].sort(),
            `${name} bound other variables than its operand declares for ${JSON.stringify(call.expr)}`
          );
        }
      }
    });
  }

  it('$setField: the field check runs after the operands are walked, and again in the handler', () => {
    // A value that is an unknown operator is raised before the field is judged (the server's order).
    assert.throws(
      () =>
        prepareExpression({
          $setField: { field: { $concat: ['a', 'b'] }, input: '$a', value: { $nope: 1 } },
        }),
      { code: 168 }
    );
    assert.throws(
      () =>
        prepareExpression({ $setField: { field: { $concat: ['a', 'b'] }, input: '$a', value: 1 } }),
      { code: 4161106 }
    );
    // An undefined variable is that error, not a field path.
    assert.throws(
      () => prepareExpression({ $setField: { field: '$$no', input: '$a', value: 1 } }),
      { code: 17276 }
    );
    // A variable a binder defines is a field path too: the walk refuses it at the command (its
    // check runs after the operands are walked, so the variable is known to be in scope), and the
    // handler refuses it again when a document reaches it.
    const bound = {
      $let: { vars: { f: 'a' }, in: { $setField: { field: '$$f', input: '$a', value: 1 } } },
    };
    assert.throws(() => prepareExpression(bound), {
      code: 4161108,
      message:
        "'$f' is a field path reference which is not allowed in this context. Did you mean {$literal: '$f'}?",
    });
    assert.throws(() => evaluateExpression(bound, { a: {} }), { code: 4161108 });
    // Also in an untaken branch, where no document could reach it.
    assert.throws(() => prepareExpression({ $cond: [false, bound, 1] }), { code: 4161108 });
  });

  it('$getField: the long form needs its input, an operator-keyed object is the short form', () => {
    assert.throws(() => prepareExpression({ $getField: { field: 'a' } }), { code: 3041703 });
    prepareExpression({ $getField: { $literal: 'a' } });
    assert.deepStrictEqual(
      evaluateExpression({ $getField: { field: 'a', input: '$o' } }, { o: { a: 3 } }),
      3
    );
    assert.deepStrictEqual(evaluateExpression({ $atan: ['$a'] }, { a: 0 }), 0);
  });

  it('$let: the variables see the enclosing scope, not each other; the body sees them', () => {
    assert.deepStrictEqual(
      evaluateExpression({ $let: { vars: { x: '$$outer' }, in: '$$x' } }, {}, { outer: 5 }),
      5
    );
    assert.throws(() => prepareExpression({ $let: { vars: { a: 1, b: '$$a' }, in: '$$b' } }), {
      code: 17276,
      message: 'Use of undefined variable: a',
    });
  });
});

describe('Expression walk: valid input', () => {
  const accepted: [string, unknown][] = [
    ['literals and plain strings', { a: 1, b: 'text', c: [1, 'x', null], d: new Date() }],
    ['field paths', ['$a', '$a.b.c', '$_id', '$a.0.b', '$$ROOT.a.b']],
    ['system variables', ['$$ROOT', '$$CURRENT.a', '$$NOW', '$$REMOVE']],
    ['$literal hides everything', { $literal: { $nope: '$$no', 'a.b': '$a..b', $c: 1 } }],
    ['$literal inside an operator', { $ifNull: ['$a', { $literal: '$$no' }] }],
    [
      'binders three deep, each reading the one above',
      {
        $reduce: {
          input: {
            $map: {
              input: [1, 2],
              as: 'e',
              in: { $let: { vars: { d: '$$e' }, in: { $add: ['$$d', '$$e'] } } },
            },
          },
          initialValue: 0,
          in: { $let: { vars: { acc: '$$value' }, in: { $add: ['$$acc', '$$this'] } } },
        },
      },
    ],
    [
      'a variable shadowed by an inner binder',
      { $map: { input: '$a', as: 'e', in: { $map: { input: '$$e', as: 'e', in: '$$e' } } } },
    ],
    ['$let may rebind CURRENT', { $let: { vars: { CURRENT: '$a' }, in: '$$CURRENT.b' } }],

    ['$getField names are data', { $getField: { field: 'a.b', input: '$$ROOT' } }],
    ['object literal', { a: { b: '$x' }, c: [{ d: 1 }] }],
    [
      'a named parameter that is data ($sortArray sortBy) has no key rules',
      { $sortArray: { input: '$arr', sortBy: { 'a.b': 1, c: -1 } } },
    ],
    ['an untaken branch that is valid', { $cond: [true, 1, { $add: [1, '$a'] }] }],
    ['$filter limit', { $filter: { input: '$arr', cond: true, limit: 1 } }],
  ];
  for (const [label, expr] of accepted) {
    it(label, () => {
      prepareExpression(expr);
    });
  }

  it('walks $project, $addFields and $set field positions', () => {
    for (const stage of ['$project', '$addFields', '$set'] as const) {
      prepareStageExpressions(stage, {
        _id: 0,
        a: 1,
        b: '$x',
        c: { $literal: { $nope: 1 } },
        d: { $map: { input: '$arr', as: 'n', in: '$$n' } },
        e: { f: { g: '$$ROOT.a' } },
        'h.i': '$$CURRENT.j',
      });
    }
  });
});

describe('Expression walk: errors are parse-phase errors with the server shape', () => {
  const refused: [string, unknown, number, string][] = [
    [
      'an unknown operator in an untaken branch',
      { $cond: ['$a', 1, { $nope: 1 }] },
      168,
      "Unrecognized expression '$nope'",
    ],
    ['an undefined variable', '$$no', 17276, 'Use of undefined variable: no'],
    [
      'a variable of $map outside the binder`s `in`',
      { $map: { input: '$$e', as: 'e', in: 1 } },
      17276,
      'Use of undefined variable: e',
    ],
    ['$$DESCEND outside $redact', '$$DESCEND', 17276, 'Use of undefined variable: DESCEND'],
    [
      'an operator object with two keys',
      { a: { $b: 1, c: 2 } },
      15983,
      'An object representing an expression must have exactly one field: { $b: 1, c: 2 }',
    ],
  ];
  for (const [label, expr, code, message] of refused) {
    it(label, () => {
      assert.throws(
        () => prepareExpression(expr),
        (err: unknown) =>
          err instanceof MongoServerError &&
          err.code === code &&
          err.message === message &&
          (err as unknown as Record<symbol, unknown>)[
            Symbol.for('mangodb.expressionParseError')
          ] === true
      );
    });
  }

  it('a user variable bound by an outer scope is defined inside (correlated $lookup)', () => {
    prepareExpression('$$kv', new Set(['ROOT', 'kv']));
    assert.throws(() => prepareExpression('$$kv'), { code: 17276 });
  });
});
