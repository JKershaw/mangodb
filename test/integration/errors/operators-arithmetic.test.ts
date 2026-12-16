/**
 * MAN-13: exact server errors for the arithmetic, trigonometry and
 * conditional expression operators.
 *
 * Every expected value below was taken from a real mongod 8.2. Arguments are
 * field paths so the server evaluates per document instead of constant-folding
 * the expression at optimization time.
 *
 * The server wraps the operator's message in a context prefix that depends on
 * where the expression runs: per-document failures in an aggregate get
 * "Executor error during aggregate command on namespace: <ns> :: caused by :: ",
 * parse failures in $project get "Invalid $project :: caused by :: ". These
 * tests pin the operator's own message, code and codeName exactly and accept
 * the context prefix when present (it is added by the pipeline, not by the
 * operator).
 */
import { describe, it, before, after } from 'node:test';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';
import { assertServerError } from './assert-server-error.ts';

const COLL = 'ops_arith';

function escapeRegExp(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

describe(`Arithmetic/trigonometry/conditional operator errors (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    await client
      .db(dbName)
      .collection(COLL)
      .insertOne({
        _id: 1,
        s: 'abc',
        n: -4,
        z: 0,
        one: 1,
        two: 2,
        big: 1000,
        b: true,
        nul: null,
        d: new Date(0),
        d2: new Date(1),
      } as never);
  });

  after(async () => {
    await cleanup();
  });

  // Infinity cannot be stored in every target, so compute it per document.
  const INF = { $exp: '$big' };
  const NEG_INF = { $multiply: ['$n', { $exp: '$big' }] };

  function project(expr: unknown) {
    return () =>
      client
        .db(dbName)
        .collection(COLL)
        .aggregate([{ $project: { r: expr } }])
        .toArray();
  }

  /** Per-document (runtime) failure. */
  function runtime(message: string): RegExp {
    const ns = escapeRegExp(`${dbName}.${COLL}`);
    return new RegExp(
      `^(?:Executor error during aggregate command on namespace: ${ns} :: caused by :: )?${escapeRegExp(message)}$`
    );
  }

  /** Expression parse failure inside $project. */
  function parse(message: string): RegExp {
    return new RegExp(`^(?:Invalid \\$project :: caused by :: )?${escapeRegExp(message)}$`);
  }

  async function expectRuntime(expr: unknown, code: number, codeName: string, message: string) {
    await assertServerError(project(expr), { code, codeName, message: runtime(message) });
  }

  async function expectParse(expr: unknown, code: number, codeName: string, message: string) {
    await assertServerError(project(expr), { code, codeName, message: parse(message) });
  }

  describe('$add / $subtract / $multiply / $divide', () => {
    it('$add rejects a non-numeric, non-date operand', async () => {
      await expectRuntime(
        { $add: ['$s', 1] },
        14,
        'TypeMismatch',
        '$add only supports numeric or date types, not string'
      );
    });

    it('$add reports a bad operand that precedes a null', async () => {
      await expectRuntime(
        { $add: ['$s', '$nul'] },
        14,
        'TypeMismatch',
        '$add only supports numeric or date types, not string'
      );
    });

    it('$add rejects two dates', async () => {
      await expectRuntime(
        { $add: ['$d', '$d2'] },
        16612,
        'Location16612',
        'only one date allowed in an $add expression'
      );
    });

    it('$subtract rejects a string minuend', async () => {
      await expectRuntime(
        { $subtract: ['$s', 1] },
        14,
        'TypeMismatch',
        "can't $subtract int from string"
      );
    });

    it('$subtract rejects a date subtrahend from a number', async () => {
      await expectRuntime(
        { $subtract: ['$n', '$d'] },
        14,
        'TypeMismatch',
        "can't $subtract date from int"
      );
    });

    it('$subtract rejects a string subtrahend from a date', async () => {
      await expectRuntime(
        { $subtract: ['$d', '$s'] },
        14,
        'TypeMismatch',
        "can't $subtract string from Date"
      );
    });

    it('$multiply rejects a non-numeric operand', async () => {
      await expectRuntime(
        { $multiply: ['$s', 2] },
        14,
        'TypeMismatch',
        '$multiply only supports numeric types, not string'
      );
    });

    it('$divide rejects a non-numeric operand', async () => {
      await expectRuntime(
        { $divide: ['$s', 2] },
        14,
        'TypeMismatch',
        '$divide only supports numeric types, not string and int'
      );
    });

    it('$divide rejects division by zero', async () => {
      await expectRuntime({ $divide: ['$n', '$z'] }, 2, 'BadValue', "can't $divide by zero");
    });
  });

  describe('single-argument numeric type checks (28765)', () => {
    for (const op of ['$abs', '$ceil', '$floor', '$exp', '$ln', '$log10', '$sqrt']) {
      it(`${op} rejects a string`, async () => {
        await expectRuntime(
          { [op]: '$s' },
          28765,
          'Location28765',
          `${op} only supports numeric types, not string`
        );
      });
    }
  });

  describe('$round / $trunc', () => {
    for (const op of ['$round', '$trunc']) {
      it(`${op} rejects a non-numeric value`, async () => {
        await expectRuntime(
          { [op]: '$s' },
          51081,
          'Location51081',
          `${op} only supports numeric types, not string`
        );
      });

      it(`${op} rejects a non-numeric precision`, async () => {
        await expectRuntime(
          { [op]: ['$n', '$s'] },
          16004,
          'Location16004',
          "can't convert from BSON type string to long"
        );
      });

      it(`${op} rejects a fractional precision`, async () => {
        await expectRuntime(
          { [op]: ['$n', { $add: ['$one', 0.5] }] },
          51082,
          'Location51082',
          `precision argument to  ${op} must be a integral value`
        );
      });

      it(`${op} rejects a precision above 100`, async () => {
        await expectRuntime(
          { [op]: ['$n', { $add: ['$two', 200] }] },
          51083,
          'Location51083',
          `cannot apply ${op} with precision value 202 value must be in [-20, 100]`
        );
      });

      it(`${op} rejects a precision below -20`, async () => {
        await expectRuntime(
          { [op]: ['$n', { $subtract: ['$z', 21] }] },
          51083,
          'Location51083',
          `cannot apply ${op} with precision value -21 value must be in [-20, 100]`
        );
      });
    }
  });

  describe('$mod', () => {
    it('rejects a non-numeric operand', async () => {
      await expectRuntime(
        { $mod: ['$s', 2] },
        16611,
        'Location16611',
        '$mod only supports numeric types, not string and int'
      );
    });

    it('rejects a zero divisor', async () => {
      await expectRuntime({ $mod: ['$n', '$z'] }, 16610, 'Location16610', "can't $mod by zero");
    });
  });

  describe('logarithms, $pow and $sqrt', () => {
    it('$ln rejects a negative int', async () => {
      await expectRuntime(
        { $ln: '$n' },
        28766,
        'Location28766',
        "$ln's argument must be a positive number, but is -4"
      );
    });

    it('$ln rejects a negative double', async () => {
      await expectRuntime(
        { $ln: { $subtract: ['$n', 0.5] } },
        28766,
        'Location28766',
        "$ln's argument must be a positive number, but is -4.5"
      );
    });

    it('$ln rejects -inf', async () => {
      await expectRuntime(
        { $ln: NEG_INF },
        28766,
        'Location28766',
        "$ln's argument must be a positive number, but is -inf"
      );
    });

    it('$log rejects a non-numeric argument', async () => {
      await expectRuntime(
        { $log: ['$s', 2] },
        28756,
        'Location28756',
        "$log's argument must be numeric, not string"
      );
    });

    it('$log rejects a non-numeric base', async () => {
      await expectRuntime(
        { $log: ['$two', '$s'] },
        28757,
        'Location28757',
        "$log's base must be numeric, not string"
      );
    });

    it('$log rejects a non-positive argument', async () => {
      await expectRuntime(
        { $log: ['$n', 2] },
        28758,
        'Location28758',
        "$log's argument must be a positive number, but is -4"
      );
    });

    it('$log rejects base 1', async () => {
      await expectRuntime(
        { $log: ['$two', '$one'] },
        28759,
        'Location28759',
        "$log's base must be a positive number not equal to 1, but is 1"
      );
    });

    it('$log10 rejects zero', async () => {
      await expectRuntime(
        { $log10: '$z' },
        28761,
        'Location28761',
        "$log10's argument must be a positive number, but is 0"
      );
    });

    it('$pow rejects a non-numeric base', async () => {
      await expectRuntime(
        { $pow: ['$s', 2] },
        28762,
        'Location28762',
        "$pow's base must be numeric, not string"
      );
    });

    it('$pow rejects a non-numeric exponent', async () => {
      await expectRuntime(
        { $pow: ['$two', '$s'] },
        28763,
        'Location28763',
        "$pow's exponent must be numeric, not string"
      );
    });

    it('$pow rejects base 0 with a negative exponent', async () => {
      await expectRuntime(
        { $pow: ['$z', '$n'] },
        28764,
        'Location28764',
        '$pow cannot take a base of 0 and a negative exponent'
      );
    });

    it('$sqrt rejects a negative number', async () => {
      await expectRuntime(
        { $sqrt: '$n' },
        28714,
        'Location28714',
        "$sqrt's argument must be greater than or equal to 0"
      );
    });
  });

  describe('trigonometry', () => {
    for (const op of [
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
    ]) {
      it(`${op} rejects a string`, async () => {
        await expectRuntime(
          { [op]: '$s' },
          28765,
          'Location28765',
          `${op} only supports numeric types, not string`
        );
      });
    }

    it('$sin rejects inf', async () => {
      await expectRuntime(
        { $sin: INF },
        50989,
        'Location50989',
        'cannot apply $sin to inf, value must be in (-inf,inf)'
      );
    });

    it('$cos rejects -inf', async () => {
      await expectRuntime(
        { $cos: NEG_INF },
        50989,
        'Location50989',
        'cannot apply $cos to -inf, value must be in (-inf,inf)'
      );
    });

    it('$tan rejects inf', async () => {
      await expectRuntime(
        { $tan: INF },
        50989,
        'Location50989',
        'cannot apply $tan to inf, value must be in (-inf,inf)'
      );
    });

    it('$asin rejects a value above 1', async () => {
      await expectRuntime(
        { $asin: '$two' },
        50989,
        'Location50989',
        'cannot apply $asin to 2, value must be in [-1,1]'
      );
    });

    it('$asin rejects inf', async () => {
      await expectRuntime(
        { $asin: INF },
        50989,
        'Location50989',
        'cannot apply $asin to inf, value must be in [-1,1]'
      );
    });

    it('$acos rejects a double below -1', async () => {
      await expectRuntime(
        { $acos: { $subtract: ['$n', 0.25] } },
        50989,
        'Location50989',
        'cannot apply $acos to -4.25, value must be in [-1,1]'
      );
    });

    it('$acosh rejects a value below 1', async () => {
      await expectRuntime(
        { $acosh: '$z' },
        50989,
        'Location50989',
        'cannot apply $acosh to 0, value must be in [1,inf]'
      );
    });

    it('$acosh rejects -inf', async () => {
      await expectRuntime(
        { $acosh: NEG_INF },
        50989,
        'Location50989',
        'cannot apply $acosh to -inf, value must be in [1,inf]'
      );
    });

    it('$atanh rejects a value above 1', async () => {
      await expectRuntime(
        { $atanh: '$two' },
        50989,
        'Location50989',
        'cannot apply $atanh to 2, value must be in [-1,1]'
      );
    });

    it('$atan2 rejects a non-numeric y', async () => {
      await expectRuntime(
        { $atan2: ['$s', '$one'] },
        51044,
        'Location51044',
        '$atan2 only supports numeric types, not string'
      );
    });

    it('$atan2 rejects a non-numeric x', async () => {
      await expectRuntime(
        { $atan2: ['$one', '$s'] },
        51045,
        'Location51045',
        '$atan2 only supports numeric types, not string'
      );
    });
  });

  describe('$cond', () => {
    it('rejects a non-array, non-object argument', async () => {
      await expectParse(
        { $cond: 'x' },
        16020,
        'Location16020',
        'Expression $cond takes exactly 3 arguments. 1 were passed in.'
      );
    });

    it('rejects an array of the wrong length', async () => {
      await expectParse(
        { $cond: ['$b', 1] },
        16020,
        'Location16020',
        'Expression $cond takes exactly 3 arguments. 2 were passed in.'
      );
    });

    it("rejects a missing 'if'", async () => {
      await expectParse(
        { $cond: { then: 1, else: 2 } },
        17080,
        'Location17080',
        "Missing 'if' parameter to $cond"
      );
    });

    it("rejects a missing 'then'", async () => {
      await expectParse(
        { $cond: { if: '$b', else: 2 } },
        17081,
        'Location17081',
        "Missing 'then' parameter to $cond"
      );
    });

    it("rejects a missing 'else'", async () => {
      await expectParse(
        { $cond: { if: '$b', then: 1 } },
        17082,
        'Location17082',
        "Missing 'else' parameter to $cond"
      );
    });

    it('rejects an unknown parameter', async () => {
      await expectParse(
        { $cond: { if: '$b', then: 1, else: 2, foo: 1 } },
        17083,
        'Location17083',
        'Unrecognized parameter to $cond: foo'
      );
    });
  });

  describe('$switch', () => {
    it('rejects a non-object argument', async () => {
      await expectParse(
        { $switch: 'x' },
        40060,
        'Location40060',
        '$switch requires an object as an argument, found: string'
      );
    });

    it("rejects non-array 'branches'", async () => {
      await expectParse(
        { $switch: { branches: 'x' } },
        40061,
        'Location40061',
        "$switch expected an array for 'branches', found: string"
      );
    });

    it('rejects a non-object branch', async () => {
      await expectParse(
        { $switch: { branches: ['x'] } },
        40062,
        'Location40062',
        '$switch expected each branch to be an object, found: string'
      );
    });

    it('rejects an unknown branch argument', async () => {
      await expectParse(
        { $switch: { branches: [{ case: '$b', then: 1, x: 1 }] } },
        40063,
        'Location40063',
        '$switch found an unknown argument to a branch: x'
      );
    });

    it("rejects a branch without 'case'", async () => {
      await expectParse(
        { $switch: { branches: [{ then: 1 }] } },
        40064,
        'Location40064',
        "$switch requires each branch have a 'case' expression"
      );
    });

    it("rejects a branch without 'then'", async () => {
      await expectParse(
        { $switch: { branches: [{ case: '$b' }] } },
        40065,
        'Location40065',
        "$switch requires each branch have a 'then' expression."
      );
    });

    it('rejects an unknown argument', async () => {
      await expectParse(
        { $switch: { branches: [{ case: '$b', then: 1 }], foo: 1 } },
        40067,
        'Location40067',
        '$switch found an unknown argument: foo'
      );
    });

    it('rejects an empty branch list', async () => {
      await expectParse(
        { $switch: { branches: [] } },
        40068,
        'Location40068',
        '$switch requires at least one branch'
      );
    });

    it('fails when no branch matches and there is no default', async () => {
      await expectRuntime(
        { $switch: { branches: [{ case: '$nul', then: 1 }] } },
        40066,
        'Location40066',
        '$switch could not find a matching branch for an input, and no default was specified.'
      );
    });
  });

  describe('$let', () => {
    it('rejects a non-object argument', async () => {
      await expectParse(
        { $let: 'x' },
        16874,
        'Location16874',
        '$let only supports an object as its argument'
      );
    });

    it('rejects an unknown parameter', async () => {
      await expectParse(
        { $let: { vars: {}, in: 1, x: 1 } },
        16875,
        'Location16875',
        'Unrecognized parameter to $let: x'
      );
    });

    it("rejects a missing 'vars'", async () => {
      await expectParse(
        { $let: { in: 1 } },
        16876,
        'Location16876',
        "Missing 'vars' parameter to $let"
      );
    });

    it("rejects a missing 'in'", async () => {
      await expectParse(
        { $let: { vars: {} } },
        16877,
        'Location16877',
        "Missing 'in' parameter to $let"
      );
    });

    it("rejects non-object 'vars'", async () => {
      await expectParse(
        { $let: { vars: 'x', in: 1 } },
        10065,
        'Location10065',
        'invalid parameter: expected an object (vars)'
      );
    });

    it("rejects a variable name starting with '$'", async () => {
      await expectParse(
        { $let: { vars: { $a: 1 }, in: 1 } },
        9,
        'FailedToParse',
        "'$a' starts with an invalid character for a user variable name"
      );
    });

    it('rejects a variable name starting with an uppercase letter', async () => {
      await expectParse(
        { $let: { vars: { A: 1 }, in: 1 } },
        9,
        'FailedToParse',
        "'A' starts with an invalid character for a user variable name"
      );
    });

    it('rejects a variable name containing an invalid character', async () => {
      await expectParse(
        { $let: { vars: { 'ab-c': 1 }, in: 1 } },
        9,
        'FailedToParse',
        "'ab-c' contains an invalid character for a variable name: '-'"
      );
    });

    it('rejects an empty variable name', async () => {
      await expectParse(
        { $let: { vars: { '': 1 }, in: 1 } },
        9,
        'FailedToParse',
        'empty variable names are not allowed'
      );
    });
  });

  describe('$ifNull', () => {
    it('rejects fewer than two arguments', async () => {
      await expectParse(
        { $ifNull: ['$nul'] },
        1257300,
        'Location1257300',
        '$ifNull needs at least two arguments, had: 1'
      );
    });
  });
});
