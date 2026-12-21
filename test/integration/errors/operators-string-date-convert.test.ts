/**
 * MAN-13 error audit: string, date and type-conversion expression operators.
 *
 * Every expected value below was taken from a real mongod 8.2. Field paths
 * (not constants) are used so the server evaluates at run time instead of
 * constant-folding the expression ("Failed to optimize pipeline :: ...").
 *
 * The server wraps run-time expression failures as
 * "Executor error during aggregate command on namespace: <ns> :: caused by :: <msg>"
 * and parse-time ones as "Invalid $project :: caused by :: <msg>". Both
 * prefixes belong to the aggregate command / stage, not to the operator, and
 * MangoDB applies them centrally (src/aggregation/stage-errors.ts); they are
 * required in both modes.
 */
import { describe, it, before, after } from 'node:test';
import { ObjectId } from 'bson';
import {
  createTestClient,
  getTestModeName,
  type TestClient,
  type TestCollection,
} from '../../test-harness.ts';
import { assertServerError } from './assert-server-error.ts';

const COLL = 'osdc';

const escape = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

describe(`Operator errors: string, date, conversion (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;
  let coll: TestCollection;

  /** Run-time failure: wrapped in the executor prefix by the server. */
  const exec = (inner: string): RegExp => {
    const prefix = escape(
      `Executor error during aggregate command on namespace: ${dbName}.${COLL} :: caused by :: `
    );
    return new RegExp(`^${prefix}${escape(inner)}$`);
  };
  /** Parse-time failure inside $project: wrapped in the stage prefix. */
  const parse = (inner: string): RegExp => {
    const prefix = escape('Invalid $project :: caused by :: ');
    return new RegExp(`^${prefix}${escape(inner)}$`);
  };

  const project = (expr: unknown) => () =>
    coll.aggregate([{ $project: { _id: 0, r: expr } }]).toArray();

  const loc = (code: number, message: string | RegExp) => ({
    code,
    codeName: `Location${code}`,
    message,
  });
  const conversion = (inner: string) => ({
    code: 241,
    codeName: 'ConversionFailure',
    message: exec(inner),
  });

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
    coll = client.db(dbName).collection(COLL);
    await coll.insertOne({
      _id: 1,
      s: 'abc',
      n: 5,
      d: 2.5,
      dt: new Date('2024-01-15T10:30:00Z'),
      nul: null,
      arr: [1],
      obj: { a: 1 },
      nested: { a: 'x', b: [1, 'y'], c: { d: null }, e: true },
      oid: new ObjectId('507f1f77bcf86cd799439011'),
      b: true,
      unit: 'fortnight',
      sowBad: 'someday',
      uDay: 'Day',
      ns: '12abc',
      big: '99999999999',
      empty: '',
      hex: '0x10',
      ws: ' 2.5',
      hex23: '507f1f77bcf86cd79943901',
      nothex: '507f1f77bcf86cd79943901z',
      badDate: 'not a date',
      bad: 'xyz',
      neg: -1,
      bigD: 1e10,
      yr: 2024.5,
      pct: '%',
    });
  });

  after(async () => {
    await cleanup();
  });

  describe('string operators', () => {
    it('$concat with a non-string', async () => {
      await assertServerError(
        project({ $concat: ['$s', '$n'] }),
        loc(16702, exec('$concat only supports strings, not int'))
      );
    });

    it('$concat checks operands in order (non-string before null)', async () => {
      await assertServerError(
        project({ $concat: ['$arr', '$nul'] }),
        loc(16702, exec('$concat only supports strings, not array'))
      );
    });

    it('$toUpper with an object', async () => {
      await assertServerError(
        project({ $toUpper: '$obj' }),
        loc(16007, exec("can't convert from BSON type object to String"))
      );
    });

    it('$toLower with an array', async () => {
      await assertServerError(
        project({ $toLower: '$arr' }),
        loc(16007, exec("can't convert from BSON type array to String"))
      );
    });

    it('$substrCP with a bool', async () => {
      await assertServerError(
        project({ $substrCP: ['$b', 0, 1] }),
        loc(16007, exec("can't convert from BSON type bool to String"))
      );
    });

    it('$substrBytes with an object', async () => {
      await assertServerError(
        project({ $substrBytes: ['$obj', 0, 1] }),
        loc(16007, exec("can't convert from BSON type object to String"))
      );
    });

    it('$strcasecmp with an array', async () => {
      await assertServerError(
        project({ $strcasecmp: ['$s', '$arr'] }),
        loc(16007, exec("can't convert from BSON type array to String"))
      );
    });

    it('$strLenCP with an int', async () => {
      await assertServerError(
        project({ $strLenCP: '$n' }),
        loc(34471, exec('$strLenCP requires a string argument, found: int'))
      );
    });

    it('$strLenCP with a missing field', async () => {
      await assertServerError(
        project({ $strLenCP: '$zz' }),
        loc(34471, exec('$strLenCP requires a string argument, found: missing'))
      );
    });

    it('$strLenBytes with null', async () => {
      await assertServerError(
        project({ $strLenBytes: '$nul' }),
        loc(34473, exec('$strLenBytes requires a string argument, found: null'))
      );
    });

    it('$split with a non-string input', async () => {
      await assertServerError(
        project({ $split: ['$n', ','] }),
        loc(
          40085,
          exec(
            '$split requires an expression that evaluates to a string as a first argument, found: int'
          )
        )
      );
    });

    it('$split with a non-string separator', async () => {
      await assertServerError(
        project({ $split: ['$s', '$arr'] }),
        // 8.2: code 10503900 and 'a string'; 8.3 takes a regular expression too.
        loc(
          40086,
          exec(
            '$split requires an expression that evaluates to a string or regular expression as a second argument, found: array'
          )
        )
      );
    });

    it('$split with an empty separator', async () => {
      await assertServerError(
        project({ $split: ['$s', '$empty'] }),
        loc(40087, exec('$split requires a non-empty separator'))
      );
    });

    it('$trim with an int input', async () => {
      await assertServerError(
        project({ $trim: { input: '$n' } }),
        loc(50699, exec('$trim requires its input to be a string, got 5 (of type int) instead.'))
      );
    });

    it('$ltrim renders an object input', async () => {
      await assertServerError(
        project({ $ltrim: { input: '$nested' } }),
        loc(
          50699,
          exec(
            '$ltrim requires its input to be a string, got {a: "x", b: [1, "y"], c: {d: null}, e: true} (of type object) instead.'
          )
        )
      );
    });

    it('$rtrim renders a date input', async () => {
      await assertServerError(
        project({ $rtrim: { input: '$dt' } }),
        loc(
          50699,
          exec(
            '$rtrim requires its input to be a string, got 2024-01-15T10:30:00.000Z (of type date) instead.'
          )
        )
      );
    });

    it("$trim with non-string 'chars'", async () => {
      await assertServerError(
        project({ $trim: { input: '$s', chars: '$n' } }),
        loc(50700, exec("$trim requires 'chars' to be a string, got 5 (of type int) instead."))
      );
    });

    it('$indexOfCP with a non-string first argument', async () => {
      await assertServerError(
        project({ $indexOfCP: ['$n', '$nul'] }),
        loc(40093, exec('$indexOfCP requires a string as the first argument, found: int'))
      );
    });

    it('$indexOfCP with a missing second argument', async () => {
      await assertServerError(
        project({ $indexOfCP: ['$s', '$zz'] }),
        loc(40094, exec('$indexOfCP requires a string as the second argument, found: missing'))
      );
    });

    it('$indexOfBytes with a non-string first argument', async () => {
      await assertServerError(
        project({ $indexOfBytes: ['$n', 'a'] }),
        loc(40091, exec('$indexOfBytes requires a string as the first argument, found: int'))
      );
    });

    it('$indexOfBytes with a null second argument', async () => {
      await assertServerError(
        project({ $indexOfBytes: ['$s', '$nul'] }),
        loc(40092, exec('$indexOfBytes requires a string as the second argument, found: null'))
      );
    });

    it('$regexFind with a non-string input', async () => {
      await assertServerError(
        project({ $regexFind: { input: '$n', regex: 'a' } }),
        loc(51104, exec("$regexFind needs 'input' to be of type string"))
      );
    });

    it('$regexFindAll with a non-string regex (checked before input)', async () => {
      await assertServerError(
        project({ $regexFindAll: { input: '$n', regex: '$n' } }),
        loc(51105, exec("$regexFindAll needs 'regex' to be of type string or regex"))
      );
    });

    it('$regexMatch with non-string options', async () => {
      await assertServerError(
        project({ $regexMatch: { input: '$s', regex: 'a', options: '$n' } }),
        loc(51106, exec("$regexMatch needs 'options' to be of type string"))
      );
    });

    it("$replaceOne with a non-string 'input'", async () => {
      await assertServerError(
        project({ $replaceOne: { input: '$arr', find: 'a', replacement: 'b' } }),
        loc(10503904, exec("$replaceOne requires that 'input' be a string, found: [1]"))
      );
    });

    it("$replaceOne with a non-string 'find' and a null input", async () => {
      await assertServerError(
        project({ $replaceOne: { input: '$nul', find: '$n', replacement: 'b' } }),
        // 8.2: code 10503901 and 'a string'; 8.3 takes a regular expression too.
        loc(
          10503903,
          exec("$replaceOne requires that 'find' be a string or regular expression, found: 5")
        )
      );
    });

    it("$replaceAll with a non-string 'replacement'", async () => {
      await assertServerError(
        project({ $replaceAll: { input: '$s', find: '$nul', replacement: '$obj' } }),
        loc(10503902, exec("$replaceAll requires that 'replacement' be a string, found: {a: 1}"))
      );
    });
  });

  describe('date operators', () => {
    it('$year with a string', async () => {
      await assertServerError(
        project({ $year: '$s' }),
        loc(16006, exec("can't convert from BSON type string to Date"))
      );
    });

    it('$isoWeek with an int', async () => {
      await assertServerError(
        project({ $isoWeek: '$n' }),
        loc(16006, exec("can't convert from BSON type int to Date"))
      );
    });

    it('$dateToString with a non-date', async () => {
      await assertServerError(
        project({ $dateToString: { date: '$s' } }),
        loc(16006, exec("can't convert from BSON type string to Date"))
      );
    });

    it("$dateToString with a non-string 'format' (checked before a null date)", async () => {
      await assertServerError(
        project({ $dateToString: { date: '$nul', format: '$n' } }),
        loc(
          18533,
          exec("$dateToString requires that 'format' be a string, found: int with value 5")
        )
      );
    });

    it('$dateToString with an invalid format character', async () => {
      await assertServerError(
        project({ $dateToString: { date: '$dt', format: { $concat: ['$pct', 'Q'] } } }),
        loc(18536, exec("Invalid format character '%Q' in format string"))
      );
    });

    it("$dateToString with a trailing '%'", async () => {
      await assertServerError(
        project({ $dateToString: { date: '$dt', format: { $concat: ['$s', '$pct'] } } }),
        loc(18535, exec("Unmatched '%' at end of format string"))
      );
    });

    it('$dateToParts with an int', async () => {
      await assertServerError(
        project({ $dateToParts: { date: '$n' } }),
        loc(16006, exec("can't convert from BSON type int to Date"))
      );
    });

    it('$dateAdd with a non-date startDate', async () => {
      await assertServerError(
        project({ $dateAdd: { startDate: '$s', unit: 'day', amount: 1 } }),
        loc(5166403, exec('$dateAdd requires startDate to be convertible to a date'))
      );
    });

    it('$dateSubtract with a non-date startDate', async () => {
      await assertServerError(
        project({ $dateSubtract: { startDate: '$arr', unit: 'day', amount: 1 } }),
        loc(5166403, exec('$dateSubtract requires startDate to be convertible to a date'))
      );
    });

    it('$dateAdd with an unknown unit', async () => {
      await assertServerError(
        project({ $dateAdd: { startDate: '$s', unit: '$unit', amount: 1 } }),
        {
          code: 9,
          codeName: 'FailedToParse',
          message: exec(
            "$dateAdd parameter 'unit' value parsing failed :: caused by :: unknown time unit value: fortnight"
          ),
        }
      );
    });

    it('$dateSubtract units are case-sensitive', async () => {
      await assertServerError(
        project({ $dateSubtract: { startDate: '$dt', unit: '$uDay', amount: 1 } }),
        {
          code: 9,
          codeName: 'FailedToParse',
          message: exec(
            "$dateSubtract parameter 'unit' value parsing failed :: caused by :: unknown time unit value: Day"
          ),
        }
      );
    });

    it('$dateAdd with a non-string unit', async () => {
      await assertServerError(
        project({ $dateAdd: { startDate: '$dt', unit: '$n', amount: '$s' } }),
        loc(5439013, exec("$dateAdd requires 'unit' to be a string, but got int"))
      );
    });

    it('$dateAdd with a non-integer amount', async () => {
      await assertServerError(
        project({ $dateAdd: { startDate: '$dt', unit: 'day', amount: '$d' } }),
        loc(5166405, exec('$dateAdd expects integer amount of time units'))
      );
    });

    it("$dateDiff with a non-date 'startDate'", async () => {
      await assertServerError(
        project({ $dateDiff: { startDate: '$s', endDate: '$n', unit: 'day' } }),
        loc(5166307, exec("$dateDiff requires 'startDate' to be a date, but got string"))
      );
    });

    it("$dateDiff with a non-date 'endDate'", async () => {
      await assertServerError(
        project({ $dateDiff: { startDate: '$dt', endDate: '$n', unit: 'day' } }),
        loc(5166307, exec("$dateDiff requires 'endDate' to be a date, but got int"))
      );
    });

    it('$dateDiff with an unknown unit', async () => {
      await assertServerError(
        project({ $dateDiff: { startDate: '$s', endDate: '$dt', unit: '$unit' } }),
        {
          code: 9,
          codeName: 'FailedToParse',
          message: exec(
            "$dateDiff parameter 'unit' value parsing failed :: caused by :: unknown time unit value: fortnight"
          ),
        }
      );
    });

    it('$dateDiff with a non-string unit', async () => {
      await assertServerError(
        project({ $dateDiff: { startDate: '$dt', endDate: '$dt', unit: '$n' } }),
        loc(5439013, exec("$dateDiff requires 'unit' to be a string, but got int"))
      );
    });

    it("$dateDiff with a non-string 'startOfWeek'", async () => {
      await assertServerError(
        project({
          $dateDiff: { startDate: '$dt', endDate: '$dt', unit: 'week', startOfWeek: '$n' },
        }),
        loc(5439015, exec("$dateDiff requires 'startOfWeek' to be a string, but got int"))
      );
    });

    it("$dateDiff with an unrecognised 'startOfWeek'", async () => {
      await assertServerError(
        project({
          $dateDiff: { startDate: '$dt', endDate: '$dt', unit: 'week', startOfWeek: '$sowBad' },
        }),
        loc(
          5439016,
          exec(
            "$dateDiff parameter 'startOfWeek' value cannot be recognized as a day of a week: someday"
          )
        )
      );
    });

    it("$dateDiff reads 'startOfWeek' only for the week unit", async () => {
      const out = await coll
        .aggregate([
          {
            $project: {
              _id: 0,
              r: {
                $dateDiff: { startDate: '$dt', endDate: '$dt', unit: 'day', startOfWeek: '$n' },
              },
            },
          },
        ])
        .toArray();
      if (out[0].r !== 0) throw new Error(`expected 0, got ${out[0].r}`);
    });

    it('$dateFromParts with a string month', async () => {
      await assertServerError(
        project({ $dateFromParts: { year: 2024, month: '$s', day: '$nul' } }),
        loc(40515, exec('\'month\' must evaluate to an integer, found string with value "abc"'))
      );
    });

    it('$dateFromParts with a fractional year', async () => {
      await assertServerError(
        project({ $dateFromParts: { year: '$yr' } }),
        loc(40515, exec("'year' must evaluate to an integer, found double with value 2024.5"))
      );
    });

    it('$dateFromParts with a year out of range', async () => {
      await assertServerError(
        project({ $dateFromParts: { year: { $add: ['$n', 9995] } } }),
        loc(40523, exec("'year' must evaluate to an integer in the range 1 to 9999, found 10000"))
      );
    });

    it('$dateFromString with a non-string dateString', async () => {
      await assertServerError(
        project({ $dateFromString: { dateString: '$obj' } }),
        conversion(
          "$dateFromString requires that 'dateString' be a string, found: object with value {a: 1}"
        )
      );
    });
  });

  describe('type conversion operators', () => {
    it('$toInt with trailing garbage', async () => {
      await assertServerError(
        project({ $toInt: '$ns' }),
        conversion(
          "Failed to parse number '12abc' in $convert with no onError value: Did not consume whole string."
        )
      );
    });

    it('$toInt overflowing int32', async () => {
      await assertServerError(
        project({ $toInt: '$big' }),
        conversion(
          "Failed to parse number '99999999999' in $convert with no onError value: Overflow"
        )
      );
    });

    it('$toLong with an empty string', async () => {
      await assertServerError(
        project({ $toLong: '$empty' }),
        conversion("Failed to parse number '' in $convert with no onError value: No digits")
      );
    });

    it('$toInt with hex input', async () => {
      await assertServerError(
        project({ $toInt: '$hex' }),
        conversion('Illegal hexadecimal input in $convert with no onError value: 0x10')
      );
    });

    // 8.2 said 'Did not consume any digits' here; 8.3 says 'Invalid number'.
    it('$toDouble with no digits', async () => {
      await assertServerError(
        project({ $toDouble: '$s' }),
        conversion("Failed to parse number 'abc' in $convert with no onError value: Invalid number")
      );
    });

    it('$toDouble with trailing garbage has no full stop (8.3)', async () => {
      await assertServerError(
        project({ $toDouble: '$ns' }),
        conversion(
          "Failed to parse number '12abc' in $convert with no onError value: Did not consume whole string"
        )
      );
    });

    it('$toDouble with leading whitespace', async () => {
      await assertServerError(
        project({ $toDouble: '$ws' }),
        conversion(
          "Failed to parse number ' 2.5' in $convert with no onError value: Leading whitespace"
        )
      );
    });

    it('$toDouble with an empty string', async () => {
      await assertServerError(
        project({ $toDouble: '$empty' }),
        conversion("Failed to parse number '' in $convert with no onError value: Empty string")
      );
    });

    it('$toDecimal with a bad string', async () => {
      await assertServerError(
        project({ $toDecimal: '$s' }),
        conversion(
          "Failed to parse number 'abc' in $convert with no onError value: Failed to parse string to decimal"
        )
      );
    });

    it('$toInt with a date', async () => {
      await assertServerError(
        project({ $toInt: '$dt' }),
        conversion('Unsupported conversion from date to int in $convert with no onError value')
      );
    });

    it('$toInt with a double outside int32', async () => {
      await assertServerError(
        project({ $toInt: '$bigD' }),
        conversion('Conversion would overflow target type in $convert with no onError value: 1e+10')
      );
    });

    it('$toLong with an object', async () => {
      await assertServerError(
        project({ $toLong: '$obj' }),
        conversion('Unsupported conversion from object to long in $convert with no onError value')
      );
    });

    it('$toDouble with an array', async () => {
      await assertServerError(
        project({ $toDouble: '$arr' }),
        conversion('Unsupported conversion from array to double in $convert with no onError value')
      );
    });

    it('$toDecimal with an object', async () => {
      await assertServerError(
        project({ $toDecimal: '$obj' }),
        conversion(
          'Unsupported conversion from object to decimal in $convert with no onError value'
        )
      );
    });

    it('$toDate with a bool', async () => {
      await assertServerError(
        project({ $toDate: '$b' }),
        conversion('Unsupported conversion from bool to date in $convert with no onError value')
      );
    });

    it('$toDate with an int', async () => {
      await assertServerError(
        project({ $toDate: '$n' }),
        conversion('Unsupported conversion from int to date in $convert with no onError value')
      );
    });

    it('$toObjectId with a short string', async () => {
      await assertServerError(
        project({ $toObjectId: '$hex23' }),
        conversion(
          "Failed to parse objectId '507f1f77bcf86cd79943901' in $convert with no onError value: Invalid string length for parsing to OID, expected 24 but found 23"
        )
      );
    });

    it('$toObjectId with a non-hex character', async () => {
      await assertServerError(
        project({ $toObjectId: '$nothex' }),
        conversion(
          "Failed to parse objectId '507f1f77bcf86cd79943901z' in $convert with no onError value: Invalid character found in hex string: z"
        )
      );
    });

    it('$toObjectId with an int', async () => {
      await assertServerError(
        project({ $toObjectId: '$n' }),
        conversion('Unsupported conversion from int to objectId in $convert with no onError value')
      );
    });

    it('$convert to a type with no conversion (minKey via -1)', async () => {
      await assertServerError(
        project({ $convert: { input: '$s', to: '$neg' } }),
        conversion('Unsupported conversion from string to minKey in $convert with no onError value')
      );
    });

    it('$convert with an unknown type name ignores onError', async () => {
      await assertServerError(project({ $convert: { input: '$s', to: '$bad', onError: 'E' } }), {
        code: 2,
        codeName: 'BadValue',
        message: exec('Unknown type name: xyz'),
      });
    });

    it('$convert type names are case-sensitive', async () => {
      await assertServerError(
        project({ $convert: { input: '$n', to: { $concat: ['I', 'nt', '$empty'] } } }),
        { code: 2, codeName: 'BadValue', message: exec('Unknown type name: Int') }
      );
    });

    it("$convert with a non-string, non-number 'to'", async () => {
      await assertServerError(project({ $convert: { input: '$s', to: '$b' } }), {
        code: 9,
        codeName: 'FailedToParse',
        message: exec("$convert's 'to' argument must be a string or number, but is bool"),
      });
    });

    it("$convert with a numeric 'to' that is no BSON type", async () => {
      await assertServerError(project({ $convert: { input: '$s', to: { $add: ['$n', 95] } } }), {
        code: 9,
        codeName: 'FailedToParse',
        message: exec(
          "In $convert, numeric value for 'to' does not correspond to a BSON type: 100"
        ),
      });
    });

    it("$convert with a fractional 'to'", async () => {
      await assertServerError(project({ $convert: { input: '$s', to: '$d' } }), {
        code: 9,
        codeName: 'FailedToParse',
        message: exec("In $convert, numeric 'to' argument is not an integer"),
      });
    });

    it('$convert with a non-object argument', async () => {
      await assertServerError(project({ $convert: '$s' }), {
        code: 9,
        codeName: 'FailedToParse',
        message: parse('$convert expects an object of named arguments but found: string'),
      });
    });

    it("$convert without 'input'", async () => {
      await assertServerError(project({ $convert: { to: 'int' } }), {
        code: 9,
        codeName: 'FailedToParse',
        message: parse("Missing 'input' parameter to $convert"),
      });
    });

    it("$convert without 'to'", async () => {
      await assertServerError(project({ $convert: { input: '$s' } }), {
        code: 9,
        codeName: 'FailedToParse',
        message: parse("Missing 'to' parameter to $convert"),
      });
    });

    it('$convert with an unknown argument', async () => {
      await assertServerError(project({ $convert: { input: '$s', to: 'int', foo: 1 } }), {
        code: 9,
        codeName: 'FailedToParse',
        message: parse('$convert found an unknown argument: foo'),
      });
    });
  });
});
