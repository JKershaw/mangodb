/**
 * Operator registry - maps operator names to handler functions, and every operator to
 * its parse function.
 *
 * The parse contract (MAN-47, piece 3)
 * ------------------------------------
 * The server parses a command's expressions before it runs anything: an invalid argument is
 * refused on an absent collection, an empty one, or in a branch no document takes. MangoDB
 * keeps one definition of each operator's argument rules and reads them twice, with and
 * without a document:
 *
 * 1. An operator owns ONE parse function, `parseX(args: unknown): XParsed`, in its own file.
 *    It never sees a document, evaluates nothing and has no side effects. It holds every
 *    argument check that does not need a value: arity, named parameters, argument form,
 *    which sub-values are expressions, the names it binds, and checks on a constant argument
 *    (`$setField`'s `field` must be a constant string, say; a constant the server only checks
 *    when it optimizes the pipeline, such as a regex or a date format, is MAN-48's and stays
 *    in the handler). It
 *    throws `expressionParseError` (so the stage prefix and the parse phase are the error's
 *    own, not a list of codes) with the server's code and message, probed from a server
 *    (docs/areas/errors.md).
 * 2. It returns a plain object. Each sub-expression of the operator is an `Operand`
 *    (`operand(expr, binds?)`), alone, in an array or in a nested plain object; other fields
 *    are data. Operands are set in the order the server parses them, which is the order the
 *    walk descends in. `binds` lists the variables the operator binds INSIDE that operand,
 *    in order, and nothing else is in scope there beyond what the enclosing expression has.
 *    An operand may carry a `check` (`constantOperand`): a rule the server applies once the
 *    whole operator is parsed, which the walk runs after it has walked every operand, and
 *    which the handler runs itself (`$setField`'s `field`, which must be a constant string).
 * 3. The handler `evalX(args, doc, vars, evaluate)` calls `parseX(args)` first, then
 *    evaluates only the operands it was given, and gets the variables it binds from
 *    `bound(vars, operand, values)`, one value per name in `operand.binds`. So the evaluator
 *    cannot bind a name the walk does not know, and the walk cannot miss an operand the
 *    evaluator reads.
 * 4. `parsers` below lists the operators that follow 1-3. The walk
 *    (`../parse.ts`) calls them without a document, descends into every operand (the untaken
 *    branch of a `$cond` too) with the names in scope, treats `$literal` and BSON values as
 *    data, and adds only what no operator owns: unknown operators (168), field path and
 *    variable name syntax, undefined variables (17276) and object literals. Every operator is
 *    in `parsers` (MAN-97; the inventory test fails for one that is not): the walk's lenient
 *    descent for an operator without one is only a safety net for a new operator added
 *    without its parse function, and the evaluate-time tripwire (`src/parse-tripwire.ts`)
 *    fails the suite on whatever such an operator leaves unprepared.
 *
 * To add an operator: add its oracle rows first (red), write `parseX`, make the handler use
 * it and add it to `parsers`; an operator the server checks nothing about at parse time is
 * a `probed: none` entry in test/integration/errors/parse-time-allow-list.ts. Exemplars: `$cond`, `$ifNull`, `$switch`, `$let` (conditional.ts), `$map`,
 * `$filter` and `$reduce` (array.ts); `test/unit/aggregation/expression-parse.test.ts` pins
 * that the handler and the walk agree for them.
 *
 * Known limit: when one expression has two errors the walk raises its own first (an
 * operator's argument errors before any error inside its operands), where the server
 * interleaves them in its parse order. A single error is always the server's.
 */
import * as arithmetic from './arithmetic.ts';
import * as string from './string.ts';
import * as comparison from './comparison.ts';
import * as conditional from './conditional.ts';
import * as array from './array.ts';
import * as typeConversion from './type-conversion.ts';
import * as date from './date.ts';
import * as object from './object.ts';
import * as trigonometry from './trigonometry.ts';
import * as accumulators from './accumulators.ts';

/**
 * Registry of all expression operators.
 * Each operator is a function that takes (args, doc, vars, evaluate) and returns a value.
 */
export const operators = {
  // Arithmetic
  $add: arithmetic.evalAdd,
  $subtract: arithmetic.evalSubtract,
  $multiply: arithmetic.evalMultiply,
  $divide: arithmetic.evalDivide,
  $abs: arithmetic.evalAbs,
  $ceil: arithmetic.evalCeil,
  $floor: arithmetic.evalFloor,
  $round: arithmetic.evalRound,
  $mod: arithmetic.evalMod,
  $rand: arithmetic.evalRand,
  $exp: arithmetic.evalExp,
  $ln: arithmetic.evalLn,
  $log: arithmetic.evalLog,
  $log10: arithmetic.evalLog10,
  $pow: arithmetic.evalPow,
  $sqrt: arithmetic.evalSqrt,
  $trunc: arithmetic.evalTrunc,

  // String
  $concat: string.evalConcat,
  $toUpper: string.evalToUpper,
  $toLower: string.evalToLower,
  $substrCP: string.evalSubstrCP,
  $strLenCP: string.evalStrLenCP,
  $split: string.evalSplit,
  $trim: string.evalTrim,
  $ltrim: string.evalLTrim,
  $rtrim: string.evalRTrim,
  $toString: string.evalToString,
  $indexOfCP: string.evalIndexOfCP,
  $regexFind: string.evalRegexFind,
  $regexFindAll: string.evalRegexFindAll,
  $regexMatch: string.evalRegexMatch,
  $replaceOne: string.evalReplaceOne,
  $replaceAll: string.evalReplaceAll,
  $strcasecmp: string.evalStrcasecmp,
  $strLenBytes: string.evalStrLenBytes,
  $indexOfBytes: string.evalIndexOfBytes,
  $substrBytes: string.evalSubstrBytes,

  // Comparison
  $gt: comparison.evalGt,
  $gte: comparison.evalGte,
  $lt: comparison.evalLt,
  $lte: comparison.evalLte,
  $eq: comparison.evalEq,
  $ne: comparison.evalNe,
  $cmp: comparison.evalCmp,

  // Boolean/Logical
  $and: comparison.evalAnd,
  $or: comparison.evalOr,
  $not: comparison.evalNot,

  // Conditional
  $cond: conditional.evalCond,
  $ifNull: conditional.evalIfNull,
  $switch: conditional.evalSwitch,
  $let: conditional.evalLet,

  // Array
  $size: array.evalSize,
  $arrayElemAt: array.evalArrayElemAt,
  $slice: array.evalSlice,
  $concatArrays: array.evalConcatArrays,
  $filter: array.evalFilter,
  $map: array.evalMap,
  $reduce: array.evalReduce,
  $in: array.evalIn,
  $first: array.evalFirst,
  $last: array.evalLast,
  $indexOfArray: array.evalIndexOfArray,
  $isArray: array.evalIsArray,
  $range: array.evalRange,
  $reverseArray: array.evalReverseArray,
  $arrayToObject: array.evalArrayToObject,
  $objectToArray: array.evalObjectToArray,
  $zip: array.evalZip,
  $sortArray: array.evalSortArray,
  $firstN: array.evalFirstN,
  $lastN: array.evalLastN,
  $minN: array.evalMinN,
  $maxN: array.evalMaxN,

  // Set operators
  $setUnion: array.evalSetUnion,
  $setIntersection: array.evalSetIntersection,
  $setDifference: array.evalSetDifference,
  $setEquals: array.evalSetEquals,
  $setIsSubset: array.evalSetIsSubset,
  $allElementsTrue: array.evalAllElementsTrue,
  $anyElementTrue: array.evalAnyElementTrue,

  // Type conversion
  $toInt: typeConversion.evalToInt,
  $toDouble: typeConversion.evalToDouble,
  $toBool: typeConversion.evalToBool,
  $toDate: typeConversion.evalToDate,
  $type: typeConversion.evalType,
  $isNumber: typeConversion.evalIsNumber,
  $toLong: typeConversion.evalToLong,
  $toDecimal: typeConversion.evalToDecimal,
  $toObjectId: typeConversion.evalToObjectId,
  $convert: typeConversion.evalConvert,

  // Date
  $year: date.evalYear,
  $month: date.evalMonth,
  $dayOfMonth: date.evalDayOfMonth,
  $hour: date.evalHour,
  $minute: date.evalMinute,
  $second: date.evalSecond,
  $dayOfWeek: date.evalDayOfWeek,
  $dateToString: date.evalDateToString,
  $millisecond: date.evalMillisecond,
  $dayOfYear: date.evalDayOfYear,
  $week: date.evalWeek,
  $isoWeek: date.evalIsoWeek,
  $isoWeekYear: date.evalIsoWeekYear,
  $isoDayOfWeek: date.evalIsoDayOfWeek,
  $dateAdd: date.evalDateAdd,
  $dateSubtract: date.evalDateSubtract,
  $dateDiff: date.evalDateDiff,
  $dateFromParts: date.evalDateFromParts,
  $dateToParts: date.evalDateToParts,
  $dateFromString: date.evalDateFromString,

  // Object
  $getField: object.evalGetField,
  $setField: object.evalSetField,
  $mergeObjects: object.evalMergeObjects,

  // Accumulators as expressions (the $group engine, fed the operand values)
  $sum: accumulators.evalSum,
  $avg: accumulators.evalAvg,
  $min: accumulators.evalMin,
  $max: accumulators.evalMax,
  $stdDevPop: accumulators.evalStdDevPop,
  $stdDevSamp: accumulators.evalStdDevSamp,

  // Trigonometry
  $sin: trigonometry.evalSin,
  $cos: trigonometry.evalCos,
  $tan: trigonometry.evalTan,
  $asin: trigonometry.evalAsin,
  $acos: trigonometry.evalAcos,
  $atan: trigonometry.evalAtan,
  $atan2: trigonometry.evalAtan2,
  $sinh: trigonometry.evalSinh,
  $cosh: trigonometry.evalCosh,
  $tanh: trigonometry.evalTanh,
  $asinh: trigonometry.evalAsinh,
  $acosh: trigonometry.evalAcosh,
  $atanh: trigonometry.evalAtanh,
  $degreesToRadians: trigonometry.evalDegreesToRadians,
  $radiansToDegrees: trigonometry.evalRadiansToDegrees,
};

/**
 * Parse functions of the operators (all of them since MAN-97; see the contract at the top). A parse function
 * returns the operator's operands; the walk visits every one of them.
 */
export const parsers: Readonly<Record<string, ((args: unknown) => unknown) | undefined>> = {
  // Arithmetic, comparison and boolean (MAN-89)
  $add: arithmetic.parseAdd,
  $subtract: arithmetic.parseSubtract,
  $multiply: arithmetic.parseMultiply,
  $divide: arithmetic.parseDivide,
  $abs: arithmetic.parseAbs,
  $ceil: arithmetic.parseCeil,
  $floor: arithmetic.parseFloor,
  $round: arithmetic.parseRound,
  $mod: arithmetic.parseMod,
  $rand: arithmetic.parseRand,
  $exp: arithmetic.parseExp,
  $ln: arithmetic.parseLn,
  $log: arithmetic.parseLog,
  $log10: arithmetic.parseLog10,
  $pow: arithmetic.parsePow,
  $sqrt: arithmetic.parseSqrt,
  $trunc: arithmetic.parseTrunc,
  $gt: comparison.parseGt,
  $gte: comparison.parseGte,
  $lt: comparison.parseLt,
  $lte: comparison.parseLte,
  $eq: comparison.parseEq,
  $ne: comparison.parseNe,
  $cmp: comparison.parseCmp,
  $and: comparison.parseAnd,
  $or: comparison.parseOr,
  $not: comparison.parseNot,
  // String and regex (MAN-90)
  $concat: string.parseConcat,
  $toUpper: string.parseToUpper,
  $toLower: string.parseToLower,
  $substrCP: string.parseSubstrCP,
  $substrBytes: string.parseSubstrBytes,
  $strLenCP: string.parseStrLenCP,
  $strLenBytes: string.parseStrLenBytes,
  $strcasecmp: string.parseStrcasecmp,
  $split: string.parseSplit,
  $indexOfCP: string.parseIndexOfCP,
  $indexOfBytes: string.parseIndexOfBytes,
  $toString: string.parseToString,
  $trim: string.parseTrim,
  $ltrim: string.parseLTrim,
  $rtrim: string.parseRTrim,
  $regexMatch: string.parseRegexMatch,
  $regexFind: string.parseRegexFind,
  $regexFindAll: string.parseRegexFindAll,
  $replaceOne: string.parseReplaceOne,
  $replaceAll: string.parseReplaceAll,
  // Array, set and object-array (MAN-91)
  $size: array.parseSize,
  $arrayElemAt: array.parseArrayElemAt,
  $slice: array.parseSlice,
  $concatArrays: array.parseConcatArrays,
  $in: array.parseIn,
  $first: array.parseFirst,
  $last: array.parseLast,
  $indexOfArray: array.parseIndexOfArray,
  $isArray: array.parseIsArray,
  $range: array.parseRange,
  $reverseArray: array.parseReverseArray,
  $arrayToObject: array.parseArrayToObject,
  $objectToArray: array.parseObjectToArray,
  $zip: array.parseZip,
  $sortArray: array.parseSortArray,
  $firstN: array.parseFirstN,
  $lastN: array.parseLastN,
  $minN: array.parseMinN,
  $maxN: array.parseMaxN,
  $setUnion: array.parseSetUnion,
  $setIntersection: array.parseSetIntersection,
  $setDifference: array.parseSetDifference,
  $setEquals: array.parseSetEquals,
  $setIsSubset: array.parseSetIsSubset,
  $allElementsTrue: array.parseAllElementsTrue,
  $anyElementTrue: array.parseAnyElementTrue,
  // Date (MAN-92)
  $year: date.parseYear,
  $month: date.parseMonth,
  $dayOfMonth: date.parseDayOfMonth,
  $hour: date.parseHour,
  $minute: date.parseMinute,
  $second: date.parseSecond,
  $millisecond: date.parseMillisecond,
  $dayOfWeek: date.parseDayOfWeek,
  $dayOfYear: date.parseDayOfYear,
  $week: date.parseWeek,
  $isoWeek: date.parseIsoWeek,
  $isoWeekYear: date.parseIsoWeekYear,
  $isoDayOfWeek: date.parseIsoDayOfWeek,
  $dateAdd: date.parseDateAdd,
  $dateSubtract: date.parseDateSubtract,
  $dateDiff: date.parseDateDiff,
  $dateFromParts: date.parseDateFromParts,
  $dateToParts: date.parseDateToParts,
  $dateFromString: date.parseDateFromString,
  $dateToString: date.parseDateToString,
  // Type conversion, object and trigonometry (MAN-93)
  $toInt: typeConversion.parseToInt,
  $toDouble: typeConversion.parseToDouble,
  $toBool: typeConversion.parseToBool,
  $toDate: typeConversion.parseToDate,
  $toLong: typeConversion.parseToLong,
  $toDecimal: typeConversion.parseToDecimal,
  $toObjectId: typeConversion.parseToObjectId,
  $type: typeConversion.parseType,
  $isNumber: typeConversion.parseIsNumber,
  $convert: typeConversion.parseConvert,
  $getField: object.parseGetField,
  $setField: object.parseSetField,
  $mergeObjects: object.parseMergeObjects,
  $sin: trigonometry.parseSin,
  $cos: trigonometry.parseCos,
  $tan: trigonometry.parseTan,
  $asin: trigonometry.parseAsin,
  $acos: trigonometry.parseAcos,
  $atan: trigonometry.parseAtan,
  $atan2: trigonometry.parseAtan2,
  $sinh: trigonometry.parseSinh,
  $cosh: trigonometry.parseCosh,
  $tanh: trigonometry.parseTanh,
  $asinh: trigonometry.parseAsinh,
  $acosh: trigonometry.parseAcosh,
  $atanh: trigonometry.parseAtanh,
  $degreesToRadians: trigonometry.parseDegreesToRadians,
  $radiansToDegrees: trigonometry.parseRadiansToDegrees,
  // Accumulators as expressions (MAN-94)
  $sum: accumulators.parseSum,
  $avg: accumulators.parseAvg,
  $min: accumulators.parseMin,
  $max: accumulators.parseMax,
  $stdDevPop: accumulators.parseStdDevPop,
  $stdDevSamp: accumulators.parseStdDevSamp,
  // Conditional and array exemplars (MAN-88)
  $cond: conditional.parseCond,
  $ifNull: conditional.parseIfNull,
  $switch: conditional.parseSwitch,
  $let: conditional.parseLet,
  $map: array.parseMap,
  $filter: array.parseFilter,
  $reduce: array.parseReduce,
};
