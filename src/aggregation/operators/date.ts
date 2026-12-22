/**
 * Date expression operators. Each has a parse function (the contract is at the top of
 * `operators/index.ts`) that holds the argument checks the server makes when it parses the
 * command: the shape of the argument, which named parameters are present, and the operands.
 * The handler parses, then evaluates. What stays in the handler needs a value: the type of a
 * date, `amount`, `unit` or a part, the format string. A CONSTANT that is wrong (`unit: 'x'`,
 * a time zone that does not exist) is the server's optimizer (MAN-48), not a parse error.
 *
 * MangoDB has no time zones, so `timezone` is an operand (it is walked, as on the server) that
 * the handlers do not read, as before; the extractors (`$year` and the rest), which refused
 * the whole `{date, timezone}` form before, still refuse a `timezone`.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';
import { isObjectIdLike } from '../../bson-types.ts';
import { formatBsonDocument } from '../../bson-format.ts';
import { expressionParseError } from '../stage-errors.ts';
import { namedArguments, operand, type Operand } from '../operand.ts';
import {
  addDateStep,
  dateDiff,
  isoWeekOfYear,
  isoWeekYearOf,
  isValidTimeUnit,
  parseDayOfWeek as parseWeekdayName,
  weekOfYear,
  type TimeUnit,
} from '../date-utils.ts';
import { parseDateString } from '../date-string.ts';
import { renderValue } from './string.ts';

// ---- Parse functions ----------------------------------------------------------------------

/** What the extractors (`$year` and the rest) parse: the date, and a time zone if one was given. */
export interface DatePartParsed {
  date: Operand;
  timezone?: Operand;
}
export interface DateArithmeticParsed {
  startDate: Operand;
  unit: Operand;
  amount: Operand;
  timezone?: Operand;
}
export interface DateDiffParsed {
  startDate: Operand;
  endDate: Operand;
  unit: Operand;
  startOfWeek?: Operand;
  timezone?: Operand;
}
export interface DateFromPartsParsed {
  /** True for the ISO week form (`isoWeekYear`), false for the calendar form (`year`). */
  iso: boolean;
  /** Every part that was given, and `timezone`, in the order written. */
  parts: Record<string, Operand>;
}
export interface DateToPartsParsed {
  date: Operand;
  iso8601?: Operand;
  timezone?: Operand;
}
export interface DateFromStringParsed {
  dateString: Operand;
  format?: Operand;
  timezone?: Operand;
  onError?: Operand;
  onNull?: Operand;
}
export interface DateToStringParsed {
  date: Operand;
  format?: Operand;
  timezone?: Operand;
  onNull?: Operand;
}

/**
 * The named parameters of an operator, as operands in the order written. The server reads the
 * keys in order and refuses an unknown one where it meets it, before it looks for a missing
 * one, so the caller checks what is missing after this.
 */
function namedOperands(
  named: Record<string, unknown>,
  allowed: readonly string[],
  unknown: (key: string) => Error
): Record<string, Operand> {
  const out: Record<string, Operand> = {};
  for (const [key, value] of Object.entries(named)) {
    if (!allowed.includes(key)) throw unknown(key);
    out[key] = operand(value);
  }
  return out;
}

/**
 * `{$year: <date>}`, `{$year: [<date>]}` or `{$year: {date, timezone?}}`. An object whose
 * first key starts with `$` is an expression (`{$year: {$toDate: '$s'}}`), not the named form.
 */
export function parseDatePart(op: string, args: unknown): DatePartParsed {
  if (Array.isArray(args)) {
    if (args.length !== 1) {
      throw expressionParseError(
        `${op} accepts exactly one argument if given an array, but was given ${args.length}`,
        40536
      );
    }
    return { date: operand(args[0]) };
  }
  const named = namedArguments(args);
  if (named === undefined || Object.keys(named)[0]?.startsWith('$')) {
    return { date: operand(args) };
  }
  const parsed = namedOperands(named, ['date', 'timezone'], (key) =>
    expressionParseError(`unrecognized option to ${op}: "${key}"`, 40535)
  );
  if (parsed.date === undefined) {
    throw expressionParseError(
      `missing 'date' argument to ${op}, provided: ${op}: ${formatBsonDocument(named)}`,
      40539
    );
  }
  return { date: parsed.date, timezone: parsed.timezone };
}

function parseDateArithmetic(op: string, args: unknown): DateArithmeticParsed {
  const named = namedArguments(args);
  if (named === undefined) {
    throw expressionParseError(`${op} expects an object as its argument`, 5166400);
  }
  const parsed = namedOperands(named, ['startDate', 'unit', 'amount', 'timezone'], (key) =>
    expressionParseError(
      `Unrecognized argument to ${op}: ${key}. Expected arguments are startDate, unit, amount, and optionally timezone.`,
      5166401
    )
  );
  if (!parsed.startDate || !parsed.unit || !parsed.amount) {
    throw expressionParseError(`${op} requires startDate, unit, and amount to be present`, 5166402);
  }
  return {
    startDate: parsed.startDate,
    unit: parsed.unit,
    amount: parsed.amount,
    timezone: parsed.timezone,
  };
}
export const parseDateAdd = (args: unknown): DateArithmeticParsed =>
  parseDateArithmetic('$dateAdd', args);
export const parseDateSubtract = (args: unknown): DateArithmeticParsed =>
  parseDateArithmetic('$dateSubtract', args);

/** `{$dateDiff: {startDate, endDate, unit, timezone?, startOfWeek?}}` (5166301-5166305). */
export function parseDateDiff(args: unknown): DateDiffParsed {
  const named = namedArguments(args);
  if (named === undefined) {
    throw expressionParseError('$dateDiff only supports an object as its argument', 5166301);
  }
  const parsed = namedOperands(
    named,
    ['startDate', 'endDate', 'unit', 'timezone', 'startOfWeek'],
    (key) => expressionParseError(`Unrecognized argument to $dateDiff: ${key}`, 5166302)
  );
  if (!parsed.startDate) {
    throw expressionParseError("Missing 'startDate' parameter to $dateDiff", 5166303);
  }
  if (!parsed.endDate) {
    throw expressionParseError("Missing 'endDate' parameter to $dateDiff", 5166304);
  }
  if (!parsed.unit) {
    throw expressionParseError("Missing 'unit' parameter to $dateDiff", 5166305);
  }
  return {
    startDate: parsed.startDate,
    endDate: parsed.endDate,
    unit: parsed.unit,
    startOfWeek: parsed.startOfWeek,
    timezone: parsed.timezone,
  };
}

const CALENDAR_PARTS = ['year', 'month', 'day'];
const ISO_PARTS = ['isoWeekYear', 'isoWeek', 'isoDayOfWeek'];
const CLOCK_PARTS = ['hour', 'minute', 'second', 'millisecond'];

/**
 * `{$dateFromParts: {year, month?, day?, ...}}` or the ISO form `{isoWeekYear, isoWeek?,
 * isoDayOfWeek?, ...}`. An unknown name (40518) comes first, then a missing `year` and
 * `isoWeekYear` (40516), then a `year` with any ISO part (40489), then an `isoWeekYear` with a
 * `month` or `day` (40525).
 */
export function parseDateFromParts(args: unknown): DateFromPartsParsed {
  const named = namedArguments(args);
  if (named === undefined) {
    throw expressionParseError('$dateFromParts only supports an object as its argument', 40519);
  }
  const parts = namedOperands(
    named,
    [...CALENDAR_PARTS, ...ISO_PARTS, ...CLOCK_PARTS, 'timezone'],
    (key) => expressionParseError(`Unrecognized argument to $dateFromParts: ${key}`, 40518)
  );
  if (!parts.year && !parts.isoWeekYear) {
    throw expressionParseError(
      "$dateFromParts requires either 'year' or 'isoWeekYear' to be present",
      40516
    );
  }
  if (parts.year && ISO_PARTS.some((name) => parts[name])) {
    throw expressionParseError(
      '$dateFromParts does not allow mixing natural dates with ISO dates',
      40489
    );
  }
  if (!parts.year && (parts.month || parts.day)) {
    throw expressionParseError(
      '$dateFromParts does not allow mixing ISO dates with natural dates',
      40525
    );
  }
  return { iso: parts.isoWeekYear !== undefined, parts };
}

/** `{$dateToParts: {date, timezone?, iso8601?}}` (40520, 40522, 40524). */
export function parseDateToParts(args: unknown): DateToPartsParsed {
  const named = namedArguments(args);
  if (named === undefined) {
    throw expressionParseError('$dateToParts only supports an object as its argument', 40524);
  }
  const parsed = namedOperands(named, ['date', 'timezone', 'iso8601'], (key) =>
    expressionParseError(`Unrecognized argument to $dateToParts: ${key}`, 40520)
  );
  if (!parsed.date) {
    throw expressionParseError("Missing 'date' parameter to $dateToParts", 40522);
  }
  return { date: parsed.date, iso8601: parsed.iso8601, timezone: parsed.timezone };
}

/** `{$dateFromString: {dateString, format?, timezone?, onError?, onNull?}}` (40540-40542). */
export function parseDateFromString(args: unknown): DateFromStringParsed {
  const named = namedArguments(args);
  if (named === undefined) {
    throw expressionParseError(
      `$dateFromString only supports an object as an argument, found: ${getBSONTypeName(args)}`,
      40540
    );
  }
  const parsed = namedOperands(
    named,
    ['dateString', 'timezone', 'format', 'onError', 'onNull'],
    (key) => expressionParseError(`Unrecognized argument to $dateFromString: ${key}`, 40541)
  );
  if (!parsed.dateString) {
    throw expressionParseError("Missing 'dateString' parameter to $dateFromString", 40542);
  }
  return {
    dateString: parsed.dateString,
    format: parsed.format,
    timezone: parsed.timezone,
    onError: parsed.onError,
    onNull: parsed.onNull,
  };
}

/** `{$dateToString: {date, format?, timezone?, onNull?}}` (18534, 18628, 18629). */
export function parseDateToString(args: unknown): DateToStringParsed {
  const named = namedArguments(args);
  if (named === undefined) {
    throw expressionParseError('$dateToString only supports an object as its argument', 18629);
  }
  const parsed = namedOperands(named, ['date', 'format', 'timezone', 'onNull'], (key) =>
    expressionParseError(`Unrecognized argument to $dateToString: ${key}`, 18534)
  );
  if (!parsed.date) {
    throw expressionParseError("Missing 'date' parameter to $dateToString", 18628);
  }
  return {
    date: parsed.date,
    format: parsed.format,
    timezone: parsed.timezone,
    onNull: parsed.onNull,
  };
}

/** The extractors: every operator that takes `<date>`, `[<date>]` or `{date, timezone?}`. */
export const DATE_PART_OPERATORS = [
  '$year',
  '$month',
  '$dayOfMonth',
  '$hour',
  '$minute',
  '$second',
  '$millisecond',
  '$dayOfWeek',
  '$dayOfYear',
  '$week',
  '$isoWeek',
  '$isoWeekYear',
  '$isoDayOfWeek',
] as const;

export const parseYear = (args: unknown): DatePartParsed => parseDatePart('$year', args);
export const parseMonth = (args: unknown): DatePartParsed => parseDatePart('$month', args);
export const parseDayOfMonth = (args: unknown): DatePartParsed =>
  parseDatePart('$dayOfMonth', args);
export const parseHour = (args: unknown): DatePartParsed => parseDatePart('$hour', args);
export const parseMinute = (args: unknown): DatePartParsed => parseDatePart('$minute', args);
export const parseSecond = (args: unknown): DatePartParsed => parseDatePart('$second', args);
export const parseMillisecond = (args: unknown): DatePartParsed =>
  parseDatePart('$millisecond', args);
export const parseDayOfWeek = (args: unknown): DatePartParsed => parseDatePart('$dayOfWeek', args);
export const parseDayOfYear = (args: unknown): DatePartParsed => parseDatePart('$dayOfYear', args);
export const parseWeek = (args: unknown): DatePartParsed => parseDatePart('$week', args);
export const parseIsoWeek = (args: unknown): DatePartParsed => parseDatePart('$isoWeek', args);
export const parseIsoWeekYear = (args: unknown): DatePartParsed =>
  parseDatePart('$isoWeekYear', args);
export const parseIsoDayOfWeek = (args: unknown): DatePartParsed =>
  parseDatePart('$isoDayOfWeek', args);

/**
 * Convert an evaluated value to a Date the way the date operators do:
 * null/missing stay null, an ObjectId yields its timestamp, and any other
 * non-date fails.
 */
function toDateOrNull(value: unknown): Date | null {
  if (value === null || value === undefined) {
    return null;
  }
  if (value instanceof Date) {
    return value;
  }
  if (isObjectIdLike(value)) return value.getTimestamp();
  throw new MongoServerError(
    `can't convert from BSON type ${getBSONTypeName(value)} to Date`,
    16006
  );
}

/**
 * Helper to extract and validate a date value for date operators.
 */
function extractDateValue(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  operatorName: string,
  evaluate: EvaluateExpressionFn
): Date | null {
  const parsed = parseDatePart(operatorName, args);
  if (parsed.timezone !== undefined) {
    // MangoDB has no time zones: answering in UTC would be a different result, not an error.
    throw new MongoServerError(
      `${operatorName} does not support the 'timezone' argument: MangoDB would ignore it and return a different result than MongoDB.`,
      72
    );
  }
  const value = toDateOrNull(evaluate(parsed.date.expr, doc, vars));

  if (value === null) {
    return null;
  }

  if (isNaN(value.getTime())) {
    throw new Error(`${operatorName} requires a valid date`);
  }

  return value;
}

export function evalYear(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$year', evaluate);
  if (value === null) return null;
  return value.getUTCFullYear();
}

export function evalMonth(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$month', evaluate);
  if (value === null) return null;
  return value.getUTCMonth() + 1;
}

export function evalDayOfMonth(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$dayOfMonth', evaluate);
  if (value === null) return null;
  return value.getUTCDate();
}

export function evalHour(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$hour', evaluate);
  if (value === null) return null;
  return value.getUTCHours();
}

export function evalMinute(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$minute', evaluate);
  if (value === null) return null;
  return value.getUTCMinutes();
}

export function evalSecond(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$second', evaluate);
  if (value === null) return null;
  return value.getUTCSeconds();
}

export function evalDayOfWeek(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$dayOfWeek', evaluate);
  if (value === null) return null;
  return value.getUTCDay() + 1;
}

/**
 * Format a date according to MongoDB's format specifiers.
 */
function formatDate(date: Date, format: string): string {
  const pad2 = (n: number) => n.toString().padStart(2, '0');
  const pad3 = (n: number) => n.toString().padStart(3, '0');
  const pad4 = (n: number) => n.toString().padStart(4, '0');

  const startOfYear = Date.UTC(date.getUTCFullYear(), 0, 1);
  const dayOfYear = Math.floor((date.getTime() - startOfYear) / (24 * 60 * 60 * 1000)) + 1;

  const isoDayOfWeek = date.getUTCDay() === 0 ? 7 : date.getUTCDay();

  return format
    .replace(/%Y/g, pad4(date.getUTCFullYear()))
    .replace(/%m/g, pad2(date.getUTCMonth() + 1))
    .replace(/%d/g, pad2(date.getUTCDate()))
    .replace(/%H/g, pad2(date.getUTCHours()))
    .replace(/%M/g, pad2(date.getUTCMinutes()))
    .replace(/%S/g, pad2(date.getUTCSeconds()))
    .replace(/%L/g, pad3(date.getUTCMilliseconds()))
    .replace(/%j/g, pad3(dayOfYear))
    .replace(/%w/g, (date.getUTCDay() + 1).toString())
    .replace(/%u/g, isoDayOfWeek.toString())
    .replace(/%U/g, pad2(weekOfYear(date)))
    .replace(/%V/g, pad2(isoWeekOfYear(date)));
}

/** Format specifiers $dateToString accepts. */
const DATE_FORMAT_CHARS = new Set('bBdGHjLmMSuUVwYzZ%'.split(''));

function validateDateFormat(format: string): void {
  for (let i = 0; i < format.length; i++) {
    if (format[i] !== '%') continue;
    if (i + 1 >= format.length) {
      throw new MongoServerError("Unmatched '%' at end of format string", 18535);
    }
    const c = format[i + 1];
    if (!DATE_FORMAT_CHARS.has(c)) {
      throw new MongoServerError(`Invalid format character '%${c}' in format string`, 18536);
    }
    i++;
  }
}

export function evalDateToString(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): string | null {
  const spec = parseDateToString(args);

  let format = '%Y-%m-%dT%H:%M:%S.%LZ';
  if (spec.format !== undefined) {
    const formatValue = evaluate(spec.format.expr, doc, vars);
    if (formatValue === null || formatValue === undefined) {
      return null;
    }
    if (typeof formatValue !== 'string') {
      throw new MongoServerError(
        `$dateToString requires that 'format' be a string, found: ${getBSONTypeName(formatValue)} with value ${renderValue(formatValue, true)}`,
        18533
      );
    }
    validateDateFormat(formatValue);
    format = formatValue;
  }

  const rawDate = evaluate(spec.date.expr, doc, vars);

  if (rawDate === null || rawDate === undefined) {
    if (spec.onNull !== undefined) {
      const onNullValue = evaluate(spec.onNull.expr, doc, vars);
      return onNullValue as string | null;
    }
    return null;
  }

  const dateValue = toDateOrNull(rawDate) as Date;

  if (isNaN(dateValue.getTime())) {
    throw new Error(`$dateToString requires a valid date`);
  }

  return formatDate(dateValue, format);
}

/**
 * $millisecond - Returns the millisecond portion of a date.
 */
export function evalMillisecond(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$millisecond', evaluate);
  if (value === null) return null;
  return value.getUTCMilliseconds();
}

/**
 * $dayOfYear - Returns the day of the year for a date (1-366).
 */
export function evalDayOfYear(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$dayOfYear', evaluate);
  if (value === null) return null;
  const startOfYear = new Date(Date.UTC(value.getUTCFullYear(), 0, 1));
  return Math.floor((value.getTime() - startOfYear.getTime()) / (24 * 60 * 60 * 1000)) + 1;
}

/**
 * $week - Returns the week number for a date (0-53).
 */
export function evalWeek(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$week', evaluate);
  if (value === null) return null;

  return weekOfYear(value);
}

/**
 * $isoWeek - Returns the ISO week number for a date (1-53).
 */
export function evalIsoWeek(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$isoWeek', evaluate);
  if (value === null) return null;

  return isoWeekOfYear(value);
}

/**
 * $isoWeekYear - Returns the ISO week year for a date.
 */
export function evalIsoWeekYear(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$isoWeekYear', evaluate);
  if (value === null) return null;

  return isoWeekYearOf(value);
}

/**
 * $isoDayOfWeek - Returns the ISO day of the week (1-7, Monday = 1).
 */
export function evalIsoDayOfWeek(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const value = extractDateValue(args, doc, vars, '$isoDayOfWeek', evaluate);
  if (value === null) return null;
  const day = value.getUTCDay();
  return day === 0 ? 7 : day;
}

/**
 * $dateAdd - Adds a specified amount to a date.
 */
export function evalDateAdd(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Date | null {
  return dateArithmetic('$dateAdd', args, doc, vars, evaluate, 1);
}

/**
 * Validate the time unit argument of $dateAdd/$dateSubtract/$dateDiff.
 */
function checkTimeUnit(op: string, unit: unknown): TimeUnit {
  if (typeof unit !== 'string') {
    throw new MongoServerError(
      `${op} requires 'unit' to be a string, but got ${getBSONTypeName(unit)}`,
      5439013
    );
  }
  if (!isValidTimeUnit(unit)) {
    throw new MongoServerError(
      `${op} parameter 'unit' value parsing failed :: caused by :: unknown time unit value: ${unit}`,
      9
    );
  }
  return unit;
}

function dateArithmetic(
  op: string,
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn,
  sign: 1 | -1
): Date | null {
  const spec = parseDateArithmetic(op, args);
  const startValue = evaluate(spec.startDate.expr, doc, vars);
  const unitValue = evaluate(spec.unit.expr, doc, vars);
  const amountValue = evaluate(spec.amount.expr, doc, vars);

  if (
    startValue === null ||
    startValue === undefined ||
    unitValue === null ||
    unitValue === undefined ||
    amountValue === null ||
    amountValue === undefined
  ) {
    return null;
  }

  const unit = checkTimeUnit(op, unitValue);

  let startDate: Date;
  try {
    startDate = toDateOrNull(startValue) as Date;
  } catch {
    throw new MongoServerError(`${op} requires startDate to be convertible to a date`, 5166403);
  }

  if (typeof amountValue !== 'number' || !Number.isInteger(amountValue)) {
    throw new MongoServerError(`${op} expects integer amount of time units`, 5166405);
  }
  // The one date-step rule (shared with $densify): months, quarters and years clamp the day of
  // the month to the length of the month they land in, the other units are fixed lengths in UTC.
  return addDateStep(startDate, amountValue * sign, unit);
}

/**
 * $dateSubtract - Subtracts a specified amount from a date.
 */
export function evalDateSubtract(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Date | null {
  return dateArithmetic('$dateSubtract', args, doc, vars, evaluate, -1);
}

/**
 * $dateDiff - Returns the difference between two dates.
 */
export function evalDateDiff(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): number | null {
  const spec = parseDateDiff(args);
  const startValue = evaluate(spec.startDate.expr, doc, vars);
  const endValue = evaluate(spec.endDate.expr, doc, vars);
  const unitValue = evaluate(spec.unit.expr, doc, vars);

  if (
    startValue === null ||
    startValue === undefined ||
    endValue === null ||
    endValue === undefined ||
    unitValue === null ||
    unitValue === undefined
  ) {
    return null;
  }

  const unit = checkTimeUnit('$dateDiff', unitValue);
  const toDiffDate = (name: string, value: unknown): Date => {
    try {
      return toDateOrNull(value) as Date;
    } catch {
      throw new MongoServerError(
        `$dateDiff requires '${name}' to be a date, but got ${getBSONTypeName(value)}`,
        5166307
      );
    }
  };
  const startDate = toDiffDate('startDate', startValue);
  const endDate = toDiffDate('endDate', endValue);

  // `startOfWeek` is read only for the week unit: any other unit ignores it, a bad value
  // included, and a null one makes only a week difference null.
  let startOfWeek = 0;
  if (unit === 'week' && spec.startOfWeek !== undefined) {
    const sowValue = evaluate(spec.startOfWeek.expr, doc, vars);
    if (sowValue === null || sowValue === undefined) {
      return null;
    }
    if (typeof sowValue !== 'string') {
      throw new MongoServerError(
        `$dateDiff requires 'startOfWeek' to be a string, but got ${getBSONTypeName(sowValue)}`,
        5439015
      );
    }
    const day = parseWeekdayName(sowValue);
    if (day === undefined) {
      throw new MongoServerError(
        `$dateDiff parameter 'startOfWeek' value cannot be recognized as a day of a week: ${sowValue}`,
        5439016
      );
    }
    startOfWeek = day;
  }

  return dateDiff(startDate, endDate, unit as TimeUnit, startOfWeek);
}

/**
 * $dateFromParts - Constructs a date from its constituent parts.
 */
export function evalDateFromParts(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Date | null {
  const { iso, parts: operands } = parseDateFromParts(args);
  const names = iso
    ? (['isoWeekYear', 'isoWeek', 'isoDayOfWeek'] as const)
    : (['year', 'month', 'day'] as const);
  const defaults: Record<string, number> = {
    month: 1,
    day: 1,
    isoWeek: 1,
    isoDayOfWeek: 1,
    hour: 0,
    minute: 0,
    second: 0,
    millisecond: 0,
  };
  const parts: Record<string, number> = {};
  for (const name of [...names, 'hour', 'minute', 'second', 'millisecond']) {
    if (operands[name] === undefined && name in defaults) {
      parts[name] = defaults[name];
      continue;
    }
    const value = evaluate(operands[name].expr, doc, vars);
    if (value === null || value === undefined) {
      return null;
    }
    if (typeof value !== 'number' || !Number.isInteger(value)) {
      throw new MongoServerError(
        `'${name}' must evaluate to an integer, found ${getBSONTypeName(value)} with value ${renderValue(value, true)}`,
        40515
      );
    }
    parts[name] = value;
  }
  for (const name of Object.keys(parts)) {
    const value = parts[name];
    if (name === 'year' || name === 'isoWeekYear') {
      if (value < 1 || value > 9999) {
        throw new MongoServerError(
          `'${name}' must evaluate to an integer in the range 1 to 9999, found ${value}`,
          name === 'year' ? 40523 : 31095
        );
      }
    } else if (value < -32768 || value > 32767) {
      throw new MongoServerError(
        `'${name}' must evaluate to a value in the range [-32768, 32767]; value ${value} is not in range`,
        31034
      );
    }
  }

  if (iso) {
    // Find Jan 4 of the ISO week year (always in week 1)
    const jan4 = new Date(Date.UTC(parts.isoWeekYear, 0, 4));
    const jan4DayOfWeek = jan4.getUTCDay() || 7;
    const startOfISOWeek1 = new Date(jan4.getTime() - (jan4DayOfWeek - 1) * 24 * 60 * 60 * 1000);

    return new Date(
      startOfISOWeek1.getTime() +
        (parts.isoWeek - 1) * 7 * 24 * 60 * 60 * 1000 +
        (parts.isoDayOfWeek - 1) * 24 * 60 * 60 * 1000 +
        Date.UTC(1970, 0, 1, parts.hour, parts.minute, parts.second, parts.millisecond)
    );
  }

  return new Date(
    Date.UTC(
      parts.year,
      parts.month - 1,
      parts.day,
      parts.hour,
      parts.minute,
      parts.second,
      parts.millisecond
    )
  );
}

/**
 * $dateToParts - Returns a document with the constituent parts of a date.
 */
export function evalDateToParts(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Record<string, number> | null {
  const spec = parseDateToParts(args);
  // The server reads `iso8601` before the date: a null one answers null, a non-boolean fails.
  let iso8601 = false;
  if (spec.iso8601 !== undefined) {
    const isoValue = evaluate(spec.iso8601.expr, doc, vars);
    if (isoValue === null || isoValue === undefined) {
      return null;
    }
    if (typeof isoValue !== 'boolean') {
      throw new MongoServerError(
        `iso8601 must evaluate to a bool, found ${getBSONTypeName(isoValue)}`,
        40521
      );
    }
    iso8601 = isoValue;
  }
  const dateValue = toDateOrNull(evaluate(spec.date.expr, doc, vars));

  if (dateValue === null) {
    return null;
  }

  if (iso8601) {
    const day = dateValue.getUTCDay();
    const isoDayOfWeek = day === 0 ? 7 : day;

    const isoWeek = isoWeekOfYear(dateValue);
    const isoWeekYear = isoWeekYearOf(dateValue);

    return {
      isoWeekYear,
      isoWeek,
      isoDayOfWeek,
      hour: dateValue.getUTCHours(),
      minute: dateValue.getUTCMinutes(),
      second: dateValue.getUTCSeconds(),
      millisecond: dateValue.getUTCMilliseconds(),
    };
  } else {
    return {
      year: dateValue.getUTCFullYear(),
      month: dateValue.getUTCMonth() + 1,
      day: dateValue.getUTCDate(),
      hour: dateValue.getUTCHours(),
      minute: dateValue.getUTCMinutes(),
      second: dateValue.getUTCSeconds(),
      millisecond: dateValue.getUTCMilliseconds(),
    };
  }
}

/**
 * $dateFromString - Converts a date/time string to a date object.
 */
export function evalDateFromString(
  args: unknown,
  doc: Document,
  vars: VariableContext | undefined,
  evaluate: EvaluateExpressionFn
): Date | null {
  const spec = parseDateFromString(args);
  const dateString = evaluate(spec.dateString.expr, doc, vars);

  if (dateString === null || dateString === undefined) {
    if (spec.onNull !== undefined) {
      return evaluate(spec.onNull.expr, doc, vars) as Date | null;
    }
    return null;
  }

  if (typeof dateString !== 'string') {
    if (spec.onError !== undefined) {
      return evaluate(spec.onError.expr, doc, vars) as Date | null;
    }
    throw new MongoServerError(
      `$dateFromString requires that 'dateString' be a string, found: ${getBSONTypeName(dateString)} with value ${renderValue(dateString, true)}`,
      241
    );
  }

  try {
    return parseDateString(dateString);
  } catch (err) {
    // onError catches the parse failure (241) only, not the '@' overflow (159)
    if (spec.onError !== undefined && err instanceof MongoServerError && err.code === 241) {
      return evaluate(spec.onError.expr, doc, vars) as Date | null;
    }
    throw err;
  }
}
