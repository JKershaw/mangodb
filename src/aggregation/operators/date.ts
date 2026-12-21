/**
 * Date expression operators.
 */
import type { Document } from '../../types.ts';
import type { VariableContext, EvaluateExpressionFn } from '../types.ts';
import { getBSONTypeName } from '../helpers.ts';
import { MongoServerError } from '../../errors.ts';
import { isObjectIdLike } from '../../bson-types.ts';
import { dateDiff, isValidTimeUnit, parseDayOfWeek, type TimeUnit } from '../date-utils.ts';
import { renderValue } from './string.ts';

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
  const value = toDateOrNull(evaluate(args, doc, vars));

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

  const startOfYearDate = new Date(startOfYear);
  const startDayOfWeek = startOfYearDate.getUTCDay();
  const daysSinceStart = dayOfYear - 1;
  const weekOfYear = Math.floor((daysSinceStart + startDayOfWeek) / 7);

  const jan4 = new Date(Date.UTC(date.getUTCFullYear(), 0, 4));
  const jan4DayOfWeek = jan4.getUTCDay() || 7;
  const startOfISOWeek1 = new Date(jan4.getTime() - (jan4DayOfWeek - 1) * 24 * 60 * 60 * 1000);
  const daysSinceISOWeek1 = Math.floor(
    (date.getTime() - startOfISOWeek1.getTime()) / (24 * 60 * 60 * 1000)
  );
  let isoWeek = Math.floor(daysSinceISOWeek1 / 7) + 1;
  if (isoWeek < 1) isoWeek = 52;
  if (isoWeek > 52) isoWeek = 1;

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
    .replace(/%U/g, pad2(weekOfYear))
    .replace(/%V/g, pad2(isoWeek));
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
  const spec = args as { date: unknown; format?: unknown; onNull?: unknown };

  let format = '%Y-%m-%dT%H:%M:%S.%LZ';
  if (spec.format !== undefined) {
    const formatValue = evaluate(spec.format, doc, vars);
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

  const rawDate = evaluate(spec.date, doc, vars);

  if (rawDate === null || rawDate === undefined) {
    if (spec.onNull !== undefined) {
      const onNullValue = evaluate(spec.onNull, doc, vars);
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

  const startOfYear = new Date(Date.UTC(value.getUTCFullYear(), 0, 1));
  const startDayOfWeek = startOfYear.getUTCDay();
  const dayOfYear =
    Math.floor((value.getTime() - startOfYear.getTime()) / (24 * 60 * 60 * 1000)) + 1;
  return Math.floor((dayOfYear - 1 + startDayOfWeek) / 7);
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

  const jan4 = new Date(Date.UTC(value.getUTCFullYear(), 0, 4));
  const jan4DayOfWeek = jan4.getUTCDay() || 7;
  const startOfISOWeek1 = new Date(jan4.getTime() - (jan4DayOfWeek - 1) * 24 * 60 * 60 * 1000);
  const daysSinceISOWeek1 = Math.floor(
    (value.getTime() - startOfISOWeek1.getTime()) / (24 * 60 * 60 * 1000)
  );
  let isoWeek = Math.floor(daysSinceISOWeek1 / 7) + 1;

  if (isoWeek < 1) isoWeek = 52;
  if (isoWeek > 53) isoWeek = 1;

  return isoWeek;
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

  const jan4 = new Date(Date.UTC(value.getUTCFullYear(), 0, 4));
  const jan4DayOfWeek = jan4.getUTCDay() || 7;
  const startOfISOWeek1 = new Date(jan4.getTime() - (jan4DayOfWeek - 1) * 24 * 60 * 60 * 1000);

  if (value.getTime() < startOfISOWeek1.getTime()) {
    return value.getUTCFullYear() - 1;
  }

  // Check if we're in the last week of the year
  const nextJan4 = new Date(Date.UTC(value.getUTCFullYear() + 1, 0, 4));
  const nextJan4DayOfWeek = nextJan4.getUTCDay() || 7;
  const startOfNextISOWeek1 = new Date(
    nextJan4.getTime() - (nextJan4DayOfWeek - 1) * 24 * 60 * 60 * 1000
  );

  if (value.getTime() >= startOfNextISOWeek1.getTime()) {
    return value.getUTCFullYear() + 1;
  }

  return value.getUTCFullYear();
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
function checkTimeUnit(op: string, unit: unknown): string {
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
  const spec = args as { startDate: unknown; unit: unknown; amount: unknown };
  const startValue = evaluate(spec.startDate, doc, vars);
  const unitValue = evaluate(spec.unit, doc, vars);
  const amountValue = evaluate(spec.amount, doc, vars);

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
  const amount = amountValue * sign;
  const date = new Date(startDate.getTime());

  switch (unit) {
    case 'year':
      date.setUTCFullYear(date.getUTCFullYear() + amount);
      break;
    case 'quarter':
      date.setUTCMonth(date.getUTCMonth() + amount * 3);
      break;
    case 'month':
      date.setUTCMonth(date.getUTCMonth() + amount);
      break;
    case 'week':
      date.setUTCDate(date.getUTCDate() + amount * 7);
      break;
    case 'day':
      date.setUTCDate(date.getUTCDate() + amount);
      break;
    case 'hour':
      date.setUTCHours(date.getUTCHours() + amount);
      break;
    case 'minute':
      date.setUTCMinutes(date.getUTCMinutes() + amount);
      break;
    case 'second':
      date.setUTCSeconds(date.getUTCSeconds() + amount);
      break;
    case 'millisecond':
      date.setUTCMilliseconds(date.getUTCMilliseconds() + amount);
      break;
  }

  return date;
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
  const spec = args as {
    startDate: unknown;
    endDate: unknown;
    unit: unknown;
    startOfWeek?: unknown;
  };
  const startValue = evaluate(spec.startDate, doc, vars);
  const endValue = evaluate(spec.endDate, doc, vars);
  const unitValue = evaluate(spec.unit, doc, vars);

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
    const sowValue = evaluate(spec.startOfWeek, doc, vars);
    if (sowValue === null || sowValue === undefined) {
      return null;
    }
    if (typeof sowValue !== 'string') {
      throw new MongoServerError(
        `$dateDiff requires 'startOfWeek' to be a string, but got ${getBSONTypeName(sowValue)}`,
        5439015
      );
    }
    const day = parseDayOfWeek(sowValue);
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
  const spec = args as {
    year: unknown;
    month?: unknown;
    day?: unknown;
    hour?: unknown;
    minute?: unknown;
    second?: unknown;
    millisecond?: unknown;
    isoWeekYear?: unknown;
    isoWeek?: unknown;
    isoDayOfWeek?: unknown;
  };

  const iso = 'isoWeekYear' in spec;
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
  const specRecord = spec as Record<string, unknown>;
  for (const name of [...names, 'hour', 'minute', 'second', 'millisecond']) {
    if (specRecord[name] === undefined && name in defaults) {
      parts[name] = defaults[name];
      continue;
    }
    const value = evaluate(specRecord[name], doc, vars);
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
  const spec = args as { date: unknown; iso8601?: boolean };
  const dateValue = toDateOrNull(evaluate(spec.date, doc, vars));

  if (dateValue === null) {
    return null;
  }

  if (spec.iso8601) {
    const day = dateValue.getUTCDay();
    const isoDayOfWeek = day === 0 ? 7 : day;

    // Calculate ISO week
    const jan4 = new Date(Date.UTC(dateValue.getUTCFullYear(), 0, 4));
    const jan4DayOfWeek = jan4.getUTCDay() || 7;
    const startOfISOWeek1 = new Date(jan4.getTime() - (jan4DayOfWeek - 1) * 24 * 60 * 60 * 1000);
    const daysSinceISOWeek1 = Math.floor(
      (dateValue.getTime() - startOfISOWeek1.getTime()) / (24 * 60 * 60 * 1000)
    );
    let isoWeek = Math.floor(daysSinceISOWeek1 / 7) + 1;
    let isoWeekYear = dateValue.getUTCFullYear();

    if (isoWeek < 1) {
      isoWeek = 52;
      isoWeekYear -= 1;
    }
    if (isoWeek > 52) {
      isoWeek = 1;
      isoWeekYear += 1;
    }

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
  const spec = args as {
    dateString: unknown;
    format?: string;
    onNull?: unknown;
    onError?: unknown;
  };
  const dateString = evaluate(spec.dateString, doc, vars);

  if (dateString === null || dateString === undefined) {
    if (spec.onNull !== undefined) {
      return evaluate(spec.onNull, doc, vars) as Date | null;
    }
    return null;
  }

  if (typeof dateString !== 'string') {
    if (spec.onError !== undefined) {
      return evaluate(spec.onError, doc, vars) as Date | null;
    }
    throw new MongoServerError(
      `$dateFromString requires that 'dateString' be a string, found: ${getBSONTypeName(dateString)} with value ${renderValue(dateString, true)}`,
      241
    );
  }

  // Try to parse ISO format by default
  const date = new Date(dateString);

  if (isNaN(date.getTime())) {
    if (spec.onError !== undefined) {
      return evaluate(spec.onError, doc, vars) as Date | null;
    }
    // The server appends timelib's parse diagnostics, which are not reproduced.
    throw new MongoServerError(`Error parsing date string '${dateString}'`, 241);
  }

  return date;
}
