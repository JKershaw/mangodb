/**
 * Date utilities for aggregation stages.
 *
 * Used by $densify for stepping through date ranges, and can be used
 * by other stages that need date arithmetic without expression evaluation.
 */
import { MongoServerError } from '../errors.ts';

/** The server's error for a time unit it does not know (units are case-sensitive). */
function unknownTimeUnit(unit: string): MongoServerError {
  return new MongoServerError(`unknown time unit value: ${unit}`, 9);
}

/**
 * Valid time units for date operations.
 */
export type TimeUnit =
  | 'year'
  | 'quarter'
  | 'month'
  | 'week'
  | 'day'
  | 'hour'
  | 'minute'
  | 'second'
  | 'millisecond';

/**
 * Move a date by whole calendar months. The day of the month is clamped to the length of the
 * target month (Jan 31 + 1 month is Feb 29 in a leap year, Feb 29 + 1 year is Feb 28), as the
 * server does; the time of day is kept. Setting the month on the day itself would overflow into
 * the month after (Jan 31 + 1 month = Mar 2).
 */
function addMonths(date: Date, months: number): Date {
  const result = new Date(date.getTime());
  const day = result.getUTCDate();
  const total = result.getUTCFullYear() * 12 + result.getUTCMonth() + months;
  const year = Math.floor(total / 12);
  const month = total - year * 12;
  // `setUTCFullYear(y, m, 0)` is the last day of month m - 1, whatever the year (also 0-99).
  result.setUTCFullYear(year, month + 1, 0);
  const lastDay = result.getUTCDate();
  result.setUTCFullYear(year, month, Math.min(day, lastDay));
  return result;
}

/**
 * Add a step amount to a date by a given time unit.
 * Calendar-aware for year/quarter/month: the day of the month is clamped to the length of the
 * target month, so stepping from Jan 31 by month gives Feb 29, Mar 29, ... when each result is
 * stepped again (the server's drift). The other units are fixed lengths in UTC.
 *
 * This is the one date-step function: `$densify` and the date arithmetic operators use it.
 *
 * @param date - The starting date
 * @param step - The amount to add (can be negative)
 * @param unit - The time unit
 * @returns A new Date with the step added
 */
export function addDateStep(date: Date, step: number, unit: TimeUnit): Date {
  const result = new Date(date.getTime());

  switch (unit) {
    case 'year':
      return addMonths(date, step * 12);
    case 'quarter':
      return addMonths(date, step * 3);
    case 'month':
      return addMonths(date, step);
    case 'week':
      result.setUTCDate(result.getUTCDate() + step * 7);
      break;
    case 'day':
      result.setUTCDate(result.getUTCDate() + step);
      break;
    case 'hour':
      result.setUTCHours(result.getUTCHours() + step);
      break;
    case 'minute':
      result.setUTCMinutes(result.getUTCMinutes() + step);
      break;
    case 'second':
      result.setUTCSeconds(result.getUTCSeconds() + step);
      break;
    case 'millisecond':
      result.setUTCMilliseconds(result.getUTCMilliseconds() + step);
      break;
    default:
      throw unknownTimeUnit(unit);
  }

  return result;
}

const MS_PER_SECOND = 1000;
const MS_PER_MINUTE = 60 * MS_PER_SECOND;
const MS_PER_HOUR = 60 * MS_PER_MINUTE;
const MS_PER_DAY = 24 * MS_PER_HOUR;

/** 1970-01-01 was a Thursday; days are counted from Sunday = 0. */
const EPOCH_DAY_OF_WEEK = 4;

const DAYS_OF_WEEK = ['sunday', 'monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday'];

/**
 * The day of the week (Sunday = 0) a `startOfWeek` option names, or undefined. The server accepts
 * the full name or its three-letter form in any case ('Monday', 'mon', 'MON'), and nothing else
 * ('tues', 'thur' and '' are refused).
 */
export function parseDayOfWeek(name: string): number | undefined {
  const lower = name.toLowerCase();
  const index = DAYS_OF_WEEK.findIndex((day) => day === lower || day.slice(0, 3) === lower);
  return index === -1 ? undefined : index;
}

/**
 * Which period of `unit` the date falls in, counted on one line (the periods are consecutive
 * integers), so two dates differ by the number of unit boundaries between them. This is the one
 * boundary rule behind $dateDiff: a unit starts at the start of the unit (UTC midnight, the top
 * of the hour, the first day of the month, the start of the week), never `elapsed / length`.
 * Floors, never truncates, so dates before 1970 count the same way.
 *
 * @param startOfWeek - First day of a week for the `week` unit, Sunday = 0 (the default)
 */
function periodOf(date: Date, unit: TimeUnit, startOfWeek: number): number {
  const ms = date.getTime();
  switch (unit) {
    case 'year':
      return date.getUTCFullYear();
    case 'quarter':
      return date.getUTCFullYear() * 4 + Math.floor(date.getUTCMonth() / 3);
    case 'month':
      return date.getUTCFullYear() * 12 + date.getUTCMonth();
    case 'week':
      // Shift the day count so a week starts on a multiple of 7.
      return Math.floor((Math.floor(ms / MS_PER_DAY) + EPOCH_DAY_OF_WEEK - startOfWeek) / 7);
    case 'day':
      return Math.floor(ms / MS_PER_DAY);
    case 'hour':
      return Math.floor(ms / MS_PER_HOUR);
    case 'minute':
      return Math.floor(ms / MS_PER_MINUTE);
    case 'second':
      return Math.floor(ms / MS_PER_SECOND);
    case 'millisecond':
      return ms;
    default:
      throw unknownTimeUnit(unit);
  }
}

/**
 * The number of `unit` boundaries crossed going from `startDate` to `endDate` (negative when the
 * end is earlier), as `$dateDiff` counts them: 2024-01-01T23:00Z to 2024-01-02T01:00Z is 1 day
 * and 2 hours, 2024-01-31T23:59:59Z to 2024-02-01T00:00:00Z is 1 month.
 *
 * @param startOfWeek - First day of a week for `week`, Sunday = 0 (the default)
 */
export function dateDiff(startDate: Date, endDate: Date, unit: TimeUnit, startOfWeek = 0): number {
  return periodOf(endDate, unit, startOfWeek) - periodOf(startDate, unit, startOfWeek);
}

/**
 * Check if a string is a valid time unit. Units are case-sensitive, as on the
 * server ('Day' is rejected).
 */
export function isValidTimeUnit(unit: string): unit is TimeUnit {
  return [
    'year',
    'quarter',
    'month',
    'week',
    'day',
    'hour',
    'minute',
    'second',
    'millisecond',
  ].includes(unit);
}

/**
 * Validate a time unit string (units are case-sensitive).
 */
export function normalizeTimeUnit(unit: string): TimeUnit {
  if (!isValidTimeUnit(unit)) {
    throw unknownTimeUnit(unit);
  }
  return unit;
}

/**
 * Generate a sequence of dates from start to end with given step.
 *
 * @param start - Start date (inclusive)
 * @param end - End date (exclusive)
 * @param step - Step size
 * @param unit - Time unit for stepping
 * @returns Array of dates from start to just before end
 */
export function generateDateSequence(start: Date, end: Date, step: number, unit: TimeUnit): Date[] {
  const result: Date[] = [];
  let current = new Date(start.getTime());

  while (current.getTime() < end.getTime()) {
    result.push(new Date(current.getTime()));
    current = addDateStep(current, step, unit);
  }

  return result;
}
