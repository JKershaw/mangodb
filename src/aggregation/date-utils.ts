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

/** Midnight UTC of 1 January of `year` (`Date.UTC` would read 0-99 as 1900-1999). */
function startOfYearMs(year: number): number {
  const d = new Date(0);
  d.setUTCFullYear(year, 0, 1);
  return d.getTime();
}

/**
 * The server's `$week`: weeks start on Sunday and the days before the first Sunday of the year
 * are week 0, so the number is 0-53 (2023-01-01 is a Sunday and is week 1; 2024-01-01 is a
 * Monday, week 0 until 2024-01-07). The weekday of 1 January decides the first week boundary:
 * from the first Sunday, a new week every 7 days.
 */
export function weekOfYear(date: Date): number {
  const year = date.getUTCFullYear();
  const startOfYear = startOfYearMs(year);
  const dayOfYear = Math.floor((date.getTime() - startOfYear) / MS_PER_DAY); // 0-based
  const firstDayOfWeek = new Date(startOfYear).getUTCDay();
  // The first Sunday is day (7 - firstDayOfWeek) % 7; week n starts 7 * (n - 1) days after it.
  return Math.floor((dayOfYear + (firstDayOfWeek === 0 ? 7 : firstDayOfWeek)) / 7);
}

/**
 * The server's `$isoWeek` (1-53): weeks start on Monday and week 1 holds the year's first
 * Thursday, so a week belongs to the year of its Thursday. 1 January can be week 52 or 53 of the
 * previous year (2021-01-01 is 53) and 29-31 December can be week 1 (2008-12-29).
 */
export function isoWeekOfYear(date: Date): number {
  const thursday = isoThursdayMs(date);
  const year = new Date(thursday).getUTCFullYear();
  return Math.floor((thursday - startOfYearMs(year)) / MS_PER_DAY / 7) + 1;
}

/**
 * The server's `$isoWeekYear`: the year of the Thursday of the date's ISO week (2021-01-01 is in
 * ISO year 2020, 2008-12-29 in 2009). Pairs with `isoWeekOfYear`.
 */
export function isoWeekYearOf(date: Date): number {
  return new Date(isoThursdayMs(date)).getUTCFullYear();
}

/** Start of the UTC day of the Thursday in the date's ISO (Monday-first) week. */
function isoThursdayMs(date: Date): number {
  const dayStart = Math.floor(date.getTime() / MS_PER_DAY) * MS_PER_DAY;
  const isoDay = new Date(dayStart).getUTCDay() || 7; // Monday = 1
  return dayStart + (4 - isoDay) * MS_PER_DAY;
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
