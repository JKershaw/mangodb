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

/**
 * Calculate the difference between two dates in the given unit.
 *
 * @param startDate - The start date
 * @param endDate - The end date
 * @param unit - The time unit
 * @returns The difference in the specified unit
 */
export function dateDiff(startDate: Date, endDate: Date, unit: TimeUnit): number {
  const diffMs = endDate.getTime() - startDate.getTime();

  switch (unit) {
    case 'year':
      return endDate.getUTCFullYear() - startDate.getUTCFullYear();
    case 'quarter': {
      const startQ = startDate.getUTCFullYear() * 4 + Math.floor(startDate.getUTCMonth() / 3);
      const endQ = endDate.getUTCFullYear() * 4 + Math.floor(endDate.getUTCMonth() / 3);
      return endQ - startQ;
    }
    case 'month':
      return (
        (endDate.getUTCFullYear() - startDate.getUTCFullYear()) * 12 +
        (endDate.getUTCMonth() - startDate.getUTCMonth())
      );
    case 'week':
      return Math.floor(diffMs / (7 * 24 * 60 * 60 * 1000));
    case 'day':
      return Math.floor(diffMs / (24 * 60 * 60 * 1000));
    case 'hour':
      return Math.floor(diffMs / (60 * 60 * 1000));
    case 'minute':
      return Math.floor(diffMs / (60 * 1000));
    case 'second':
      return Math.floor(diffMs / 1000);
    case 'millisecond':
      return diffMs;
    default:
      throw unknownTimeUnit(unit);
  }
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
