/**
 * $dateDiff counts the unit boundaries crossed between two dates (MAN-79, finding-cb7caf0f).
 *
 * 2024-01-01T23:00Z to 2024-01-02T01:00Z is 1 day and 2 hours: a unit's boundary is the start of
 * the unit (UTC midnight, the top of the hour, the start of the week), not floor(elapsed / unit).
 * `startOfWeek` (default sunday; case-insensitive, full or three-letter name) moves the week.
 *
 * ROWS were generated once from mongod 8.2.4 (each pair and its reversal, one row each) and are
 * checked in; the file runs against MangoDB, and against mongod with MONGODB_URI. A row is
 * [startDate, endDate, unit, startOfWeek, expected]. Every unit has a straddling pair, a pair
 * inside one unit (0), a long span, and pairs around 1970 and 1900 (negative milliseconds floor,
 * they do not truncate towards zero). Week rows run with every start day.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

type Row = [
  start: string,
  end: string,
  unit: string,
  startOfWeek: string | undefined,
  expected: number,
];

const ROWS: Row[] = [
  ['2023-12-31T23:59:59.999Z', '2024-01-01T00:00:00.000Z', 'year', undefined, 1],
  ['2024-01-01T00:00:00.000Z', '2023-12-31T23:59:59.999Z', 'year', undefined, -1],
  ['2024-01-01T00:00:00.000Z', '2024-12-31T23:59:59.999Z', 'year', undefined, 0],
  ['2024-12-31T23:59:59.999Z', '2024-01-01T00:00:00.000Z', 'year', undefined, 0],
  ['2019-06-15T00:00:00.000Z', '2024-02-29T12:00:00.000Z', 'year', undefined, 5],
  ['2024-02-29T12:00:00.000Z', '2019-06-15T00:00:00.000Z', 'year', undefined, -5],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'year', undefined, 1],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'year', undefined, -1],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'year', undefined, 0],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'year', undefined, 0],
  ['2024-03-31T23:59:59.999Z', '2024-04-01T00:00:00.000Z', 'quarter', undefined, 1],
  ['2024-04-01T00:00:00.000Z', '2024-03-31T23:59:59.999Z', 'quarter', undefined, -1],
  ['2024-01-01T00:00:00.000Z', '2024-03-31T23:59:59.999Z', 'quarter', undefined, 0],
  ['2024-03-31T23:59:59.999Z', '2024-01-01T00:00:00.000Z', 'quarter', undefined, 0],
  ['2023-11-30T00:00:00.000Z', '2025-02-01T00:00:00.000Z', 'quarter', undefined, 5],
  ['2025-02-01T00:00:00.000Z', '2023-11-30T00:00:00.000Z', 'quarter', undefined, -5],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'quarter', undefined, 1],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'quarter', undefined, -1],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'quarter', undefined, 0],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'quarter', undefined, 0],
  ['2024-01-31T23:59:59.000Z', '2024-02-01T00:00:00.000Z', 'month', undefined, 1],
  ['2024-02-01T00:00:00.000Z', '2024-01-31T23:59:59.000Z', 'month', undefined, -1],
  ['2024-02-01T00:00:00.000Z', '2024-02-29T23:59:59.999Z', 'month', undefined, 0],
  ['2024-02-29T23:59:59.999Z', '2024-02-01T00:00:00.000Z', 'month', undefined, 0],
  ['2023-01-31T10:00:00.000Z', '2024-03-01T09:00:00.000Z', 'month', undefined, 14],
  ['2024-03-01T09:00:00.000Z', '2023-01-31T10:00:00.000Z', 'month', undefined, -14],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'month', undefined, 1],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'month', undefined, -1],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'month', undefined, 1],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'month', undefined, -1],
  ['2024-01-06T23:59:59.999Z', '2024-01-07T00:00:00.000Z', 'week', undefined, 1],
  ['2024-01-07T00:00:00.000Z', '2024-01-06T23:59:59.999Z', 'week', undefined, -1],
  ['2024-01-07T00:00:00.000Z', '2024-01-13T23:59:59.999Z', 'week', undefined, 0],
  ['2024-01-13T23:59:59.999Z', '2024-01-07T00:00:00.000Z', 'week', undefined, 0],
  ['2024-01-03T10:00:00.000Z', '2024-03-20T09:00:00.000Z', 'week', undefined, 11],
  ['2024-03-20T09:00:00.000Z', '2024-01-03T10:00:00.000Z', 'week', undefined, -11],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'week', undefined, 0],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'week', undefined, 0],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'week', undefined, 0],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'week', undefined, 0],
  ['2024-01-01T23:00:00.000Z', '2024-01-02T01:00:00.000Z', 'day', undefined, 1],
  ['2024-01-02T01:00:00.000Z', '2024-01-01T23:00:00.000Z', 'day', undefined, -1],
  ['2024-01-01T00:00:00.000Z', '2024-01-01T23:59:59.999Z', 'day', undefined, 0],
  ['2024-01-01T23:59:59.999Z', '2024-01-01T00:00:00.000Z', 'day', undefined, 0],
  ['2023-12-31T23:59:59.999Z', '2024-03-01T00:00:00.000Z', 'day', undefined, 61],
  ['2024-03-01T00:00:00.000Z', '2023-12-31T23:59:59.999Z', 'day', undefined, -61],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'day', undefined, 1],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'day', undefined, -1],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'day', undefined, 1],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'day', undefined, -1],
  ['2024-01-01T12:59:59.999Z', '2024-01-01T13:00:00.000Z', 'hour', undefined, 1],
  ['2024-01-01T13:00:00.000Z', '2024-01-01T12:59:59.999Z', 'hour', undefined, -1],
  ['2024-01-01T12:00:00.000Z', '2024-01-01T12:59:59.999Z', 'hour', undefined, 0],
  ['2024-01-01T12:59:59.999Z', '2024-01-01T12:00:00.000Z', 'hour', undefined, 0],
  ['2024-02-28T23:30:00.000Z', '2024-03-01T00:30:00.000Z', 'hour', undefined, 25],
  ['2024-03-01T00:30:00.000Z', '2024-02-28T23:30:00.000Z', 'hour', undefined, -25],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'hour', undefined, 1],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'hour', undefined, -1],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'hour', undefined, 2],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'hour', undefined, -2],
  ['2024-01-01T12:00:59.999Z', '2024-01-01T12:01:00.000Z', 'minute', undefined, 1],
  ['2024-01-01T12:01:00.000Z', '2024-01-01T12:00:59.999Z', 'minute', undefined, -1],
  ['2024-01-01T12:00:00.000Z', '2024-01-01T12:00:59.999Z', 'minute', undefined, 0],
  ['2024-01-01T12:00:59.999Z', '2024-01-01T12:00:00.000Z', 'minute', undefined, 0],
  ['2024-01-01T00:00:30.000Z', '2024-01-01T02:00:29.000Z', 'minute', undefined, 120],
  ['2024-01-01T02:00:29.000Z', '2024-01-01T00:00:30.000Z', 'minute', undefined, -120],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'minute', undefined, 1],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'minute', undefined, -1],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'minute', undefined, 120],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'minute', undefined, -120],
  ['2024-01-01T12:00:00.999Z', '2024-01-01T12:00:01.001Z', 'second', undefined, 1],
  ['2024-01-01T12:00:01.001Z', '2024-01-01T12:00:00.999Z', 'second', undefined, -1],
  ['2024-01-01T12:00:00.000Z', '2024-01-01T12:00:00.999Z', 'second', undefined, 0],
  ['2024-01-01T12:00:00.999Z', '2024-01-01T12:00:00.000Z', 'second', undefined, 0],
  ['2024-01-01T00:00:00.500Z', '2024-01-01T00:10:00.400Z', 'second', undefined, 600],
  ['2024-01-01T00:10:00.400Z', '2024-01-01T00:00:00.500Z', 'second', undefined, -600],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'second', undefined, 1],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'second', undefined, -1],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'second', undefined, 7200],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'second', undefined, -7200],
  ['2024-01-01T12:00:00.999Z', '2024-01-01T12:00:01.001Z', 'millisecond', undefined, 2],
  ['2024-01-01T12:00:01.001Z', '2024-01-01T12:00:00.999Z', 'millisecond', undefined, -2],
  ['2024-01-01T12:00:00.123Z', '2024-01-01T12:00:00.123Z', 'millisecond', undefined, 0],
  ['2024-01-01T12:00:00.123Z', '2024-01-01T12:00:00.123Z', 'millisecond', undefined, 0],
  ['2024-01-01T00:00:00.000Z', '2024-01-01T00:00:01.000Z', 'millisecond', undefined, 1000],
  ['2024-01-01T00:00:01.000Z', '2024-01-01T00:00:00.000Z', 'millisecond', undefined, -1000],
  ['1969-12-31T23:59:59.999Z', '1970-01-01T00:00:00.001Z', 'millisecond', undefined, 2],
  ['1970-01-01T00:00:00.001Z', '1969-12-31T23:59:59.999Z', 'millisecond', undefined, -2],
  ['1900-02-28T23:00:00.000Z', '1900-03-01T01:00:00.000Z', 'millisecond', undefined, 7200000],
  ['1900-03-01T01:00:00.000Z', '1900-02-28T23:00:00.000Z', 'millisecond', undefined, -7200000],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', undefined, 1],
  ['2024-01-07T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', undefined, -1],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', undefined, 0],
  ['2024-01-08T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', undefined, 0],
  ['2024-01-01T00:00:00.000Z', '2024-01-29T00:00:00.000Z', 'week', undefined, 4],
  ['2024-01-29T00:00:00.000Z', '2024-01-01T00:00:00.000Z', 'week', undefined, -4],
  ['2024-01-02T12:00:00.000Z', '2024-01-09T11:00:00.000Z', 'week', undefined, 1],
  ['2024-01-09T11:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', undefined, -1],
  ['2023-12-30T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', undefined, 1],
  ['2024-01-02T12:00:00.000Z', '2023-12-30T12:00:00.000Z', 'week', undefined, -1],
  ['2024-12-28T00:00:00.000Z', '2025-01-06T00:00:00.000Z', 'week', undefined, 2],
  ['2025-01-06T00:00:00.000Z', '2024-12-28T00:00:00.000Z', 'week', undefined, -2],
  ['1969-12-27T12:00:00.000Z', '1970-01-05T12:00:00.000Z', 'week', undefined, 2],
  ['1970-01-05T12:00:00.000Z', '1969-12-27T12:00:00.000Z', 'week', undefined, -2],
  ['1900-12-29T12:00:00.000Z', '1901-01-07T12:00:00.000Z', 'week', undefined, 2],
  ['1901-01-07T12:00:00.000Z', '1900-12-29T12:00:00.000Z', 'week', undefined, -2],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'sunday', 1],
  ['2024-01-07T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'sunday', -1],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'sunday', 0],
  ['2024-01-08T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'sunday', 0],
  ['2024-01-01T00:00:00.000Z', '2024-01-29T00:00:00.000Z', 'week', 'sunday', 4],
  ['2024-01-29T00:00:00.000Z', '2024-01-01T00:00:00.000Z', 'week', 'sunday', -4],
  ['2024-01-02T12:00:00.000Z', '2024-01-09T11:00:00.000Z', 'week', 'sunday', 1],
  ['2024-01-09T11:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'sunday', -1],
  ['2023-12-30T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'sunday', 1],
  ['2024-01-02T12:00:00.000Z', '2023-12-30T12:00:00.000Z', 'week', 'sunday', -1],
  ['2024-12-28T00:00:00.000Z', '2025-01-06T00:00:00.000Z', 'week', 'sunday', 2],
  ['2025-01-06T00:00:00.000Z', '2024-12-28T00:00:00.000Z', 'week', 'sunday', -2],
  ['1969-12-27T12:00:00.000Z', '1970-01-05T12:00:00.000Z', 'week', 'sunday', 2],
  ['1970-01-05T12:00:00.000Z', '1969-12-27T12:00:00.000Z', 'week', 'sunday', -2],
  ['1900-12-29T12:00:00.000Z', '1901-01-07T12:00:00.000Z', 'week', 'sunday', 2],
  ['1901-01-07T12:00:00.000Z', '1900-12-29T12:00:00.000Z', 'week', 'sunday', -2],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'monday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'monday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'monday', 1],
  ['2024-01-08T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'monday', -1],
  ['2024-01-01T00:00:00.000Z', '2024-01-29T00:00:00.000Z', 'week', 'monday', 4],
  ['2024-01-29T00:00:00.000Z', '2024-01-01T00:00:00.000Z', 'week', 'monday', -4],
  ['2024-01-02T12:00:00.000Z', '2024-01-09T11:00:00.000Z', 'week', 'monday', 1],
  ['2024-01-09T11:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'monday', -1],
  ['2023-12-30T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'monday', 1],
  ['2024-01-02T12:00:00.000Z', '2023-12-30T12:00:00.000Z', 'week', 'monday', -1],
  ['2024-12-28T00:00:00.000Z', '2025-01-06T00:00:00.000Z', 'week', 'monday', 2],
  ['2025-01-06T00:00:00.000Z', '2024-12-28T00:00:00.000Z', 'week', 'monday', -2],
  ['1969-12-27T12:00:00.000Z', '1970-01-05T12:00:00.000Z', 'week', 'monday', 2],
  ['1970-01-05T12:00:00.000Z', '1969-12-27T12:00:00.000Z', 'week', 'monday', -2],
  ['1900-12-29T12:00:00.000Z', '1901-01-07T12:00:00.000Z', 'week', 'monday', 2],
  ['1901-01-07T12:00:00.000Z', '1900-12-29T12:00:00.000Z', 'week', 'monday', -2],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-08T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-01T00:00:00.000Z', '2024-01-29T00:00:00.000Z', 'week', 'tuesday', 4],
  ['2024-01-29T00:00:00.000Z', '2024-01-01T00:00:00.000Z', 'week', 'tuesday', -4],
  ['2024-01-02T12:00:00.000Z', '2024-01-09T11:00:00.000Z', 'week', 'tuesday', 1],
  ['2024-01-09T11:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'tuesday', -1],
  ['2023-12-30T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'tuesday', 1],
  ['2024-01-02T12:00:00.000Z', '2023-12-30T12:00:00.000Z', 'week', 'tuesday', -1],
  ['2024-12-28T00:00:00.000Z', '2025-01-06T00:00:00.000Z', 'week', 'tuesday', 1],
  ['2025-01-06T00:00:00.000Z', '2024-12-28T00:00:00.000Z', 'week', 'tuesday', -1],
  ['1969-12-27T12:00:00.000Z', '1970-01-05T12:00:00.000Z', 'week', 'tuesday', 1],
  ['1970-01-05T12:00:00.000Z', '1969-12-27T12:00:00.000Z', 'week', 'tuesday', -1],
  ['1900-12-29T12:00:00.000Z', '1901-01-07T12:00:00.000Z', 'week', 'tuesday', 1],
  ['1901-01-07T12:00:00.000Z', '1900-12-29T12:00:00.000Z', 'week', 'tuesday', -1],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-08T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-01T00:00:00.000Z', '2024-01-29T00:00:00.000Z', 'week', 'wednesday', 4],
  ['2024-01-29T00:00:00.000Z', '2024-01-01T00:00:00.000Z', 'week', 'wednesday', -4],
  ['2024-01-02T12:00:00.000Z', '2024-01-09T11:00:00.000Z', 'week', 'wednesday', 1],
  ['2024-01-09T11:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'wednesday', -1],
  ['2023-12-30T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-02T12:00:00.000Z', '2023-12-30T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-12-28T00:00:00.000Z', '2025-01-06T00:00:00.000Z', 'week', 'wednesday', 1],
  ['2025-01-06T00:00:00.000Z', '2024-12-28T00:00:00.000Z', 'week', 'wednesday', -1],
  ['1969-12-27T12:00:00.000Z', '1970-01-05T12:00:00.000Z', 'week', 'wednesday', 1],
  ['1970-01-05T12:00:00.000Z', '1969-12-27T12:00:00.000Z', 'week', 'wednesday', -1],
  ['1900-12-29T12:00:00.000Z', '1901-01-07T12:00:00.000Z', 'week', 'wednesday', 1],
  ['1901-01-07T12:00:00.000Z', '1900-12-29T12:00:00.000Z', 'week', 'wednesday', -1],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-08T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-01T00:00:00.000Z', '2024-01-29T00:00:00.000Z', 'week', 'thursday', 4],
  ['2024-01-29T00:00:00.000Z', '2024-01-01T00:00:00.000Z', 'week', 'thursday', -4],
  ['2024-01-02T12:00:00.000Z', '2024-01-09T11:00:00.000Z', 'week', 'thursday', 1],
  ['2024-01-09T11:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'thursday', -1],
  ['2023-12-30T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-02T12:00:00.000Z', '2023-12-30T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-12-28T00:00:00.000Z', '2025-01-06T00:00:00.000Z', 'week', 'thursday', 1],
  ['2025-01-06T00:00:00.000Z', '2024-12-28T00:00:00.000Z', 'week', 'thursday', -1],
  ['1969-12-27T12:00:00.000Z', '1970-01-05T12:00:00.000Z', 'week', 'thursday', 1],
  ['1970-01-05T12:00:00.000Z', '1969-12-27T12:00:00.000Z', 'week', 'thursday', -1],
  ['1900-12-29T12:00:00.000Z', '1901-01-07T12:00:00.000Z', 'week', 'thursday', 1],
  ['1901-01-07T12:00:00.000Z', '1900-12-29T12:00:00.000Z', 'week', 'thursday', -1],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-08T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-01T00:00:00.000Z', '2024-01-29T00:00:00.000Z', 'week', 'friday', 4],
  ['2024-01-29T00:00:00.000Z', '2024-01-01T00:00:00.000Z', 'week', 'friday', -4],
  ['2024-01-02T12:00:00.000Z', '2024-01-09T11:00:00.000Z', 'week', 'friday', 1],
  ['2024-01-09T11:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'friday', -1],
  ['2023-12-30T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-02T12:00:00.000Z', '2023-12-30T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-12-28T00:00:00.000Z', '2025-01-06T00:00:00.000Z', 'week', 'friday', 1],
  ['2025-01-06T00:00:00.000Z', '2024-12-28T00:00:00.000Z', 'week', 'friday', -1],
  ['1969-12-27T12:00:00.000Z', '1970-01-05T12:00:00.000Z', 'week', 'friday', 1],
  ['1970-01-05T12:00:00.000Z', '1969-12-27T12:00:00.000Z', 'week', 'friday', -1],
  ['1900-12-29T12:00:00.000Z', '1901-01-07T12:00:00.000Z', 'week', 'friday', 1],
  ['1901-01-07T12:00:00.000Z', '1900-12-29T12:00:00.000Z', 'week', 'friday', -1],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-08T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-01T00:00:00.000Z', '2024-01-29T00:00:00.000Z', 'week', 'saturday', 4],
  ['2024-01-29T00:00:00.000Z', '2024-01-01T00:00:00.000Z', 'week', 'saturday', -4],
  ['2024-01-02T12:00:00.000Z', '2024-01-09T11:00:00.000Z', 'week', 'saturday', 1],
  ['2024-01-09T11:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'saturday', -1],
  ['2023-12-30T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-02T12:00:00.000Z', '2023-12-30T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-12-28T00:00:00.000Z', '2025-01-06T00:00:00.000Z', 'week', 'saturday', 1],
  ['2025-01-06T00:00:00.000Z', '2024-12-28T00:00:00.000Z', 'week', 'saturday', -1],
  ['1969-12-27T12:00:00.000Z', '1970-01-05T12:00:00.000Z', 'week', 'saturday', 1],
  ['1970-01-05T12:00:00.000Z', '1969-12-27T12:00:00.000Z', 'week', 'saturday', -1],
  ['1900-12-29T12:00:00.000Z', '1901-01-07T12:00:00.000Z', 'week', 'saturday', 1],
  ['1901-01-07T12:00:00.000Z', '1900-12-29T12:00:00.000Z', 'week', 'saturday', -1],
  ['2024-01-01T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'sunday', 0],
  ['2024-01-02T12:00:00.000Z', '2024-01-03T12:00:00.000Z', 'week', 'sunday', 0],
  ['2024-01-03T12:00:00.000Z', '2024-01-04T12:00:00.000Z', 'week', 'sunday', 0],
  ['2024-01-04T12:00:00.000Z', '2024-01-05T12:00:00.000Z', 'week', 'sunday', 0],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'sunday', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'sunday', 1],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'sunday', 0],
  ['2024-01-01T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'monday', 0],
  ['2024-01-02T12:00:00.000Z', '2024-01-03T12:00:00.000Z', 'week', 'monday', 0],
  ['2024-01-03T12:00:00.000Z', '2024-01-04T12:00:00.000Z', 'week', 'monday', 0],
  ['2024-01-04T12:00:00.000Z', '2024-01-05T12:00:00.000Z', 'week', 'monday', 0],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'monday', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'monday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'monday', 1],
  ['2024-01-01T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'tuesday', 1],
  ['2024-01-02T12:00:00.000Z', '2024-01-03T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-03T12:00:00.000Z', '2024-01-04T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-04T12:00:00.000Z', '2024-01-05T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'tuesday', 0],
  ['2024-01-01T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-02T12:00:00.000Z', '2024-01-03T12:00:00.000Z', 'week', 'wednesday', 1],
  ['2024-01-03T12:00:00.000Z', '2024-01-04T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-04T12:00:00.000Z', '2024-01-05T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'wednesday', 0],
  ['2024-01-01T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-02T12:00:00.000Z', '2024-01-03T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-03T12:00:00.000Z', '2024-01-04T12:00:00.000Z', 'week', 'thursday', 1],
  ['2024-01-04T12:00:00.000Z', '2024-01-05T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'thursday', 0],
  ['2024-01-01T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-02T12:00:00.000Z', '2024-01-03T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-03T12:00:00.000Z', '2024-01-04T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-04T12:00:00.000Z', '2024-01-05T12:00:00.000Z', 'week', 'friday', 1],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'friday', 0],
  ['2024-01-01T12:00:00.000Z', '2024-01-02T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-02T12:00:00.000Z', '2024-01-03T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-03T12:00:00.000Z', '2024-01-04T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-04T12:00:00.000Z', '2024-01-05T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'saturday', 1],
  ['2024-01-06T12:00:00.000Z', '2024-01-07T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-07T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'saturday', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'Monday', 1],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'Monday', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'MONDAY', 1],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'MONDAY', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'mon', 1],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'mon', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'Mon', 1],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'Mon', 0],
  ['2024-01-06T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'sat', 0],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'sat', 1],
  ['2024-01-06T12:00:00.000Z', '2024-01-08T12:00:00.000Z', 'week', 'SUN', 1],
  ['2024-01-05T12:00:00.000Z', '2024-01-06T12:00:00.000Z', 'week', 'SUN', 0],
  ['2024-01-01T23:00:00.000Z', '2024-01-02T01:00:00.000Z', 'day', 'monday', 1],
  ['2024-01-01T23:00:00.000Z', '2024-01-02T01:00:00.000Z', 'month', 'monday', 0],
];

const UNITS = [
  'year',
  'quarter',
  'month',
  'week',
  'day',
  'hour',
  'minute',
  'second',
  'millisecond',
];

describe(`$dateDiff counts boundaries (${getTestModeName()})`, () => {
  let client: TestClient;
  let cleanup: () => Promise<void>;
  let dbName: string;

  before(async () => {
    const result = await createTestClient();
    client = result.client;
    cleanup = result.cleanup;
    dbName = result.dbName;
    await client.connect();
  });

  after(async () => {
    await cleanup();
  });

  /** Run one $dateDiff over two stored dates (field paths, so no constant folding). */
  const diff = async (
    start: string,
    end: string,
    unit: string,
    startOfWeek?: string
  ): Promise<unknown> => {
    const coll = client.db(dbName).collection('diff');
    await coll.deleteMany({});
    await coll.insertOne({ _id: 1, s: new Date(start), e: new Date(end) });
    const spec: Record<string, unknown> = { startDate: '$s', endDate: '$e', unit };
    if (startOfWeek !== undefined) spec.startOfWeek = startOfWeek;
    const out = await coll.aggregate([{ $project: { _id: 0, r: { $dateDiff: spec } } }]).toArray();
    return out[0].r;
  };

  for (const unit of UNITS) {
    describe(unit, () => {
      for (const [start, end, u, sow, expected] of ROWS.filter((r) => r[2] === unit)) {
        const withSow = sow === undefined ? '' : ` startOfWeek ${sow}`;
        it(`${start} to ${end}${withSow} is ${expected}`, async () => {
          assert.strictEqual(await diff(start, end, u, sow), expected);
        });
      }
    });
  }

  it('the table has a +1 and a -1 straddling row for every unit', () => {
    for (const unit of UNITS.slice(0, 8)) {
      const rows = ROWS.filter((r) => r[2] === unit && r[3] === undefined);
      assert.ok(
        rows.some((r) => r[4] === 1),
        `${unit}: a +1 row`
      );
      assert.ok(
        rows.some((r) => r[4] === -1),
        `${unit}: a -1 row`
      );
    }
  });

  describe('startOfWeek', () => {
    it('only the week unit reads it (a day difference ignores any value)', async () => {
      assert.strictEqual(
        await diff('2024-01-01T23:00:00Z', '2024-01-02T01:00:00Z', 'day', 'monday'),
        1
      );
    });

    it('a null startOfWeek makes a week difference null and leaves a day difference alone', async () => {
      const coll = client.db(dbName).collection('diff_null_sow');
      await coll.insertOne({
        _id: 1,
        s: new Date('2024-01-06T12:00:00Z'),
        e: new Date('2024-01-07T12:00:00Z'),
        sow: null,
      });
      const spec = { startDate: '$s', endDate: '$e', startOfWeek: '$sow' };
      const out = await coll
        .aggregate([
          {
            $project: {
              _id: 0,
              week: { $dateDiff: { ...spec, unit: 'week' } },
              day: { $dateDiff: { ...spec, unit: 'day' } },
            },
          },
        ])
        .toArray();
      assert.deepStrictEqual(out, [{ week: null, day: 1 }]);
    });
  });

  // The server accepts a Date written into the expression itself. MangoDB's evaluator passes a
  // Date through, so these rows pass at HEAD: they pin it. The values are chosen so that elapsed
  // time and boundaries agree (hours, minutes, whole days); the rows after them need the rule.
  describe('literal Date arguments', () => {
    const start = new Date('2024-01-01T00:00:00Z');
    const end = new Date('2024-01-03T02:00:00Z');

    const literal = async (spec: Record<string, unknown>): Promise<unknown> => {
      const coll = client.db(dbName).collection('diff_literal');
      await coll.deleteMany({});
      await coll.insertOne({ _id: 1, s: start, e: end });
      const out = await coll
        .aggregate([{ $project: { _id: 0, r: { $dateDiff: spec } } }])
        .toArray();
      return out[0].r;
    };

    it('literal startDate and endDate, and reversed', async () => {
      assert.strictEqual(await literal({ startDate: start, endDate: end, unit: 'day' }), 2);
      assert.strictEqual(await literal({ startDate: start, endDate: end, unit: 'hour' }), 50);
      assert.strictEqual(await literal({ startDate: end, endDate: start, unit: 'hour' }), -50);
    });

    it('a literal Date beside a field path', async () => {
      assert.strictEqual(await literal({ startDate: start, endDate: '$e', unit: 'minute' }), 3000);
      assert.strictEqual(await literal({ startDate: '$s', endDate: end, unit: 'minute' }), 3000);
    });

    it('literal Dates under the boundary rule (day and week with startOfWeek)', async () => {
      const late = new Date('2024-01-01T23:00:00Z');
      const early = new Date('2024-01-02T01:00:00Z');
      assert.strictEqual(await literal({ startDate: late, endDate: early, unit: 'day' }), 1);
      const sat = new Date('2024-01-06T12:00:00Z');
      const sun = new Date('2024-01-07T12:00:00Z');
      assert.strictEqual(await literal({ startDate: sat, endDate: sun, unit: 'week' }), 1);
      assert.strictEqual(
        await literal({ startDate: sat, endDate: sun, unit: 'week', startOfWeek: 'monday' }),
        0
      );
    });
  });
});
