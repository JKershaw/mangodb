/**
 * Unit tests for date stepping utilities.
 */

import { describe, it } from 'node:test';
import assert from 'node:assert';
import {
  addDateStep,
  dateDiff,
  generateDateSequence,
  isValidTimeUnit,
  parseDayOfWeek,
} from '../../../src/aggregation/date-utils.ts';

describe('Date Utilities', () => {
  describe('addDateStep', () => {
    it('should add days to a date', () => {
      const date = new Date('2024-01-15T00:00:00Z');
      const result = addDateStep(date, 5, 'day');

      assert.strictEqual(result.toISOString(), '2024-01-20T00:00:00.000Z');
    });

    it('should subtract days when step is negative', () => {
      const date = new Date('2024-01-15T00:00:00Z');
      const result = addDateStep(date, -5, 'day');

      assert.strictEqual(result.toISOString(), '2024-01-10T00:00:00.000Z');
    });

    it('should add months with calendar awareness', () => {
      const date = new Date('2024-01-31T00:00:00Z');
      const result = addDateStep(date, 1, 'month');

      // January 31 + 1 month = February 29 (2024 is leap year): the day is clamped, not overflowed
      assert.strictEqual(result.toISOString(), '2024-02-29T00:00:00.000Z');
    });

    it('should add years correctly', () => {
      const date = new Date('2024-06-15T00:00:00Z');
      const result = addDateStep(date, 2, 'year');

      assert.strictEqual(result.toISOString(), '2026-06-15T00:00:00.000Z');
    });

    it('should handle leap year edge case', () => {
      // Feb 29 in leap year + 1 year
      const date = new Date('2024-02-29T00:00:00Z');
      const result = addDateStep(date, 1, 'year');

      // 2025 is not a leap year, so Feb 29 is clamped to Feb 28
      assert.strictEqual(result.toISOString(), '2025-02-28T00:00:00.000Z');
    });

    it('should add hours correctly', () => {
      const date = new Date('2024-01-15T10:00:00Z');
      const result = addDateStep(date, 14, 'hour');

      assert.strictEqual(result.toISOString(), '2024-01-16T00:00:00.000Z');
    });

    it('should add weeks correctly', () => {
      const date = new Date('2024-01-15T00:00:00Z');
      const result = addDateStep(date, 2, 'week');

      assert.strictEqual(result.toISOString(), '2024-01-29T00:00:00.000Z');
    });

    it('should add quarters correctly', () => {
      const date = new Date('2024-01-15T00:00:00Z');
      const result = addDateStep(date, 1, 'quarter');

      assert.strictEqual(result.toISOString(), '2024-04-15T00:00:00.000Z');
    });

    it('should not mutate original date', () => {
      const date = new Date('2024-01-15T00:00:00Z');
      const original = date.toISOString();
      addDateStep(date, 5, 'day');

      assert.strictEqual(date.toISOString(), original);
    });
  });

  describe('dateDiff', () => {
    it('should calculate difference in days', () => {
      const start = new Date('2024-01-15T00:00:00Z');
      const end = new Date('2024-01-20T00:00:00Z');

      assert.strictEqual(dateDiff(start, end, 'day'), 5);
    });

    it('should calculate difference in months', () => {
      const start = new Date('2024-01-15T00:00:00Z');
      const end = new Date('2024-04-15T00:00:00Z');

      assert.strictEqual(dateDiff(start, end, 'month'), 3);
    });

    it('should calculate difference in years', () => {
      const start = new Date('2022-01-15T00:00:00Z');
      const end = new Date('2024-01-15T00:00:00Z');

      assert.strictEqual(dateDiff(start, end, 'year'), 2);
    });

    it('should return negative for reversed dates', () => {
      const start = new Date('2024-01-20T00:00:00Z');
      const end = new Date('2024-01-15T00:00:00Z');

      assert.strictEqual(dateDiff(start, end, 'day'), -5);
    });
  });

  describe('dateDiff counts boundaries', () => {
    it('counts the day boundary, not elapsed time', () => {
      const late = new Date('2024-01-01T23:00:00Z');
      const early = new Date('2024-01-02T01:00:00Z');
      assert.strictEqual(dateDiff(late, early, 'day'), 1);
      assert.strictEqual(dateDiff(early, late, 'day'), -1);
      assert.strictEqual(dateDiff(late, early, 'hour'), 2);
    });

    it('floors before 1970 (a boundary between two negative times)', () => {
      const a = new Date('1969-12-31T23:59:59.999Z');
      const b = new Date('1970-01-01T00:00:00.001Z');
      assert.strictEqual(dateDiff(a, b, 'second'), 1);
      assert.strictEqual(dateDiff(a, b, 'day'), 1);
      assert.strictEqual(dateDiff(a, b, 'week'), 0); // 1970-01-04 is the first Sunday
    });

    it('weeks start on startOfWeek (Sunday = 0 by default)', () => {
      const sat = new Date('2024-01-06T12:00:00Z');
      const sun = new Date('2024-01-07T12:00:00Z');
      assert.strictEqual(dateDiff(sat, sun, 'week'), 1);
      assert.strictEqual(dateDiff(sat, sun, 'week', 1), 0);
      assert.strictEqual(dateDiff(sat, new Date('2024-01-08T12:00:00Z'), 'week', 1), 1);
    });
  });

  describe('parseDayOfWeek', () => {
    it('takes the full or three-letter name in any case, nothing else', () => {
      assert.strictEqual(parseDayOfWeek('sunday'), 0);
      assert.strictEqual(parseDayOfWeek('Mon'), 1);
      assert.strictEqual(parseDayOfWeek('SATURDAY'), 6);
      for (const bad of ['tues', 'thur', 'weds', '', 'someday', 'mo']) {
        assert.strictEqual(parseDayOfWeek(bad), undefined, bad);
      }
    });
  });

  describe('generateDateSequence', () => {
    it('should generate sequence of dates', () => {
      const start = new Date('2024-01-01T00:00:00Z');
      const end = new Date('2024-01-05T00:00:00Z');
      const result = generateDateSequence(start, end, 1, 'day');

      assert.strictEqual(result.length, 4);
      assert.strictEqual(result[0].toISOString(), '2024-01-01T00:00:00.000Z');
      assert.strictEqual(result[3].toISOString(), '2024-01-04T00:00:00.000Z');
    });

    it('should generate sequence with step > 1', () => {
      const start = new Date('2024-01-01T00:00:00Z');
      const end = new Date('2024-01-10T00:00:00Z');
      const result = generateDateSequence(start, end, 2, 'day');

      assert.strictEqual(result.length, 5);
      assert.strictEqual(result[0].toISOString(), '2024-01-01T00:00:00.000Z');
      assert.strictEqual(result[1].toISOString(), '2024-01-03T00:00:00.000Z');
    });

    it('should return empty array when start >= end', () => {
      const start = new Date('2024-01-10T00:00:00Z');
      const end = new Date('2024-01-05T00:00:00Z');
      const result = generateDateSequence(start, end, 1, 'day');

      assert.strictEqual(result.length, 0);
    });

    it('should generate hourly sequence', () => {
      const start = new Date('2024-01-01T00:00:00Z');
      const end = new Date('2024-01-01T04:00:00Z');
      const result = generateDateSequence(start, end, 1, 'hour');

      assert.strictEqual(result.length, 4);
    });
  });

  describe('isValidTimeUnit', () => {
    it('should return true for valid units', () => {
      assert.strictEqual(isValidTimeUnit('day'), true);
      assert.strictEqual(isValidTimeUnit('month'), true);
      assert.strictEqual(isValidTimeUnit('year'), true);
      assert.strictEqual(isValidTimeUnit('hour'), true);
      assert.strictEqual(isValidTimeUnit('minute'), true);
      assert.strictEqual(isValidTimeUnit('second'), true);
      assert.strictEqual(isValidTimeUnit('millisecond'), true);
      assert.strictEqual(isValidTimeUnit('week'), true);
      assert.strictEqual(isValidTimeUnit('quarter'), true);
    });

    it('should return false for invalid units', () => {
      assert.strictEqual(isValidTimeUnit('days'), false);
      assert.strictEqual(isValidTimeUnit('invalid'), false);
      assert.strictEqual(isValidTimeUnit(''), false);
    });
  });
});
