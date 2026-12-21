/**
 * The one string-to-date parser: `$toDate`, `$convert {to: 'date'}` and `$dateFromString` (with no
 * `format`) all call `parseDateString`. `new Date(string)` was used before; V8 and the server
 * disagree both ways ('12' is 2001-12-01 in V8 and an error on the server, '20240102' and
 * '2024-W01' are dates on the server and NaN in V8).
 *
 * The server hands the string to timelib, PHP's free-form date parser, and refuses a string that
 * has no complete date. This is a hand-written subset of that grammar, built from a corpus of
 * strings run through mongod 8.2.4 (`test/integration/aggregation/string-to-date.test.ts` holds it,
 * with the server's answer). The three entry points give the same answer for every string probed
 * (the error text and code included), so there is one parser and no per-operator switch.
 *
 * A string is: [weekday] date [time] [zone] [weekday], or [time] [zone] date, with spaces, tabs or
 * newlines around and between the parts.
 *
 * DATES
 *   2024-01-02  2024-1-2  24-01-02 (two-digit year: 70-99 is 19xx, 00-69 is 20xx; one to four
 *               digits, three or four are literal)  +2024-01-02  -0001-01-01
 *   20240102                        2024-01  2024-5 (the first of the month)
 *   2024-W01  2024-W01-3  2024W013  (ISO week, day 0-7, 0 is the Sunday before; week 01-53)
 *   2024-001  2024001               (only 001-031 are read, as the day of January)
 *   2024/01/02  1/2/2024 (month first)  1/2/24
 *   31-12-2024  31.12.2024  2.1.2024 (day first, four-digit year)
 *   Jan 5 2024  Jan 5, 2024  Jan-05-2024  5 Jan 2024  5th January 2024  5-Jan-2024  2024-Jan-05
 *   Jan 2024  2024 Jan (the first of the month)  Jan 5 03:04:05 2024 (ctime)
 *   month names: full or three letters, any case, 'sept', an optional '.'
 *   @1700000000  @1700000000.5  (seconds since 1970, fraction truncated to milliseconds)
 * TIME (after the date, or before it)
 *   03:04  03:04:05  03:04:05.123 (any number of fraction digits, cut to milliseconds, a bare '.'
 *   is fine, ',' is not)  T03 (hour alone needs the T)  030405 (after a T or compact date)
 *   3pm  3:04 PM  12 am  3:04:05 p.m. (hour 1-12, no fraction)  separator T, t or spaces
 *   hour 0-23, minute 0-59, second 0-59 (24:00:00 and :60 are refused)
 * ZONE (applied, the result is UTC)
 *   Z  UTC  GMT  +01:00  +0100  +01  +1  +1:30  -0530 (hours up to 24, minutes up to 59)
 *   GMT+1 (upper case GMT only)  EST EDT CST CDT MST MDT PST PDT CET CEST BST JST (any case)
 * WEEKDAY: Mon / Monday before or after the date. A weekday that is not the date's moves the date
 *   forward to the next such day ('Mon, 05 Jan 2024', a Friday, is Jan 8), as on the server.
 * A calendar date that does not exist (Feb 30, month 13) is refused, as is anything else.
 *
 * NOT READ (the server accepts these; here they are a parse failure, a stricter answer): the
 * military zone letters ('2024-01-02x' is 11:00Z, a bare 'T' is 07:00Z), other zone names and
 * 'UTC+1', relative words ('tomorrow', '+1 week'), 'THHMM' (the server reads '0304' as 03:03:50),
 * ordinal days above 031, years of five digits and more, '@' timestamps beyond the date range
 * (the server raises 159 there), and the timelib quirks around them. Add a corpus row for any
 * string that matters and make this match it.
 */

const MONTH_NAMES =
  'january|february|march|april|may|june|july|august|september|october|november|december|' +
  'jan|feb|mar|apr|jun|jul|aug|sept|sep|oct|nov|dec';
const MONTHS = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'];
const WEEKDAY_NAMES =
  'sunday|monday|tuesday|wednesday|thursday|friday|saturday|sun|mon|tue|wed|thu|fri|sat';
const WEEKDAYS = ['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'];

/** Offsets, in minutes east of UTC, of the zone abbreviations that are read. */
const ZONE_ABBREVIATIONS: Record<string, number> = {
  z: 0,
  utc: 0,
  gmt: 0,
  est: -5 * 60,
  edt: -4 * 60,
  cst: -6 * 60,
  cdt: -5 * 60,
  mst: -7 * 60,
  mdt: -6 * 60,
  pst: -8 * 60,
  pdt: -7 * 60,
  cet: 60,
  cest: 2 * 60,
  bst: 60,
  jst: 9 * 60,
};

const MONTH = `(${MONTH_NAMES})\\.?(?![a-z])`;
const WEEKDAY = `(${WEEKDAY_NAMES})(?![a-z])`;
const DAY_SUFFIX = '(?:st|nd|rd|th)?';

const MS_PER_DAY = 24 * 60 * 60 * 1000;

interface Ymd {
  year: number;
  month: number;
  day: number;
  /** Days to add after the date is built (an ISO week date or a weekday that disagrees). */
  length: number;
}

interface Clock {
  hour: number;
  minute: number;
  second: number;
  millisecond: number;
  length: number;
}

/** The year as written: one or two digits take the 70/69 pivot, three or four are literal. */
function yearFrom(digits: string): number {
  const n = Number(digits);
  if (digits.length > 2) return n;
  return n < 70 ? 2000 + n : 1900 + n;
}

function monthNumber(name: string): number {
  return MONTHS.indexOf(name.toLowerCase().slice(0, 3)) + 1;
}

function isLeap(year: number): boolean {
  return (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
}

function daysInMonth(year: number, month: number): number {
  if (month === 2) return isLeap(year) ? 29 : 28;
  return [4, 6, 9, 11].includes(month) ? 30 : 31;
}

/** Midnight UTC of a calendar date (`Date.UTC` would read years 0-99 as 1900-1999). */
function dayStart(year: number, month: number, day: number): number {
  const d = new Date(0);
  d.setUTCFullYear(year, month - 1, day);
  return d.getTime();
}

/** The date at the start of `s` and how many characters it took, or null. */
function matchDate(s: string): Ymd | null {
  let m: RegExpExecArray | null;

  // ISO week date: 2024-W01, 2024-W01-3, 2024W013
  if ((m = /^(\d{4})-?w(\d{2})(?:-?([0-7]))?(?!\d)/i.exec(s))) {
    const week = Number(m[2]);
    if (week < 1 || week > 53) return null;
    const year = Number(m[1]);
    const jan4 = new Date(dayStart(year, 1, 4));
    const mondayOfWeek1 = jan4.getTime() - ((jan4.getUTCDay() + 6) % 7) * MS_PER_DAY;
    const isoDay = m[3] === undefined ? 1 : Number(m[3]);
    const date = new Date(mondayOfWeek1 + ((week - 1) * 7 + isoDay - 1) * MS_PER_DAY);
    return {
      year: date.getUTCFullYear(),
      month: date.getUTCMonth() + 1,
      day: date.getUTCDate(),
      length: m[0].length,
    };
  }
  // 20240102
  if ((m = /^(\d{4})(\d{2})(\d{2})(?!\d)/.exec(s))) {
    return { year: Number(m[1]), month: Number(m[2]), day: Number(m[3]), length: m[0].length };
  }
  // 2024001 and 2024-001: only 001-031 are read, as the day of January
  if ((m = /^(\d{4})-?(0[0-3]\d)(?![\d-])/.exec(s))) {
    return { year: Number(m[1]), month: 1, day: Number(m[2]), length: m[0].length };
  }
  // 31-12-2024, 31.12.2024 (day first, four-digit year)
  if ((m = /^(\d{1,2})[-.](\d{1,2})[-.](\d{4})(?!\d)/.exec(s))) {
    return { year: Number(m[3]), month: Number(m[2]), day: Number(m[1]), length: m[0].length };
  }
  // 2024-01-02, 24-01-02, +2024-01-02, -0001-01-01
  if ((m = /^([+-]?)(\d{1,4})-(\d{1,2})-(\d{1,2})(?!\d)/.exec(s))) {
    if (m[1] !== '' && m[2].length !== 4) return null;
    const year = m[1] === '' ? yearFrom(m[2]) : Number(m[1] + m[2]);
    return { year, month: Number(m[3]), day: Number(m[4]), length: m[0].length };
  }
  // 2024-01, 2024-5
  if ((m = /^(\d{4})-(\d{1,2})(?![\d-])/.exec(s))) {
    return { year: Number(m[1]), month: Number(m[2]), day: 1, length: m[0].length };
  }
  // 2024/01/02
  if ((m = /^(\d{4})\/(\d{1,2})\/(\d{1,2})(?!\d)/.exec(s))) {
    return { year: Number(m[1]), month: Number(m[2]), day: Number(m[3]), length: m[0].length };
  }
  // 1/2/2024 (month first)
  if ((m = /^(\d{1,2})\/(\d{1,2})\/(\d{1,4})(?!\d)/.exec(s))) {
    return { year: yearFrom(m[3]), month: Number(m[1]), day: Number(m[2]), length: m[0].length };
  }
  // Jan 5 2024, Jan 5, 2024, Jan-05-2024, Jan 5th 24
  if (
    (m = new RegExp(
      `^${MONTH}[ \\t.-]*(\\d{1,2})(?!\\d)${DAY_SUFFIX}(?:[,.-][ \\t]*|[ \\t]+)(\\d{4}|\\d{2})(?!\\d)`,
      'i'
    ).exec(s))
  ) {
    return {
      year: yearFrom(m[3]),
      month: monthNumber(m[1]),
      day: Number(m[2]),
      length: m[0].length,
    };
  }
  // 5 Jan 2024, 5th January 2024, 5-Jan-2024, 05-Jan-24
  if (
    (m = new RegExp(
      `^(\\d{1,2})${DAY_SUFFIX}[ \\t.-]*${MONTH}[ \\t.,-]*(\\d{4}|\\d{2})(?!\\d)`,
      'i'
    ).exec(s))
  ) {
    return {
      year: yearFrom(m[3]),
      month: monthNumber(m[2]),
      day: Number(m[1]),
      length: m[0].length,
    };
  }
  // 2024-Jan-05
  if ((m = new RegExp(`^(\\d{4})-${MONTH}-(\\d{1,2})(?!\\d)`, 'i').exec(s))) {
    return {
      year: Number(m[1]),
      month: monthNumber(m[2]),
      day: Number(m[3]),
      length: m[0].length,
    };
  }
  // Jan 2024
  if ((m = new RegExp(`^${MONTH}[ \\t]+(\\d{4})(?!\\d)`, 'i').exec(s))) {
    return { year: Number(m[2]), month: monthNumber(m[1]), day: 1, length: m[0].length };
  }
  // 2024 Jan
  if ((m = new RegExp(`^(\\d{4})[ \\t]+${MONTH}`, 'i').exec(s))) {
    return { year: Number(m[1]), month: monthNumber(m[2]), day: 1, length: m[0].length };
  }
  return null;
}

/**
 * A time of day at the start of `s`. An hour alone needs the `T` (`afterT`) or a meridian; six
 * digits (hhmmss) need the `T` or `compact`.
 */
function matchTime(s: string, afterT: boolean, compact: boolean): Clock | null {
  const meridian = /^[ \t]*([ap])\.?m\.?(?![a-z])/i;
  let m: RegExpExecArray | null;
  if ((m = /^(\d{1,2}):(\d{1,2})(?::(\d{1,2})(?:\.(\d*))?)?(?![\d:.,])/.exec(s))) {
    let hour = Number(m[1]);
    const minute = Number(m[2]);
    const second = m[3] === undefined ? 0 : Number(m[3]);
    let length = m[0].length;
    const mer = meridian.exec(s.slice(length));
    if (mer) {
      if (m[4] !== undefined || hour < 1 || hour > 12) return null;
      hour = (hour % 12) + (mer[1].toLowerCase() === 'p' ? 12 : 0);
      length += mer[0].length;
    }
    if (hour > 23 || minute > 59 || second > 59) return null;
    const millisecond = m[4] ? Number(m[4].slice(0, 3).padEnd(3, '0')) : 0;
    return { hour, minute, second, millisecond, length };
  }
  // 3pm, 12 am
  if ((m = /^(\d{1,2})(?![\d:.,])/.exec(s))) {
    const mer = meridian.exec(s.slice(m[0].length));
    let hour = Number(m[1]);
    if (mer) {
      if (hour < 1 || hour > 12) return null;
      hour = (hour % 12) + (mer[1].toLowerCase() === 'p' ? 12 : 0);
      return { hour, minute: 0, second: 0, millisecond: 0, length: m[0].length + mer[0].length };
    }
    if (!afterT || hour > 23) return null;
    return { hour, minute: 0, second: 0, millisecond: 0, length: m[0].length };
  }
  if ((afterT || compact) && (m = /^(\d{2})(\d{2})(\d{2})(?!\d)/.exec(s))) {
    const [hour, minute, second] = [Number(m[1]), Number(m[2]), Number(m[3])];
    if (hour > 23 || minute > 59 || second > 59) return null;
    return { hour, minute, second, millisecond: 0, length: m[0].length };
  }
  return null;
}

/** An offset like +01:00, +0100, +01, +1, +1:30, +123 in minutes east, with its length. */
function matchOffset(s: string): { minutes: number; length: number } | null {
  const m = /^([+-])(?:(\d{1,2}):(\d{1,2})|(\d{2})(\d{2})|(\d)(\d{2})|(\d{1,2}))(?![\d:])/.exec(s);
  if (!m) return null;
  const hours = Number(m[2] ?? m[4] ?? m[6] ?? m[8]);
  const minutes = Number(m[3] ?? m[5] ?? m[7] ?? 0);
  if (hours > 24 || minutes > 59) return null;
  return { minutes: (m[1] === '-' ? -1 : 1) * (hours * 60 + minutes), length: m[0].length };
}

/** A zone at the start of `s`, in minutes east of UTC, with its length. */
function matchZone(s: string): { minutes: number; length: number } | null {
  const named = /^([a-z]+)(?![a-z])/i.exec(s);
  if (named) {
    const name = named[1].toLowerCase();
    if (!(name in ZONE_ABBREVIATIONS)) return null;
    let length = named[0].length;
    let minutes = ZONE_ABBREVIATIONS[name];
    if (named[1] === 'GMT') {
      const offset = matchOffset(s.slice(length));
      if (offset) {
        minutes = offset.minutes;
        length += offset.length;
      }
    }
    return { minutes, length };
  }
  return matchOffset(s);
}

/** What follows a date (or precedes it): optional time and zone, then optionally a weekday. */
interface Tail {
  clock?: Clock;
  zone?: number;
  weekday?: number;
}

/**
 * Read `[sep] time [zone]`, `[sep] zone` and a trailing weekday up to the end of `s`.
 * @param compact the date was written 20240102, so 'hhmmss' may follow a space
 */
function parseTail(s: string, compact: boolean): Tail | null {
  const tail: Tail = {};
  let rest = s;
  const sep = /^(?:[ \t]*t(?=[ \t]*\d)[ \t]*|,?[ \t]+)/i.exec(rest);
  let afterT = false;
  if (sep) {
    afterT = /t/i.test(sep[0]);
    rest = rest.slice(sep[0].length);
  }
  if (rest === '') return sep && afterT ? null : tail;
  const clock = matchTime(rest, afterT, compact);
  if (clock) {
    tail.clock = clock;
    rest = rest.slice(clock.length);
  } else if (afterT) {
    return null;
  }
  const spaced = /^[ \t]*/.exec(rest) as RegExpExecArray;
  const zone = matchZone(rest.slice(spaced[0].length));
  if (zone) {
    tail.zone = zone.minutes;
    rest = rest.slice(spaced[0].length + zone.length);
  }
  const trailing = new RegExp(`^[ \\t,]*${WEEKDAY}$`, 'i').exec(rest);
  if (trailing) {
    tail.weekday = WEEKDAYS.indexOf(trailing[1].toLowerCase().slice(0, 3));
    return tail;
  }
  return rest === '' ? tail : null;
}

function build(date: Ymd, tail: Tail, weekday: number | undefined): Date | null {
  const { year, month, day } = date;
  if (month < 1 || month > 12 || day < 1 || day > daysInMonth(year, month)) return null;
  let ms = dayStart(year, month, day);
  const wanted = tail.weekday ?? weekday;
  if (wanted !== undefined) {
    const current = new Date(ms).getUTCDay();
    ms += ((wanted - current + 7) % 7) * MS_PER_DAY;
  }
  const c = tail.clock;
  if (c) ms += ((c.hour * 60 + c.minute) * 60 + c.second) * 1000 + c.millisecond;
  if (tail.zone !== undefined) ms -= tail.zone * 60 * 1000;
  const result = new Date(ms);
  return isNaN(result.getTime()) ? null : result;
}

/**
 * Parse a date string as the server does; null when the server refuses it (or, for the forms
 * listed above as not read, when it would accept it).
 */
export function parseDateString(input: string): Date | null {
  let s = input.replace(/^[ \t\r\n]+|[ \t\r\n]+$/g, '');
  if (s === '') return null;

  // @1700000000, @1700000000.5
  const epoch = /^@(-?)(\d+)(?:\.(\d*))?$/.exec(s);
  if (epoch) {
    const seconds = Number(epoch[2]);
    const fraction = epoch[3] ? Number(epoch[3].slice(0, 3).padEnd(3, '0')) : 0;
    if (epoch[1] === '-' && fraction !== 0) return null;
    const result = new Date((epoch[1] === '-' ? -seconds : seconds) * 1000 + fraction);
    return isNaN(result.getTime()) ? null : result;
  }

  // A leading weekday: 'Fri, 05 Jan 2024', 'Monday 2024-01-05'
  let weekday: number | undefined;
  const lead = new RegExp(`^${WEEKDAY}[ \\t]*,?[ \\t]*`, 'i').exec(s);
  if (lead) {
    weekday = WEEKDAYS.indexOf(lead[1].toLowerCase().slice(0, 3));
    s = s.slice(lead[0].length);
  }

  // ctime: 'Jan 5 03:04:05 2024' is 'Jan 5 2024 03:04:05'
  s = s.replace(
    new RegExp(
      `^(${MONTH_NAMES})\\.?([ \\t]+\\d{1,2})([ \\t]+\\d{1,2}:\\d{2}(?::\\d{2})?)[ \\t]+(\\d{4})(?!\\d)`,
      'i'
    ),
    '$1$2 $4$3'
  );

  const date = matchDate(s);
  if (date) {
    const tail = parseTail(s.slice(date.length), /^\d{8}/.test(s));
    return tail ? build(date, tail, weekday) : null;
  }

  // Time first: '03:04:05 2024-01-02', 'T03:04 Jan 5 2024'
  const lead2 = /^t?[ \t]*/i.exec(s) as RegExpExecArray;
  const clock = matchTime(s.slice(lead2[0].length), /^t/i.test(s), false);
  if (!clock) return null;
  let rest = s.slice(lead2[0].length + clock.length);
  const spaced = /^[ \t]*/.exec(rest) as RegExpExecArray;
  const zone = matchZone(rest.slice(spaced[0].length));
  const tail: Tail = { clock };
  if (zone) {
    tail.zone = zone.minutes;
    rest = rest.slice(spaced[0].length + zone.length);
  }
  rest = rest.replace(/^[ \t]+/, '');
  const wd = new RegExp(`^${WEEKDAY}[ \\t]*,?[ \\t]*`, 'i').exec(rest);
  if (wd) {
    weekday = WEEKDAYS.indexOf(wd[1].toLowerCase().slice(0, 3));
    rest = rest.slice(wd[0].length);
  }
  const dateAfter = matchDate(rest);
  if (!dateAfter || dateAfter.length !== rest.length) return null;
  return build(dateAfter, tail, weekday);
}

/**
 * The server's text for a string it cannot read. When timelib finds no error but not a whole date
 * either ('2024', '3:04', 'today', 'Jan 5', '1/2'), the message says the date is incomplete;
 * otherwise it is 'Error parsing date string', to which the server adds timelib's per-character
 * diagnostics (not reproduced here).
 */
export function dateStringError(input: string): string {
  const s = input.trim();
  const incomplete =
    (input !== '' && s === '') ||
    /^[tT]?\d{1,2}[:.]\d{1,2}(?:[:.]\d{1,2})?(?:[ \t]*(?:z|utc|gmt|[+-]\d{1,2}(?::?\d{2})?))?$/i.test(
      s
    ) ||
    /^\d{4}$/.test(s) ||
    /^([01]\d|2[0-3])[0-5]\d([0-5]\d)$/.test(s) ||
    /^[+-]\d{1,4}$/.test(s) ||
    new RegExp(`^(today|now|tomorrow|yesterday|midnight|noon|${WEEKDAY_NAMES})$`, 'i').test(s) ||
    new RegExp(`^(${MONTH_NAMES})\\.?[ \\t]+\\d{1,2}${DAY_SUFFIX}$`, 'i').test(s) ||
    /^\d{1,2}\/\d{1,2}$/.test(s);
  return incomplete
    ? `an incomplete date/time string has been found, with elements missing: "${input}"`
    : `Error parsing date string '${input}'`;
}
