/**
 * The one string-to-date parser: `$toDate`, `$convert {to: 'date'}` and `$dateFromString` (with no
 * `format`) all call `parseDateString`. `new Date(string)` answered before; V8 and the server
 * disagree both ways ('12' was 2001-12-01, the server's 241; '20240102', '2024-W01' and 'Jan 5
 * 2024 +1 day' are dates on the server and Invalid Date in V8).
 *
 * The server gives the string to timelib, PHP's free-form date scanner. This is that scanner, rule
 * for rule: at each position every rule is tried, the LONGEST match wins and the earlier rule wins
 * a tie, then the rule's handler updates one parse state (year/month/day, time, zone, relative
 * offsets). Spaces, tabs, commas, dots and newlines between tokens are skipped; a character no
 * rule matches is an error. What looks like a quirk is mostly this: '0304' after a date is the
 * rule `gnunocolon` (hour, minute), '10000-01-01' is that rule on '1000' and then `gnudateshort`
 * on '0-01-01' (year 2000), 'x' after a date is a military time zone, 'monday' after a time
 * clears the time (UNHAVE_TIME), 'Jan 5T' is refused because the separator class of `datenoyear`
 * is lower case only.
 *
 * The result is the state resolved in timelib's order: first/last day of, weekday, then the
 * relative years, months, days, hours, minutes and seconds added, then first/last day of again,
 * then business days (which share timelib's single 'special' slot with 'first monday of').
 *
 * Which of the server's two 241 texts a refused string gets is a rule, not a guess: a string the
 * scan or the validity checks reject (a second date, time or zone, a time or date out of range,
 * a word no rule knows) is "Error parsing date string '<s>'"; a string that scans and checks out
 * but leaves the year, month or day unset ('2024', '3pm', 'tomorrow', 'Jan 5', 'noon') is "an
 * incomplete date/time string has been found, with elements missing: "<s>"". Both texts are
 * produced; timelib's per-character diagnostics after the first one are not. '@' seconds beyond
 * 9223372036854, and a date beyond the server's 64-bit microsecond range (about +-292277 years),
 * are code 159 (Overflow casting from a lower-precision duration to a higher-precision duration),
 * which `onError` does not catch.
 *
 * Quirks of the server's arithmetic that are reproduced: 'hhmm' sets no microseconds, so the
 * answer is 9.999999 s early ('0304' is 03:03:50.000) until a word that resets the time
 * (tomorrow, monday, midnight, '@') has been read; the total in microseconds is cut to
 * milliseconds toward zero (a ceiling before 1970); '@s.fraction' assigns the fraction while
 * '@s' leaves an earlier '+1 msec'; 'ago' negates everything but the microseconds; a numeric
 * '+2 friday' keeps the time of day and 'next friday' resets it; a CLF date ('10/Oct/2000:13:55:36
 * -0700') does not mark its zone as read.
 *
 * The scanner covers: ISO dates (1-4 digit parts, +/- signs, 'YYYYMMDD', 'YYYY-MM', 'YYYY-DDD'
 * as timelib reads it, ISO weeks), slash, dotted and dashed numeric dates, every month-name form
 * (words, abbreviations, upper case roman numerals; also with a time right after), exif and CLF
 * dates, times (24 and 12 hour, 'T' forms, fractions, 'hhmm' and 'hhmmss' without colons), zones
 * (offsets including +hhmmss, 'GMT+1', the 144 abbreviations the server knows, military letters),
 * weekday names, 'tomorrow' 'yesterday' 'today' 'now' 'midnight' 'noon', '@seconds', 'back of
 * 7pm', and the relative forms: '+1 day', '2 weeks ago', 'next month', 'last friday', 'monday
 * next week', 'first day of next month', 'third friday of next month', '+3 weekdays', and the
 * ms/usec units.
 *
 * NOT READ: an instant outside what a JavaScript Date holds (+-8.64e15 ms, year 275760) but inside
 * the server's range. The server answers a date for '+275761-01-01' and '@8640000000001'; a
 * Date cannot hold it, so here it is the 241 parse failure. Named zones ('Europe/Paris') and zone
 * words outside the table ('CHAST') are refused by the server too and are not a gap.
 */
import { MongoServerError } from '../errors.ts';

/** Seconds east of UTC for the zone words the server knows (up to four letters, lower case). */
const ZONES: Record<string, number> = Object.fromEntries(
  (
    'a:3600,acdt:37800,acst:34200,addt:-7200,adt:-10800,aedt:39600,aest:36000,ahdt:-32400,' +
    'ahst:-36000,akdt:-28800,akst:-32400,amt:-13840,apt:-10800,ast:-14400,awdt:32400,awst:28800,' +
    'awt:-10800,b:7200,bdst:7200,bdt:-36000,bmt:-14309,bst:3600,c:10800,cast:34200,cat:7200,' +
    'cddt:-14400,cdt:-18000,cemt:10800,cest:7200,cet:3600,chst:36000,cmt:-15408,cpt:-18000,' +
    'cst:-21600,cwt:-18000,d:14400,dmt:-1521,e:18000,eat:10800,eddt:-10800,edt:-14400,' +
    'eest:10800,eet:7200,emt:-26248,ept:-14400,est:-18000,ewt:-14400,f:21600,ffmt:-14660,' +
    'fmt:-4056,g:25200,gdt:39600,gmt:0,gst:36000,h:28800,hdt:-34200,hkst:32400,hkt:28800,' +
    'hmt:-19776,hpt:-34200,hst:-36000,hwt:-34200,i:32400,iddt:14400,idt:10800,imt:25025,' +
    'ist:7200,jdt:36000,jmt:8440,jst:32400,k:36000,kdt:36000,kmt:5736,kst:30600,l:39600,' +
    'lst:9394,m:43200,mddt:-18000,mdst:16279,mdt:-21600,mest:7200,met:3600,mmt:9017,' +
    'mpt:-21600,msd:14400,msk:10800,mst:-25200,mwt:-21600,n:-3600,nddt:-5400,ndt:-9052,' +
    'npt:-9000,nst:-12600,nwt:-9000,nzdt:46800,nzmt:41400,nzst:43200,o:-7200,p:-10800,' +
    'pddt:-21600,pdt:-25200,pkst:21600,pkt:18000,plmt:25590,pmt:-13236,ppmt:-17340,' +
    'ppt:-25200,pst:-28800,pwt:-25200,q:-14400,qmt:-18840,r:-18000,rmt:5794,s:-21600,' +
    'sast:7200,sdmt:-16800,sjmt:-20173,smt:-13884,sst:-39600,t:-25200,tbmt:10751,tmt:12344,' +
    'u:-28800,uct:0,utc:0,v:-32400,w:-36000,wast:7200,wat:3600,wemt:7200,west:3600,wet:0,' +
    'wib:25200,wit:32400,wita:28800,wmt:5040,x:-39600,y:-43200,yddt:-25200,ydt:-28800,' +
    'ypt:-28800,yst:-32400,ywt:-28800,z:0'
  )
    .split(',')
    .map((entry) => {
      const [name, seconds] = entry.split(':');
      return [name, Number(seconds)];
    })
);

const UNSET = -9999999;
/** Beyond this many seconds from 1970 the server's own arithmetic overflows (error 159). */
const MAX_EPOCH_SECONDS = 9223372036854;

// ---------------------------------------------------------------------------------------------
// The parse state, as timelib's `timelib_time` and its `relative` part.

interface Relative {
  y: number;
  m: number;
  d: number;
  h: number;
  i: number;
  s: number;
  us: number;
  /** 0-6 (Sunday = 0); negative once 'ago' has turned it round. */
  weekday: number;
  /** 0: the next such day after today, 1: today counts, 2: within the week of the date. */
  weekdayBehavior: number;
  haveWeekday: boolean;
  /** 'first day of' = 1, 'last day of' = 2. */
  firstLast: 0 | 1 | 2;
  /** 'first monday of' = 1, 'last friday of' = 2. */
  dayOfWeekInMonth: 0 | 1 | 2;
  /** '+3 weekdays': business days to add, when given. */
  weekdays?: number;
}

interface State {
  y: number;
  m: number;
  d: number;
  h: number;
  i: number;
  s: number;
  us: number;
  haveDate: boolean;
  haveTime: number;
  haveZone: number;
  /** The time came from 'hhmm' (see the rule). */
  hhmm: boolean;
  /** Some word has reset the time (UNHAVE_TIME), which also sets its microseconds. */
  unhaveSeen: boolean;
  /** '@' seconds beyond the server's arithmetic: raised once the whole string has scanned. */
  overflow: boolean;
  /** Seconds east of UTC. */
  zone: number;
  rel: Relative;
}

/** A refusal: 'parse' for 'Error parsing date string', 'incomplete' for the other text. */
class Refused extends Error {}

const fail = (): never => {
  throw new Refused();
};

function haveDate(st: State): void {
  if (st.haveDate) fail();
  st.haveDate = true;
}
function haveTime(st: State): void {
  if (st.haveTime) fail();
  st.haveTime = 1;
  st.h = st.i = st.s = st.us = 0;
}
function unhaveTime(st: State): void {
  st.haveTime = 0;
  st.hhmm = false;
  st.unhaveSeen = true;
  st.h = st.i = st.s = st.us = 0;
}
function unhaveDate(st: State): void {
  st.haveDate = false;
  st.y = st.m = st.d = UNSET;
}
function haveZone(st: State): void {
  if (st.haveZone) fail();
  st.haveZone = 1;
}

/** timelib's TIMELIB_PROCESS_YEAR: a year of fewer than four digits and under 100 is windowed. */
function processYear(value: number, length: number): number {
  if (length >= 4 || value >= 100) return value;
  return value < 70 ? value + 2000 : value + 1900;
}

const MONTHS = ['jan', 'feb', 'mar', 'apr', 'may', 'jun', 'jul', 'aug', 'sep', 'oct', 'nov', 'dec'];
const ROMAN_MONTHS = ['I', 'II', 'III', 'IV', 'V', 'VI', 'VII', 'VIII', 'IX', 'X', 'XI', 'XII'];
const month = (name: string): number => {
  const roman = ROMAN_MONTHS.indexOf(name);
  return roman >= 0 ? roman + 1 : MONTHS.indexOf(name.toLowerCase().slice(0, 3)) + 1;
};

/** 'a.m.' / 'p.m.' added to an hour 1-12. */
function meridian(hour: number, text: string): number {
  const pm = text.toLowerCase().startsWith('p');
  if (pm) return hour === 12 ? 12 : hour + 12;
  return hour === 12 ? 0 : hour;
}

// ---------------------------------------------------------------------------------------------
// Relative units.

type Unit = 'us' | 's' | 'i' | 'h' | 'd' | 'm' | 'y' | 'weekday' | 'weekdays';
const RELATIVE_UNITS: Record<string, [Unit, number]> = {};
function unitNames(names: string[], unit: Unit, multiplier: number): void {
  for (const name of names) RELATIVE_UNITS[name] = [unit, multiplier];
}
unitNames(['ms', 'msec', 'msecs', 'millisecond', 'milliseconds'], 'us', 1000);
unitNames(
  ['usec', 'usecs', '\u00b5s', '\u00b5sec', '\u00b5secs', 'microsecond', 'microseconds'],
  'us',
  1
);
unitNames(['sec', 'secs', 'second', 'seconds'], 's', 1);
unitNames(['min', 'mins', 'minute', 'minutes'], 'i', 1);
unitNames(['hour', 'hours'], 'h', 1);
unitNames(['day', 'days'], 'd', 1);
unitNames(['week', 'weeks'], 'd', 7);
unitNames(['fortnight', 'fortnights', 'forthnight', 'forthnights'], 'd', 14);
unitNames(['month', 'months'], 'm', 1);
unitNames(['year', 'years'], 'y', 1);
unitNames(['weekday', 'weekdays'], 'weekdays', 0);
const FULL_DAYS = ['sunday', 'monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday'];
FULL_DAYS.forEach((name, index) => {
  unitNames([name, name + 's', name.slice(0, 3)], 'weekday', index);
});

const RELATIVE_TEXT: Record<string, [number, number]> = {
  first: [1, 0],
  next: [1, 0],
  second: [2, 0],
  third: [3, 0],
  fourth: [4, 0],
  fifth: [5, 0],
  sixth: [6, 0],
  seventh: [7, 0],
  eight: [8, 0],
  eighth: [8, 0],
  ninth: [9, 0],
  tenth: [10, 0],
  eleventh: [11, 0],
  twelfth: [12, 0],
  last: [-1, 0],
  previous: [-1, 0],
  this: [0, 1],
};

/** timelib_set_relative: add `amount` of the unit named `word` to the relative part. */
function setRelative(
  st: State,
  word: string,
  amount: number,
  behavior: number,
  keepTime = false
): void {
  const entry = RELATIVE_UNITS[word.toLowerCase()];
  if (!entry) return fail();
  const [unit, multiplier] = entry;
  const rel = st.rel;
  switch (unit) {
    case 'us':
      rel.us += amount * multiplier;
      break;
    case 's':
      rel.s += amount * multiplier;
      break;
    case 'i':
      rel.i += amount * multiplier;
      break;
    case 'h':
      rel.h += amount * multiplier;
      break;
    case 'd':
      rel.d += amount * multiplier;
      break;
    case 'm':
      rel.m += amount * multiplier;
      break;
    case 'y':
      rel.y += amount * multiplier;
      break;
    case 'weekday':
      rel.haveWeekday = true;
      // '+2 friday' keeps the time of day, 'next friday' resets it
      if (!keepTime) unhaveTime(st);
      rel.d += (amount > 0 ? amount - 1 : amount) * 7;
      rel.weekday = multiplier;
      rel.weekdayBehavior = behavior;
      break;
    case 'weekdays':
      // timelib has one 'special' slot: '+3 weekdays' replaces 'first monday of' in it
      rel.dayOfWeekInMonth = 0;
      rel.weekdays = amount;
      break;
  }
}

// ---------------------------------------------------------------------------------------------
// Rules.

const SP = '[ \\t]+';
const H24 = '(?:2[0-4]|[01]?[0-9])';
const H24LZ = '(?:2[0-4]|[01][0-9])';
const H12 = '(?:1[0-2]|0?[1-9])';
const MIN = '[0-5]?[0-9]';
const MINLZ = '[0-5][0-9]';
const SEC = '(?:60|[0-5]?[0-9])';
const SECLZ = '(?:60|[0-5][0-9])';
const TZ_OFFSET = `[+-](?:${H24LZ}:${MINLZ}:${SECLZ}|${H24LZ}${MINLZ}${SECLZ}|${H24}(?::?(?:${MIN}))?)`;
const MERIDIAN = '[ap]\\.?m\\.?(?=[ \\t]|$)';
const MONTH = '(?:1[0-2]|0?[0-9])';
const MONTHLZ = '(?:1[0-2]|0[0-9])';
const DAY = '(?:3[01]|[0-2]?[0-9])(?:st|nd|rd|th)?';
const DAYLZ = '(?:3[01]|[0-2][0-9])';
const DAYOFYEAR = '(?:36[0-6]|3[0-5][0-9]|[12][0-9][0-9]|0[1-9][0-9]|00[1-9])';
const WEEKOFYEAR = '(?:5[0-3]|[1-4][0-9]|0[1-9])';
const MONTHFULL =
  'january|february|march|april|may|june|july|august|september|october|november|december';
const MONTHABBR = 'jan|feb|mar|apr|may|jun|jul|aug|sept|sep|oct|nov|dec';
// Roman numerals are month names too, upper case only: '5 VI 2024' (the `ROMAN` placeholder is
// expanded by `rule`, which compiles such rules without the 'i' flag)
const ROMAN = '¤';
const ROMAN_PATTERN = '(?:XII|XI|X|IX|VIII|VII|VI|V|IV|III|II|I)';
const MONTHTEXT = `(?:${MONTHFULL}|${MONTHABBR}|${ROMAN})`;
const DAYTEXT =
  '(?:' + FULL_DAYS.map((d) => `${d}s|${d}|${d.slice(0, 3)}`).join('|') + '|weekdays|weekday)';
const RELNUMBER_TEXT =
  'first|second|third|fourth|fifth|sixth|seventh|eighth|eight|ninth|tenth|eleventh|twelfth';
const RELTEXT_TEXT = 'next|last|previous|this';
const RELUNIT =
  '(?:(?:msec|millisecond|microsecond|usec|\u00b5sec|second|sec|minute|min|hour|day|fortnight|forthnight|month|year)s?|weeks|' +
  DAYTEXT +
  '|ms|\u00b5s)';
const DAYSEP = '[ .\\t-]*';
// timelib's separator class is a plain character class, so it matches lower case only ('Jan 5T' is
// a refusal, 'Jan 5t' is not); the rules that use it are compiled with the letters expanded to
// both cases by `ci` instead of the 'i' flag.
const TIME_SEP = '§';
const TIME_SEP_CLASS = '[,.stndrh\\t ]';
/** Expand each bare letter of a pattern to [xX] (escapes, classes and the § placeholder stay). */
function ci(pattern: string): string {
  let out = '';
  let inClass = false;
  for (let i = 0; i < pattern.length; i++) {
    const ch = pattern[i];
    if (ch === '\\') {
      out += ch + pattern[++i];
    } else if (ch === '[') {
      inClass = true;
      out += ch;
    } else if (ch === ']') {
      inClass = false;
      out += ch;
    } else if (!inClass && /[a-z]/i.test(ch)) {
      out += `[${ch.toLowerCase()}${ch.toUpperCase()}]`;
    } else {
      out += ch;
    }
  }
  return out;
}

type Match = RegExpExecArray;

interface Rule {
  re: RegExp;
  handle: (m: Match, st: State) => void;
}

const rules: Rule[] = [];
function rule(pattern: string, handle: (m: Match, st: State) => void, flags = 'iy'): void {
  if (pattern.includes(TIME_SEP) || pattern.includes(ROMAN)) {
    // `(?:...)` groups and the lookahead `(?=` of the pattern have no letters, so `ci` is safe.
    pattern = ci(pattern).replaceAll(TIME_SEP, TIME_SEP_CLASS).replaceAll(ROMAN, ROMAN_PATTERN);
    flags = 'y';
  }
  rules.push({ re: new RegExp(pattern, flags), handle });
}

const num = (text: string): number => parseInt(text, 10);

// --- words
rule('yesterday', (_m, st) => {
  unhaveTime(st);
  st.rel.d = -1;
});
rule('now', () => {});
rule('noon', (_m, st) => {
  unhaveTime(st);
  haveTime(st);
  st.h = 12;
});
rule('midnight|today', (_m, st) => unhaveTime(st));
rule('tomorrow', (_m, st) => {
  unhaveTime(st);
  st.rel.d = 1;
});

// --- @seconds and @seconds.fraction
function timestamp(seconds: number, microseconds: number | undefined, st: State): void {
  if (Math.abs(seconds) > MAX_EPOCH_SECONDS) st.overflow = true;
  unhaveDate(st);
  unhaveTime(st);
  haveZone(st);
  st.y = 1970;
  st.m = 1;
  st.d = 1;
  st.zone = 0;
  st.rel.s += seconds;
  // '@' assigns the fraction (an earlier '+1 msec' is dropped) and adds to the seconds
  if (microseconds !== undefined) st.rel.us = microseconds;
}
rule('@(-?[0-9]+)\\.([0-9]{1,6})', (m, st) => {
  const sign = m[1].startsWith('-') ? -1 : 1;
  timestamp(num(m[1]), sign * num(m[2].padEnd(6, '0')), st);
});
rule('@(-?[0-9]+)', (m, st) => timestamp(num(m[1]), undefined, st));

// --- first/last day of, back of / front of, weekday of
rule('(first|last) day of', (m, st) => {
  unhaveTime(st);
  st.rel.firstLast = m[1].toLowerCase() === 'first' ? 1 : 2;
});
rule(`(back|front) of (${H24})(?:(?:${SP})?(${MERIDIAN}))?`, (m, st) => {
  unhaveTime(st);
  haveTime(st);
  let hour = num(m[2]);
  if (m[1].toLowerCase() === 'back') {
    st.i = 15;
  } else {
    hour -= 1;
    st.i = 45;
  }
  st.h = m[3] ? meridian(hour, m[3]) : hour;
});
rule(
  `(${RELNUMBER_TEXT}|${RELTEXT_TEXT})${SP}(${FULL_DAYS.map((d) => `${d}s|${d}|${d.slice(0, 3)}`).join('|')})${SP}of`,
  (m, st) => {
    const [amount] = RELATIVE_TEXT[m[1].toLowerCase()];
    st.rel.dayOfWeekInMonth = amount > 0 ? 1 : 2;
    st.rel.weekdays = undefined;
    setRelative(st, m[2], amount, amount > 0 ? 1 : 0);
  }
);

// --- times
function clock12(m: Match, st: State, offset: number): void {
  haveTime(st);
  const hour = num(m[offset]);
  if (m[offset + 1]) st.i = num(m[offset + 1]);
  if (m[offset + 2]) st.s = num(m[offset + 2]);
  st.h = meridian(hour, m[offset + 3]);
}
rule(`(${H12})(?:${SP})?(${MERIDIAN})`, (m, st) => {
  haveTime(st);
  st.h = meridian(num(m[1]), m[2]);
});
rule(`(${H12})[:.](${MINLZ})()(?:${SP})?(${MERIDIAN})`, (m, st) => clock12(m, st, 1));
rule(`(${H12})[:.](${MIN})[:.](${SECLZ})(?:${SP})?(${MERIDIAN})`, (m, st) => clock12(m, st, 1));

function clock24(m: Match, st: State): void {
  haveTime(st);
  st.h = num(m[1]);
  if (m[2] !== undefined) st.i = num(m[2]);
  if (m[3] !== undefined) st.s = num(m[3]);
  if (m[4] !== undefined) st.us = num(m[4].padEnd(6, '0').slice(0, 6));
}
rule(`t(${H24})`, clock24);
rule(`t?(${H24})[:.](${MIN})`, clock24);
rule(`t?(${H24})[:.](${MIN})[:.](${SEC})`, clock24);
rule(`t?(${H24})[:.](${MIN})[:.](${SEC})\\.([0-9]+)`, clock24);

// 'hhmm' (a time when none is set yet, otherwise the year) and 'hhmmss'
rule(`t?(${H24LZ})(${MINLZ})`, (m, st) => {
  if (st.haveTime === 0) {
    st.haveTime = 1;
    st.h = num(m[1]);
    st.i = num(m[2]);
    st.s = 0;
    st.hhmm = true;
  } else if (st.haveTime === 1) {
    st.y = num(m[1] + m[2]);
    st.haveTime++;
  } else {
    fail();
  }
});
rule(`t?(${H24LZ})(${MINLZ})(${SECLZ})`, (m, st) => {
  haveTime(st);
  st.h = num(m[1]);
  st.i = num(m[2]);
  st.s = num(m[3]);
});

// --- dates
function ymd(st: State, y: number, m: number, d: number): void {
  haveDate(st);
  st.y = y;
  st.m = m;
  st.d = d;
}
const numeric =
  (yearGroup: number, monthGroup: number, dayGroup: number, process = false) =>
  (m: Match, st: State) => {
    const yearText = m[yearGroup];
    const year = process
      ? processYear(num(yearText.replace(/^[+-]/, '')), yearText.length)
      : num(yearText);
    ymd(st, year, num(m[monthGroup]), num(m[dayGroup]));
  };

rule(`(${MONTH})/(${DAY})(?:/([0-9]{1,4}))?`, (m, st) => {
  haveDate(st);
  st.m = num(m[1]);
  st.d = num(m[2]);
  if (m[3] !== undefined) st.y = processYear(num(m[3]), m[3].length);
});
rule(`([+-]?[0-9]{4})-(${MONTHLZ})-(${DAYLZ})`, numeric(1, 2, 3));
rule(`([0-9]{4})/(${MONTHLZ})/(${DAYLZ})/?`, numeric(1, 2, 3));
rule(`([0-9]{4})/(${MONTH})/(${DAY})`, numeric(1, 2, 3));
rule(`([0-9]{2})-(${MONTHLZ})-(${DAYLZ})`, numeric(1, 2, 3, true));
rule(`([+-][0-9]{5,19})-(${MONTHLZ})-(${DAYLZ})`, numeric(1, 2, 3));
rule(`([0-9]{4})-(${MONTH})`, (m, st) => ymd(st, num(m[1]), num(m[2]), 1));
rule(`([0-9]{1,4})-(${MONTH})-(${DAY})`, numeric(1, 2, 3, true));
rule(`(${DAY})${DAYSEP}(${MONTHTEXT})${DAYSEP}([0-9]{1,4})`, (m, st) =>
  ymd(st, processYear(num(m[3]), m[3].length), month(m[2]), num(m[1]))
);
rule(`(${DAY})[.\\t-](${MONTH})[.-]([0-9]{4})`, (m, st) =>
  ymd(st, num(m[3]), num(m[2]), num(m[1]))
);
rule(`(${DAY})[.\\t](${MONTH})\\.([0-9]{2})`, (m, st) =>
  ymd(st, processYear(num(m[3]), 2), num(m[2]), num(m[1]))
);
rule(`(${MONTHTEXT})${DAYSEP}([0-9]{4})`, (m, st) => ymd(st, num(m[2]), month(m[1]), 1));
rule(`([0-9]{4})${DAYSEP}(${MONTHTEXT})`, (m, st) => ymd(st, num(m[1]), month(m[2]), 1));
rule(`(${MONTHTEXT})${DAYSEP}(${DAY})${TIME_SEP}+([0-9]{1,4})`, (m, st) =>
  ymd(st, processYear(num(m[3]), m[3].length), month(m[1]), num(m[2]))
);
rule(`(${MONTHTEXT})${DAYSEP}(${DAY})(?:${TIME_SEP}+|$)`, (m, st) => {
  haveDate(st);
  st.m = month(m[1]);
  st.d = num(m[2]);
  // The server's answer after '@0 Jan 5' is the incomplete one: this rule leaves no year.
  st.y = UNSET;
});
rule(`(${DAY})${DAYSEP}(${MONTHTEXT})`, (m, st) => {
  haveDate(st);
  st.m = month(m[2]);
  st.d = num(m[1]);
});
rule(`([0-9]{4})(${MONTHLZ})(${DAYLZ})`, numeric(1, 2, 3));
// 'YYYY-DDD' and 'YYYYDDD': timelib sets month 1 and the day to the day of the year, so only
// 001-031 survive the validity check, as on the server.
rule(`([0-9]{4})[.-]?(${DAYOFYEAR})`, (m, st) => ymd(st, num(m[1]), 1, num(m[2])));

function isoWeek(m: Match, st: State): void {
  haveDate(st);
  const year = num(m[1]);
  const week = num(m[2]);
  const day = m[3] === undefined ? 1 : num(m[3]);
  st.y = year;
  st.m = 1;
  st.d = 1;
  const jan1 = new Date(0);
  jan1.setUTCFullYear(year, 0, 1);
  const dow = jan1.getUTCDay();
  st.rel.d = -(dow > 4 ? dow - 7 : dow) + (week - 1) * 7 + day;
}
rule(`([0-9]{4})-?W(${WEEKOFYEAR})-?([0-7])`, isoWeek);
rule(`([0-9]{4})-?W(${WEEKOFYEAR})`, isoWeek);
rule(`(${MONTHABBR})-(${DAYLZ})-([0-9]{1,4})`, (m, st) =>
  ymd(st, processYear(num(m[3]), m[3].length), month(m[1]), num(m[2]))
);
rule(`([0-9]{1,4})-(${MONTHABBR})-(${DAYLZ})`, (m, st) =>
  ymd(st, processYear(num(m[1]), m[1].length), month(m[2]), num(m[3]))
);
rule('([0-9]{4})', (m, st) => {
  st.y = num(m[1]);
});

// --- 'Jan 5 03:04' read as one token (the date has no year; 'Jan 5 03:04:05 2024' gets it after)
const dateNoYear = `(${MONTHTEXT})${DAYSEP}(${DAY})${TIME_SEP}+`;
function dateWithTime(m: Match, st: State, twelve: boolean): void {
  haveDate(st);
  st.m = month(m[1]);
  st.d = num(m[2]);
  haveTime(st);
  const hour = num(m[3]);
  st.i = num(m[4]);
  if (m[5]) st.s = num(m[5]);
  st.h = twelve ? meridian(hour, m[6]) : hour;
}
rule(`${dateNoYear}(${H12})[:.](${MINLZ})()(?:${SP})?(${MERIDIAN})`, (m, st) =>
  dateWithTime(m, st, true)
);
rule(`${dateNoYear}(${H12})[:.](${MIN})[:.](${SECLZ})(?:${SP})?(${MERIDIAN})`, (m, st) =>
  dateWithTime(m, st, true)
);
rule(`${dateNoYear}t?(${H24})[:.](${MIN})`, (m, st) => dateWithTime(m, st, false));
rule(`${dateNoYear}t?(${H24})[:.](${MIN})[:.](${SEC})`, (m, st) => dateWithTime(m, st, false));

// --- 'ago', weekday names, relative text
rule('ago', (_m, st) => {
  const rel = st.rel;
  rel.y = -rel.y;
  rel.m = -rel.m;
  rel.d = -rel.d;
  rel.h = -rel.h;
  rel.i = -rel.i;
  rel.s = -rel.s;
  rel.weekday = -rel.weekday;
  if (rel.weekday === 0) rel.weekday = -7;
  if (rel.weekdays !== undefined) rel.weekdays = -rel.weekdays;
});
rule(DAYTEXT, (m, st) => {
  const entry = RELATIVE_UNITS[m[0].toLowerCase()];
  if (!entry) return fail();
  unhaveTime(st);
  st.rel.haveWeekday = true;
  // The word 'weekday(s)' on its own sets the weekday number 1 on the server: it acts as 'monday'.
  st.rel.weekday = entry[0] === 'weekday' ? entry[1] : 1;
  if (st.rel.weekdayBehavior !== 2) st.rel.weekdayBehavior = 1;
});
rule(`(${RELTEXT_TEXT})${SP}week`, (m, st) => {
  const [amount] = RELATIVE_TEXT[m[1].toLowerCase()];
  st.rel.d += amount * 7;
  st.rel.weekdayBehavior = 2;
  if (!st.rel.haveWeekday) {
    st.rel.haveWeekday = true;
    st.rel.weekday = 1;
  }
});
rule(`(${RELNUMBER_TEXT}|${RELTEXT_TEXT})${SP}(${RELUNIT})`, (m, st) => {
  const [amount, behavior] = RELATIVE_TEXT[m[1].toLowerCase()];
  setRelative(st, m[2], amount, behavior);
});
rule(`(${MONTHFULL}|${MONTHABBR})`, (m, st) => {
  haveDate(st);
  st.m = month(m[1]);
});

// --- exif 'YYYY:MM:DD HH:MM:SS' and the common log format '10/Oct/2000:13:55:36 -0700'
rule(`([0-9]{4}):(${MONTHLZ}):(${DAYLZ}) (${H24LZ}):(${MINLZ}):(${SECLZ})`, (m, st) => {
  ymd(st, num(m[1]), num(m[2]), num(m[3]));
  haveTime(st);
  st.h = num(m[4]);
  st.i = num(m[5]);
  st.s = num(m[6]);
});
rule(
  `(${DAY})/(${MONTHABBR})/([0-9]{4}):(${H24LZ}):(${MINLZ}):(${SECLZ}) (${TZ_OFFSET})`,
  (m, st) => {
    ymd(st, num(m[3]), month(m[2]), num(m[1]));
    haveTime(st);
    st.h = num(m[4]);
    st.i = num(m[5]);
    st.s = num(m[6]);
    // timelib does not mark a zone as read here, so another zone may follow or precede it
    st.zone = offsetSeconds(m[7]);
  }
);

// --- zones
/** timelib's offset reading: 'H', 'HH', 'H:MM', 'HH:M', 'HH:MM', 'HHMM' and 'HMM' after a sign. */
function offsetSeconds(text: string): number {
  const unprefixed = text.replace(/^GMT/, '');
  const sign = unprefixed.startsWith('-') ? -1 : 1;
  const body = unprefixed.replace(/^[+-]/, '');
  let hours: number;
  let minutes = 0;
  let seconds = 0;
  if (body.includes(':')) {
    const [h, m, sec] = body.split(':');
    hours = num(h);
    minutes = m === '' || m === undefined ? 0 : num(m);
    seconds = sec === undefined ? 0 : num(sec);
  } else if (body.length <= 2) {
    hours = num(body);
  } else if (body.length === 6) {
    hours = num(body.slice(0, 2));
    minutes = num(body.slice(2, 4));
    seconds = num(body.slice(4));
  } else {
    const value = num(body);
    hours = Math.floor(value / 100);
    minutes = value % 100;
  }
  return sign * (hours * 3600 + minutes * 60 + seconds);
}
rule(
  `(?:GMT)?${TZ_OFFSET}`,
  (m, st) => {
    haveZone(st);
    st.zone = offsetSeconds(m[0]);
  },
  'y'
);
rule('\\(?([a-z]{1,6})\\)?', (m, st) => {
  haveZone(st);
  const seconds = ZONES[m[1].toLowerCase()];
  if (seconds === undefined) return fail();
  st.zone = seconds;
});

// 'Jan 5 03:04'-style tokens above are listed after the plain date rules on purpose: the longest
// match decides, and on a tie the earlier rule (the time rules, then the dates) wins.

rule(`([+-]*${'[ \\t]*'}[0-9]{1,13})[ \\t]*(${RELUNIT}|week)`, (m, st) => {
  const digits = m[1].replace(/[ \t]/g, '');
  const signs = digits.match(/[+-]/g) ?? [];
  const negative = signs.filter((s) => s === '-').length % 2 === 1;
  const amount = num(digits.replace(/[+-]/g, '')) * (negative ? -1 : 1);
  setRelative(st, m[2], amount, 1, true);
});

// ---------------------------------------------------------------------------------------------
// Resolving the state to an instant.

function daysInMonth(year: number, monthNumber: number): number {
  if (monthNumber === 2) {
    return (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0 ? 29 : 28;
  }
  return [4, 6, 9, 11].includes(monthNumber) ? 30 : 31;
}

/** timelib's do_adjust_for_weekday, on the date before the relative offsets are added. */
function adjustForWeekday(date: { y: number; m: number; d: number }, rel: Relative): void {
  const normalized = new Date(0);
  normalized.setUTCFullYear(date.y, date.m - 1, date.d);
  date.y = normalized.getUTCFullYear();
  date.m = normalized.getUTCMonth() + 1;
  date.d = normalized.getUTCDate();
  const current = normalized.getUTCDay();
  let weekday = rel.weekday;
  if (rel.weekdayBehavior === 2) {
    if (current === 0 && weekday !== 0) weekday -= 7;
    if (weekday === 0 && current !== 0) weekday = 7;
    date.d += weekday - current;
    return;
  }
  let difference = weekday - current;
  if ((rel.d < 0 && difference < 0) || (rel.d >= 0 && difference <= -rel.weekdayBehavior)) {
    difference += 7;
  }
  if (weekday >= 0) {
    date.d += difference;
  } else {
    date.d -= 7 - (Math.abs(weekday) - current);
  }
}

/**
 * timelib's do_adjust_special_weekday: the days to move for `count` business days from `day`.
 * Whole groups of five are a week; the rest skips the weekend it would cross, and a start on a
 * weekend counts as the nearest end of it.
 */
function businessDays(day: Date, count: number): number {
  const dow = day.getUTCDay();
  let move = Math.trunc(count / 5) * 7;
  const rem = count % 5;
  if (count > 0) {
    if (rem === 0) {
      if (dow === 0) move -= 2;
      else if (dow === 6) move -= 1;
    } else if (dow === 6) {
      move += 1;
    } else if (dow + rem > 5) {
      move += 2;
    }
  } else if (rem === 0) {
    if (dow === 6) move += 2;
    else if (dow === 0) move += 1;
  } else if (dow === 0) {
    move -= 1;
  } else if (dow + rem < 1) {
    move -= 2;
  }
  return move + rem;
}

function firstLastDayOf(date: { y: number; m: number; d: number }, which: 1 | 2): void {
  if (which === 1) {
    date.d = 1;
  } else {
    date.d = 0;
    date.m += 1;
  }
  normalizeDate(date);
}

function normalizeDate(date: { y: number; m: number; d: number }): void {
  const normalized = new Date(0);
  normalized.setUTCFullYear(date.y, date.m - 1, date.d);
  date.y = normalized.getUTCFullYear();
  date.m = normalized.getUTCMonth() + 1;
  date.d = normalized.getUTCDate();
}

const overflow = (): MongoServerError =>
  new MongoServerError(
    'Overflow casting from a lower-precision duration to a higher-precision duration',
    159
  );

/** Seconds from 1970 for a proleptic Gregorian date, in plain arithmetic (no Date range limit). */
function approximateEpochSeconds(year: number, monthNumber: number, day: number): number {
  const y = year + Math.floor((monthNumber - 1) / 12);
  const mo = (((monthNumber - 1) % 12) + 12) % 12;
  const shifted = mo < 2 ? y - 1 : y;
  const era = Math.floor(shifted / 400);
  const yoe = shifted - era * 400;
  const doy = Math.floor((153 * (mo < 2 ? mo + 10 : mo - 2) + 2) / 5);
  const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
  return (era * 146097 + doe - 719468 + day - 1) * 86400;
}

function resolve(st: State): Date | null {
  const rel = st.rel;
  const date = { y: st.y, m: st.m, d: st.d };
  // 'first monday of' / 'last friday of': the month is fixed first, the weekday is found in it
  if (rel.dayOfWeekInMonth === 1) {
    date.d = 1;
    date.m += rel.m;
    rel.m = 0;
  } else if (rel.dayOfWeekInMonth === 2) {
    date.d = 1;
    date.m += rel.m + 1;
    rel.m = 0;
  }
  // timelib applies first/last day of before the weekday and again after the offsets
  if (rel.firstLast !== 0) firstLastDayOf(date, rel.firstLast);
  if (rel.haveWeekday) {
    adjustForWeekday(date, rel);
    normalizeDate(date);
  }
  const y = date.y + rel.y;
  let m = date.m + rel.m;
  let d = date.d + rel.d;
  if (rel.firstLast === 1) {
    d = 1;
  } else if (rel.firstLast === 2) {
    d = 0;
    m += 1;
  }
  const day = new Date(0);
  day.setUTCFullYear(y, m - 1, d);
  const clock = ((st.h + rel.h) * 3600 + (st.i + rel.i) * 60 + (st.s + rel.s) - st.zone) * 1000;
  // 'hhmm' sets no microseconds, so they stay at timelib's UNSET value of -9999999 until some word
  // resets the time: '0304' is 03:04:00 minus 9.999999 s ('0304' is 03:03:50.000, and 03:03:50.001
  // in year 0304).
  const micro = st.us + rel.us - (st.hhmm && !st.unhaveSeen ? 9999999 : 0);
  const carry = Math.floor(micro / 1000);
  const remainder = micro - carry * 1000;
  let ms = day.getTime() + clock + carry;
  if (Number.isNaN(ms)) {
    // Past what a JavaScript Date holds: the server still answers up to its own 64-bit limit
    const seconds = approximateEpochSeconds(y, m, d) + clock / 1000;
    if (Math.abs(seconds) > MAX_EPOCH_SECONDS) throw overflow();
    return null;
  }
  // Business days count from the date the offsets above (hours and seconds too) land on
  if (rel.weekdays !== undefined)
    ms += businessDays(new Date(ms + st.zone * 1000), rel.weekdays) * 86400000;
  // The server cuts the total in microseconds to milliseconds toward zero: a floor after 1970 and
  // a ceiling before it ('0060-01-01 00:00:00.000001' is .001).
  if (ms < 0 && remainder > 0) ms += 1;
  const result = new Date(ms);
  return Number.isNaN(result.getTime()) ? null : result;
}

function scan(input: string): State {
  const st: State = {
    y: UNSET,
    m: UNSET,
    d: UNSET,
    h: 0,
    i: 0,
    s: 0,
    us: 0,
    haveDate: false,
    haveTime: 0,
    haveZone: 0,
    hhmm: false,
    unhaveSeen: false,
    overflow: false,
    zone: 0,
    rel: {
      y: 0,
      m: 0,
      d: 0,
      h: 0,
      i: 0,
      s: 0,
      us: 0,
      weekday: 0,
      weekdayBehavior: 0,
      haveWeekday: false,
      firstLast: 0,
      dayOfWeekInMonth: 0,
    },
  };
  let position = 0;
  const text = input;
  while (position < text.length) {
    if (/[ .,\t\n]/.test(text[position])) {
      position++;
      continue;
    }
    let best: Rule | undefined;
    let bestMatch: Match | undefined;
    for (const candidate of rules) {
      candidate.re.lastIndex = position;
      const match = candidate.re.exec(text);
      if (match && (!bestMatch || match[0].length > bestMatch[0].length)) {
        best = candidate;
        bestMatch = match;
      }
    }
    if (!best || !bestMatch || bestMatch[0].length === 0) return fail();
    best.handle(bestMatch, st);
    position += bestMatch[0].length;
  }
  // What timelib only warns about, the server refuses
  if (st.haveTime && (st.h < 0 || st.h > 23 || st.i < 0 || st.i > 59 || st.s < 0 || st.s > 59)) {
    return fail();
  }
  if (st.haveDate) {
    const year = st.y;
    if (st.m < 1 || st.m > 12 || st.d < 1 || st.d > daysInMonth(year, st.m)) return fail();
  }
  return st;
}

/** True when the string scanned but names no whole date: 'today', '3pm', '2024', 'Jan 5'. */
function isIncomplete(st: State): boolean {
  return st.y === UNSET || st.m === UNSET || st.d === UNSET;
}

/**
 * Parse a date string as the server does. Throws the server's 241 ConversionFailure for a string
 * it refuses (the text that goes with it: "Error parsing date string" or "an incomplete
 * date/time string"), and its 159 for '@' seconds out of range.
 */
export function parseDateString(input: string): Date {
  const text = input.replace(/^[ \t\r\n]+|[ \t\r\n]+$/g, '');
  let outcome: 'refused' | 'incomplete' = 'refused';
  if (text !== '') {
    try {
      const st = scan(text);
      if (st.overflow) throw overflow();
      if (isIncomplete(st)) {
        outcome = 'incomplete';
      } else {
        const date = resolve(st);
        if (date) return date;
      }
    } catch (err) {
      if (!(err instanceof Refused)) throw err;
    }
  }
  // A blank string ('' or only whitespace) is refused as a parse error. MongoDB 8.2 called a
  // whitespace-only string incomplete; 8.3 treats it as it treats ''.
  // The server appends timelib's per-character diagnostics after the first text; not reproduced.
  throw new MongoServerError(
    outcome === 'incomplete'
      ? `an incomplete date/time string has been found, with elements missing: "${input}"`
      : `Error parsing date string '${input}'`,
    241
  );
}
