/**
 * $week and $isoWeek return the server's numbers (MAN-79, finding-fb24f257).
 *
 * $week: weeks start on Sunday, days before the first Sunday of the year are week 0, so a year
 * has weeks 0-53 (2023-06-15 is 24, 2023-01-01 is 1, 2023-12-31 is 53, 2024-01-01 is 0). The
 * old formula counted calendar weeks from the one holding 1 January, so it was one low whenever
 * 1 January was not a Sunday.
 * $isoWeek: week 1 holds the year's first Thursday; the days before it belong to the last week of
 * the previous year, which is 52 or 53 (2021-01-01 is 53), and 29-31 December can be week 1
 * (2008-12-29).
 *
 * Every day of 2023 and 2024 is swept: 2023 starts on a Sunday (week 1 on day 1, week 53 on the
 * last day, not a leap year), 2024 starts on a Monday (six days of week 0, a leap year, ends on
 * a Tuesday). EDGE_ROWS add 1 January and 31 December of the other years (all seven weekdays of
 * 1 January, leap and not, before 1970) and the ISO year edges. All values were read from mongod
 * 8.2.4 and are checked in; run with MONGODB_URI to check them against a server again.
 * Dates are UTC; timezone is not supported (finding-0bf92184).
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { createTestClient, getTestModeName, type TestClient } from '../../test-harness.ts';

/** Per year, run-length [days, expected] from 1 January, read from mongod 8.2.4. */
const WEEK_RUNS: Record<number, Array<[number, number]>> = {
  2023: [
    [7, 1],
    [7, 2],
    [7, 3],
    [7, 4],
    [7, 5],
    [7, 6],
    [7, 7],
    [7, 8],
    [7, 9],
    [7, 10],
    [7, 11],
    [7, 12],
    [7, 13],
    [7, 14],
    [7, 15],
    [7, 16],
    [7, 17],
    [7, 18],
    [7, 19],
    [7, 20],
    [7, 21],
    [7, 22],
    [7, 23],
    [7, 24],
    [7, 25],
    [7, 26],
    [7, 27],
    [7, 28],
    [7, 29],
    [7, 30],
    [7, 31],
    [7, 32],
    [7, 33],
    [7, 34],
    [7, 35],
    [7, 36],
    [7, 37],
    [7, 38],
    [7, 39],
    [7, 40],
    [7, 41],
    [7, 42],
    [7, 43],
    [7, 44],
    [7, 45],
    [7, 46],
    [7, 47],
    [7, 48],
    [7, 49],
    [7, 50],
    [7, 51],
    [7, 52],
    [1, 53],
  ],
  2024: [
    [6, 0],
    [7, 1],
    [7, 2],
    [7, 3],
    [7, 4],
    [7, 5],
    [7, 6],
    [7, 7],
    [7, 8],
    [7, 9],
    [7, 10],
    [7, 11],
    [7, 12],
    [7, 13],
    [7, 14],
    [7, 15],
    [7, 16],
    [7, 17],
    [7, 18],
    [7, 19],
    [7, 20],
    [7, 21],
    [7, 22],
    [7, 23],
    [7, 24],
    [7, 25],
    [7, 26],
    [7, 27],
    [7, 28],
    [7, 29],
    [7, 30],
    [7, 31],
    [7, 32],
    [7, 33],
    [7, 34],
    [7, 35],
    [7, 36],
    [7, 37],
    [7, 38],
    [7, 39],
    [7, 40],
    [7, 41],
    [7, 42],
    [7, 43],
    [7, 44],
    [7, 45],
    [7, 46],
    [7, 47],
    [7, 48],
    [7, 49],
    [7, 50],
    [7, 51],
    [3, 52],
  ],
};

const ISO_WEEK_RUNS: Record<number, Array<[number, number]>> = {
  2023: [
    [1, 52],
    [7, 1],
    [7, 2],
    [7, 3],
    [7, 4],
    [7, 5],
    [7, 6],
    [7, 7],
    [7, 8],
    [7, 9],
    [7, 10],
    [7, 11],
    [7, 12],
    [7, 13],
    [7, 14],
    [7, 15],
    [7, 16],
    [7, 17],
    [7, 18],
    [7, 19],
    [7, 20],
    [7, 21],
    [7, 22],
    [7, 23],
    [7, 24],
    [7, 25],
    [7, 26],
    [7, 27],
    [7, 28],
    [7, 29],
    [7, 30],
    [7, 31],
    [7, 32],
    [7, 33],
    [7, 34],
    [7, 35],
    [7, 36],
    [7, 37],
    [7, 38],
    [7, 39],
    [7, 40],
    [7, 41],
    [7, 42],
    [7, 43],
    [7, 44],
    [7, 45],
    [7, 46],
    [7, 47],
    [7, 48],
    [7, 49],
    [7, 50],
    [7, 51],
    [7, 52],
  ],
  2024: [
    [7, 1],
    [7, 2],
    [7, 3],
    [7, 4],
    [7, 5],
    [7, 6],
    [7, 7],
    [7, 8],
    [7, 9],
    [7, 10],
    [7, 11],
    [7, 12],
    [7, 13],
    [7, 14],
    [7, 15],
    [7, 16],
    [7, 17],
    [7, 18],
    [7, 19],
    [7, 20],
    [7, 21],
    [7, 22],
    [7, 23],
    [7, 24],
    [7, 25],
    [7, 26],
    [7, 27],
    [7, 28],
    [7, 29],
    [7, 30],
    [7, 31],
    [7, 32],
    [7, 33],
    [7, 34],
    [7, 35],
    [7, 36],
    [7, 37],
    [7, 38],
    [7, 39],
    [7, 40],
    [7, 41],
    [7, 42],
    [7, 43],
    [7, 44],
    [7, 45],
    [7, 46],
    [7, 47],
    [7, 48],
    [7, 49],
    [7, 50],
    [7, 51],
    [7, 52],
    [2, 1],
  ],
};

/** [date, $week, $isoWeek, $isoWeekYear]: the year edges of other years, every weekday of 1 January. */
const EDGE_ROWS: Array<[string, number, number, number]> = [
  ['1899-01-01', 1, 52, 1898],
  ['1899-12-31', 53, 52, 1899],
  ['1900-01-01', 0, 1, 1900],
  ['1900-12-31', 52, 1, 1901],
  ['1901-01-01', 0, 1, 1901],
  ['1901-12-31', 52, 1, 1902],
  ['1969-01-01', 0, 1, 1969],
  ['1969-12-31', 52, 1, 1970],
  ['1970-01-01', 0, 1, 1970],
  ['1970-12-31', 52, 53, 1970],
  ['2008-01-01', 0, 1, 2008],
  ['2008-12-29', 52, 1, 2009],
  ['2008-12-30', 52, 1, 2009],
  ['2008-12-31', 52, 1, 2009],
  ['2009-01-01', 0, 1, 2009],
  ['2009-12-31', 52, 53, 2009],
  ['2010-01-01', 0, 53, 2009],
  ['2010-01-03', 1, 53, 2009],
  ['2010-12-31', 52, 52, 2010],
  ['2011-01-01', 0, 52, 2010],
  ['2011-12-31', 52, 52, 2011],
  ['2012-01-01', 1, 52, 2011],
  ['2012-01-07', 1, 1, 2012],
  ['2012-01-08', 2, 1, 2012],
  ['2012-12-31', 53, 1, 2013],
  ['2013-01-01', 0, 1, 2013],
  ['2013-12-31', 52, 1, 2014],
  ['2014-01-01', 0, 1, 2014],
  ['2014-12-31', 52, 1, 2015],
  ['2015-01-01', 0, 1, 2015],
  ['2015-12-31', 52, 53, 2015],
  ['2016-01-01', 0, 53, 2015],
  ['2016-01-03', 1, 53, 2015],
  ['2016-12-31', 52, 52, 2016],
  ['2017-01-01', 1, 52, 2016],
  ['2017-12-31', 53, 52, 2017],
  ['2018-01-01', 0, 1, 2018],
  ['2018-12-31', 52, 1, 2019],
  ['2019-01-01', 0, 1, 2019],
  ['2019-12-31', 52, 1, 2020],
  ['2020-01-01', 0, 1, 2020],
  ['2020-12-31', 52, 53, 2020],
  ['2021-01-01', 0, 53, 2020],
  ['2021-01-03', 1, 53, 2020],
  ['2021-12-31', 52, 52, 2021],
  ['2022-01-01', 0, 52, 2021],
  ['2022-01-02', 1, 52, 2021],
  ['2022-12-31', 52, 52, 2022],
  ['2023-01-01', 1, 52, 2022],
  ['2023-01-07', 1, 1, 2023],
  ['2023-01-08', 2, 1, 2023],
  ['2023-12-31', 53, 52, 2023],
  ['2024-01-01', 0, 1, 2024],
  ['2024-12-31', 52, 1, 2025],
  ['2025-01-01', 0, 1, 2025],
  ['2025-12-31', 52, 1, 2026],
  ['2026-01-01', 0, 1, 2026],
  ['2026-12-31', 52, 53, 2026],
  ['2027-01-01', 0, 53, 2026],
  ['2027-12-31', 52, 52, 2027],
  ['2028-01-01', 0, 52, 2027],
  ['2028-12-31', 53, 52, 2028],
  ['2029-01-01', 0, 1, 2029],
  ['2029-12-31', 52, 1, 2030],
  ['2030-01-01', 0, 1, 2030],
  ['2030-12-31', 52, 1, 2031],
];

const DAY = 24 * 60 * 60 * 1000;

/** Expand run-length [days, expected] pairs into one [date, expected] per day of the year. */
function expand(year: number, runs: Array<[number, number]>): Array<[string, number]> {
  const out: Array<[string, number]> = [];
  let t = Date.UTC(year, 0, 1);
  for (const [days, expected] of runs) {
    for (let i = 0; i < days; i++, t += DAY) {
      out.push([new Date(t).toISOString().slice(0, 10), expected]);
    }
  }
  assert.strictEqual(t, Date.UTC(year + 1, 0, 1), `${year} runs cover the year exactly`);
  return out;
}

describe(`$week and $isoWeek (${getTestModeName()})`, () => {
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

  /** Evaluate `op` for each date at 00:00 UTC and again at 23:59:59.999 UTC. */
  const evaluate = async (
    name: string,
    op: '$week' | '$isoWeek' | '$isoWeekYear',
    dates: string[]
  ): Promise<{ start: Map<string, unknown>; end: Map<string, unknown> }> => {
    const coll = client.db(dbName).collection(name);
    await coll.insertMany(
      dates.map((d) => ({
        _id: d,
        start: new Date(`${d}T00:00:00.000Z`),
        end: new Date(`${d}T23:59:59.999Z`),
      })) as never
    );
    const out = await coll
      .aggregate([{ $project: { s: { [op]: '$start' }, e: { [op]: '$end' } } }])
      .toArray();
    return {
      start: new Map(out.map((o) => [o._id as string, o.s])),
      end: new Map(out.map((o) => [o._id as string, o.e])),
    };
  };

  const sweep = (
    label: string,
    op: '$week' | '$isoWeek',
    runs: Record<number, Array<[number, number]>>
  ) => {
    for (const year of [2023, 2024]) {
      it(`${op} for every day of ${year}${label}`, async () => {
        const days = expand(year, runs[year]);
        const got = await evaluate(
          `${op.slice(1)}_${year}`,
          op,
          days.map((d) => d[0])
        );
        const wrong = days
          .filter(([d, want]) => got.start.get(d) !== want || got.end.get(d) !== want)
          .map(([d, want]) => `${d}: want ${want}, got ${got.start.get(d)} / ${got.end.get(d)}`);
        assert.deepStrictEqual(wrong, [], `${wrong.length} of ${days.length} days differ`);
      });
    }
  };

  sweep('', '$week', WEEK_RUNS);
  sweep('', '$isoWeek', ISO_WEEK_RUNS);

  it('the witness from finding-fb24f257: 2023-06-15T14:30Z is week 24', async () => {
    const coll = client.db(dbName).collection('week_witness');
    await coll.insertOne({ _id: 1, date: new Date('2023-06-15T14:30:00Z') } as never);
    const out = await coll
      .aggregate([{ $project: { _id: 0, week: { $week: '$date' }, iso: { $isoWeek: '$date' } } }])
      .toArray();
    assert.deepStrictEqual(out, [{ week: 24, iso: 24 }]);
  });

  it('year edges of other years: $week, $isoWeek and $isoWeekYear', async () => {
    const dates = EDGE_ROWS.map((r) => r[0]);
    const week = await evaluate('edge_week', '$week', dates);
    const iso = await evaluate('edge_iso', '$isoWeek', dates);
    const isoYear = await evaluate('edge_iso_year', '$isoWeekYear', dates);
    const wrong: string[] = [];
    for (const [d, w, i, y] of EDGE_ROWS) {
      const got = [week.start.get(d), iso.start.get(d), isoYear.start.get(d)];
      const gotEnd = [week.end.get(d), iso.end.get(d), isoYear.end.get(d)];
      if (got.join() !== [w, i, y].join() || gotEnd.join() !== [w, i, y].join()) {
        wrong.push(
          `${d}: want ${w}/${i}/${y}, got ${got.join('/')} (end of day ${gotEnd.join('/')})`
        );
      }
    }
    assert.deepStrictEqual(wrong, []);
  });

  it('null and missing stay null', async () => {
    const coll = client.db(dbName).collection('week_null');
    await coll.insertOne({ _id: 1, d: null } as never);
    const out = await coll
      .aggregate([
        {
          $project: {
            _id: 0,
            a: { $week: '$d' },
            b: { $week: '$nope' },
            c: { $isoWeek: '$d' },
          },
        },
      ])
      .toArray();
    assert.deepStrictEqual(out, [{ a: null, b: null, c: null }]);
  });
});
