/**
 * The parse tripwire (MAN-97): with MANGODB_PARSE_TRIPWIRE=1, `matchesFilter` and
 * `evaluateExpression` refuse a filter or expression that no command walk visited, and a trip
 * fails the process even when the caller swallows the error. Each case runs in a child
 * process because the flag is read once, when the module loads.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { spawnSync } from 'node:child_process';

const SRC = new URL('../../src/', import.meta.url).href;

function run(script: string, tripwire: boolean) {
  const env = { ...process.env };
  if (tripwire) env.MANGODB_PARSE_TRIPWIRE = '1';
  else delete env.MANGODB_PARSE_TRIPWIRE;
  const result = spawnSync(
    process.execPath,
    [
      '--experimental-strip-types',
      '--no-warnings',
      '--input-type=module',
      '-e',
      `import { matchesFilter, prepareFilter } from '${SRC}query-matcher.ts';
       import { evaluateExpression } from '${SRC}aggregation/expression.ts';
       import { prepareExpression } from '${SRC}aggregation/parse.ts';
       ${script}`,
    ],
    { env, encoding: 'utf8' }
  );
  return { code: result.status, out: result.stdout, err: result.stderr };
}

describe('Parse tripwire', () => {
  it('refuses a filter nothing prepared', () => {
    const { code, out } = run(
      `try { matchesFilter({ a: 1 }, { a: 1 }); console.log('no trip'); }
       catch (e) { console.log('tripped: ' + e.message.slice(0, 40)); process.exitCode = 0; }`,
      true
    );
    assert.match(out, /tripped: parse tripwire: a filter/);
    assert.strictEqual(code, 1, 'a trip fails the process even when the caller handled the error');
  });

  it('refuses an expression nothing prepared, but not a string, a number or a BSON value', () => {
    const { out } = run(
      `const tripped = (v) => { try { evaluateExpression(v, { a: 1 }); return false; } catch { return true; } };
       console.log(JSON.stringify([
         tripped({ $add: [1, 2] }), tripped([1]), tripped('$a'), tripped(5), tripped(new Date()),
       ]));
       process.exitCode = 0;`,
      true
    );
    assert.strictEqual(out.trim(), JSON.stringify([true, true, false, false, false]));
  });

  it('lets a prepared filter and a prepared expression through, nested branches included', () => {
    const { code, out, err } = run(
      `const filter = { $or: [{ a: 1 }, { b: { $elemMatch: { c: 2 } } }] };
       prepareFilter(filter);
       const expr = { $cond: [{ $eq: ['$a', 1] }, { $add: [1, 2] }, [3]] };
       prepareExpression(expr);
       console.log(matchesFilter({ a: 1 }, filter), evaluateExpression(expr, { a: 1 }));
       matchesFilter({ a: 1 }, filter.$or[0]);`,
      true
    );
    assert.strictEqual(err, '');
    assert.strictEqual(out.trim(), 'true 3');
    assert.strictEqual(code, 0);
  });

  it('is off without the flag: nothing is recorded and nothing is refused', () => {
    const { code, out } = run(
      `console.log(matchesFilter({ a: 1 }, { a: 1 }), evaluateExpression({ $add: [1, 2] }, {}));`,
      false
    );
    assert.strictEqual(out.trim(), 'true 3');
    assert.strictEqual(code, 0);
  });
});
