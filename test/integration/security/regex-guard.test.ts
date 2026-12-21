/**
 * Regex backtracking guard (MAN-60, finding-3ee5bf5a). MangoDB only: mongod has no such guard
 * (it accepts the pattern and fails only if PCRE's match limit trips), so there is nothing to
 * compare against.
 *
 * `^(a+)+$` on thirty `a`s and a `!` holds a JavaScript regex engine for longer than anyone
 * waits (27 characters took about 0.9 s, 30 did not finish in 25 s). Each entry point that
 * compiles a caller's pattern must refuse it with `UnsafeRegexError`, quickly.
 *
 * The hostile case runs in a child process with a timeout: if a guard regresses, the child
 * hangs and is killed, so the test fails instead of wedging the whole run.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { createTestClient, isMongoDBMode, type TestClient } from '../../test-harness.ts';

const execFileAsync = promisify(execFile);
const indexUrl = pathToFileURL(
  fileURLToPath(new URL('../../../src/index.ts', import.meta.url))
).href;

const EVIL = '^(a+)+$';
const SUBJECT = 'a'.repeat(30) + '!';

/** One operation per entry point that compiles a caller's pattern. */
const ENTRY_POINTS: Array<{ name: string; code: number; run: string }> = [
  {
    name: '$regex',
    code: 51091,
    run: `col.find({ s: { $regex: pattern } }).toArray()`,
  },
  {
    name: '$regex with options',
    code: 51091,
    run: `col.find({ s: { $regex: pattern, $options: 'i' } }).toArray()`,
  },
  {
    name: '$regexMatch',
    code: 51111,
    run: `col.aggregate([{ $project: { m: { $regexMatch: { input: '$s', regex: pattern } } } }]).toArray()`,
  },
  {
    name: '$regexFind',
    code: 51111,
    run: `col.aggregate([{ $project: { m: { $regexFind: { input: '$s', regex: pattern } } } }]).toArray()`,
  },
  {
    name: '$regexFindAll',
    code: 51111,
    run: `col.aggregate([{ $project: { m: { $regexFindAll: { input: '$s', regex: pattern } } } }]).toArray()`,
  },
  {
    name: '$jsonSchema pattern',
    code: 51091,
    run: `col.find({ $jsonSchema: { properties: { s: { bsonType: 'string', pattern } } } }).toArray()`,
  },
  {
    name: '$jsonSchema patternProperties',
    code: 51091,
    run: `col.find({ $jsonSchema: { patternProperties: { [pattern]: { bsonType: 'string' } } } }).toArray()`,
  },
  {
    name: '$jsonSchema pattern with additionalProperties',
    code: 51091,
    run: `col.find({ $jsonSchema: { patternProperties: { [pattern]: {} }, additionalProperties: false } }).toArray()`,
  },
];

describe('Regex guard (MangoDB)', { skip: isMongoDBMode() }, () => {
  describe('refuses a nested unbounded quantifier quickly', () => {
    for (const entry of ENTRY_POINTS) {
      it(`${entry.name}: ${EVIL} on 30 characters`, async () => {
        const script = `
          import { MangoClient } from ${JSON.stringify(indexUrl)};
          import { mkdtemp, rm } from 'node:fs/promises';
          import { tmpdir } from 'node:os';
          import { join } from 'node:path';
          const dir = await mkdtemp(join(tmpdir(), 'regex-guard-'));
          const client = new MangoClient(dir);
          await client.connect();
          const col = client.db('d').collection('c');
          // The key is the subject too, so patternProperties has something to match.
          await col.insertOne({ s: ${JSON.stringify(SUBJECT)}, [${JSON.stringify(SUBJECT)}]: 'x' });
          const pattern = ${JSON.stringify(EVIL)};
          const started = performance.now();
          let name = null, code = null, message = null;
          try { await ${entry.run}; } catch (e) { name = e.name; code = e.code; message = e.message; }
          const ms = performance.now() - started;
          await client.close();
          await rm(dir, { recursive: true, force: true });
          console.log(JSON.stringify({ name, code, message, ms }));
        `;
        const { stdout } = await execFileAsync(
          process.execPath,
          ['--experimental-strip-types', '--no-warnings', '--input-type=module', '-e', script],
          { timeout: 20_000, killSignal: 'SIGKILL' }
        );
        const out = JSON.parse(stdout.trim().split('\n').pop()!) as {
          name: string | null;
          code: number | null;
          message: string | null;
          ms: number;
        };
        assert.strictEqual(out.name, 'UnsafeRegexError', `got ${out.name}: ${out.message}`);
        assert.strictEqual(out.code, entry.code);
        assert.match(out.message ?? '', /nested unbounded quantifier/);
        assert.ok(out.ms < 1000, `took ${out.ms} ms`);
      });
    }
  });

  describe('still runs safe patterns', () => {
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

    const CASES: Array<[pattern: string, subject: string, matches: boolean]> = [
      ['^a+b+$', 'aaabb', true],
      ['^a+b+$', 'aaa', false],
      ['(ab){1,3}', 'xababx', true],
      ['(ab){1,3}', 'xaax', false],
      ['[(a+)+]', 'q+q', true],
      ['\\(a+\\)+', '(aa))', true],
      ['\\(a+\\)+', 'aa', false],
      ['(foo|bar)+', 'xbarfoo', true],
      ['^\\d{3}-\\d{4}$', '555-1234', true],
      ['^\\d{3}-\\d{4}$', '5555-123', false],
    ];

    for (const [pattern, subject, matches] of CASES) {
      it(`${pattern} on ${JSON.stringify(subject)} -> ${matches}`, async () => {
        const col = client.db(dbName).collection(`safe_${Math.random().toString(36).slice(2)}`);
        await col.insertOne({ s: subject });
        // $regex
        assert.strictEqual(
          (await col.find({ s: { $regex: pattern } }).toArray()).length,
          matches ? 1 : 0
        );
        // $regexMatch
        const [viaMatch] = await col
          .aggregate([
            { $project: { _id: 0, m: { $regexMatch: { input: '$s', regex: pattern } } } },
          ])
          .toArray();
        assert.strictEqual(viaMatch.m, matches);
        // $regexFind
        const [viaFind] = await col
          .aggregate([{ $project: { _id: 0, m: { $regexFind: { input: '$s', regex: pattern } } } }])
          .toArray();
        assert.strictEqual(viaFind.m !== null, matches);
        // $jsonSchema pattern
        const viaSchema = await col
          .find({ $jsonSchema: { properties: { s: { bsonType: 'string', pattern } } } })
          .toArray();
        assert.strictEqual(viaSchema.length, matches ? 1 : 0);
      });
    }
  });
});
