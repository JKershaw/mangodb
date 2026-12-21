/**
 * Which `bson` major MangoDB's own copy is (MAN-70).
 *
 * `package.json` allows `^6.10.4 || ^7`. CI runs the suite on both: `test-mangodb` on the
 * lockfile tree (bson 6) and `test-bson7`, which installs bson 7 over it. A job that set out to
 * test bson 7 but got 6 (a lockfile or npm change) would pass and prove nothing, so each job names
 * the major it expects in `EXPECT_BSON_MAJOR` and this test fails when the installed copy is
 * another. Without the variable (a local run) the test only checks the range.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

/** The version of the package that `import 'bson'` resolves to from `src/`. */
function ownBsonVersion(): string {
  let dir = path.dirname(fileURLToPath(import.meta.resolve('bson')));
  for (;;) {
    const file = path.join(dir, 'package.json');
    if (fs.existsSync(file)) {
      const pkg = JSON.parse(fs.readFileSync(file, 'utf8')) as { name: string; version: string };
      if (pkg.name === 'bson') return pkg.version;
    }
    const parent = path.dirname(dir);
    assert.notStrictEqual(parent, dir, 'package.json of bson not found');
    dir = parent;
  }
}

describe('MangoDB’s own bson copy', () => {
  const major = Number(ownBsonVersion().split('.')[0]);

  it('is in the supported range (6.10.4 or later 6, or 7)', () => {
    const [maj, min, patch] = ownBsonVersion().split('.').map(Number);
    assert.ok(
      maj === 7 || (maj === 6 && (min! > 10 || (min === 10 && patch! >= 4))),
      `bson ${ownBsonVersion()}`
    );
  });

  it('is the major this job expects (EXPECT_BSON_MAJOR)', (t) => {
    const expected = process.env.EXPECT_BSON_MAJOR;
    if (expected === undefined || expected === '') {
      t.skip('EXPECT_BSON_MAJOR is not set');
      return;
    }
    assert.strictEqual(String(major), expected, `installed bson ${ownBsonVersion()}`);
  });
});
