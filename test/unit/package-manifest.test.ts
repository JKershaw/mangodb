/**
 * What `package.json` must keep promising (MAN-70, finding-5540cb15 and finding-ee6525b6).
 *
 * Harbour installs MangoDB from GitHub (`github:JKershaw/mangodb#<ref>`), where `dist/` is not
 * committed: the install runs `prepare`, which must build, and the `default` export condition
 * lets `require()` resolve the package (MAN-51). `files` lists what the registry package ships,
 * and a file it lists must exist. Each is easy to "tidy" away, so each is pinned here.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const pkg = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8')) as {
  scripts: Record<string, string>;
  exports: Record<string, Record<string, string>>;
  files: string[];
  dependencies: Record<string, string>;
};

describe('package.json', () => {
  it('prepare builds, so a GitHub install has dist/', () => {
    assert.match(pkg.scripts.prepare!, /\bnpm run build\b/);
  });

  it('exports "." has a default condition equal to the import target', () => {
    const entry = pkg.exports['.']!;
    assert.ok(entry.default, 'exports["."].default is missing');
    assert.strictEqual(entry.default, entry.import);
  });

  it('files lists dist and CHANGELOG.md, and every listed file exists in the repo or is built', () => {
    assert.ok(pkg.files.includes('dist'));
    assert.ok(pkg.files.includes('CHANGELOG.md'));
    for (const file of pkg.files.filter((f) => f !== 'dist')) {
      assert.ok(fs.existsSync(path.join(root, file)), `${file} is listed in files but missing`);
    }
  });

  it('CHANGELOG.md has an Unreleased section and the current version', () => {
    const changelog = fs.readFileSync(path.join(root, 'CHANGELOG.md'), 'utf8');
    assert.match(changelog, /^## \[Unreleased\]$/m);
    assert.match(changelog, /^## \[0\.2\.0\] - \d{4}-\d{2}-\d{2}$/m);
  });

  it('bson is supported on 6.10.4 and later 6, and on 7', () => {
    assert.strictEqual(pkg.dependencies.bson, '^6.10.4 || ^7');
  });
});
