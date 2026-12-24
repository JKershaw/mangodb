/**
 * The CI rules (MAN-62, finding-5328dff9 and finding-32d8af11), checked line by line so the
 * test needs no YAML parser:
 *  - every `uses:` in a workflow is pinned to a full commit SHA, with a version comment;
 *  - ci.yml grants the token read-only access at the top level;
 *  - ci.yml runs on a schedule, and only the MongoDB-backed jobs run on it;
 *  - release.yml publishes a tagged version with OIDC, only from the job a person approves;
 *  - Dependabot watches both npm and github-actions.
 *
 * It runs in plain `npm test` with no MongoDB. It is a guard on the files, not a model of
 * GitHub: the green CI run itself is the proof the workflow works.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { readFileSync, readdirSync } from 'node:fs';

const root = new URL('../../', import.meta.url);
const workflowDir = new URL('.github/workflows/', root);
const ci = readFileSync(new URL('ci.yml', workflowDir), 'utf8');
const dependabot = readFileSync(new URL('.github/dependabot.yml', root), 'utf8');

/** The `uses:` lines of a workflow, as written (comments after the value kept). */
function usesLines(text: string): string[] {
  return text.split('\n').filter((line) => /^\s*(-\s+)?uses:/.test(line));
}

/** The block of a top-level job: its lines up to the next job (two-space key) or EOF. */
function jobBlock(text: string, job: string): string {
  const lines = text.split('\n');
  const start = lines.findIndex((l) => l === `  ${job}:`);
  assert.notStrictEqual(start, -1, `job ${job} not found in ci.yml`);
  let end = lines.length;
  for (let i = start + 1; i < lines.length; i++) {
    if (/^ {2}[\w-]+:\s*$/.test(lines[i])) {
      end = i;
      break;
    }
  }
  return lines.slice(start, end).join('\n');
}

describe('workflow actions are pinned', () => {
  const files = readdirSync(workflowDir).filter((f) => /\.ya?ml$/.test(f));

  it('finds at least one workflow with actions to check', () => {
    assert.ok(files.length > 0);
    assert.ok(usesLines(ci).length > 0);
  });

  for (const file of files) {
    it(`${file}: every uses: is a 40-hex SHA with a version comment`, () => {
      const text = readFileSync(new URL(file, workflowDir), 'utf8');
      for (const line of usesLines(text)) {
        const value = line.replace(/^\s*(-\s+)?uses:\s*/, '');
        // Local actions (./path) are in the repo itself and cannot be pinned.
        if (value.startsWith('./')) continue;
        assert.match(
          value,
          /^[\w.-]+\/[\w./-]+@[0-9a-f]{40}\s+#\s*v\d+(\.\d+){0,2}\s*$/,
          `not pinned by SHA with a "# vX.Y.Z" comment: ${line.trim()}`
        );
      }
    });
  }
});

describe('ci.yml', () => {
  it('has a top-level permissions: contents: read', () => {
    assert.match(ci, /^permissions:\n {2}contents: read\n/m);
  });

  it('declares no write permission anywhere', () => {
    assert.doesNotMatch(ci, /:\s*write\s*$/m);
  });

  it('runs on a weekly schedule', () => {
    assert.match(ci, /^ {2}schedule:\n {4}- cron: '[^']+'/m);
  });

  it('runs only the MongoDB-backed jobs on the schedule', () => {
    const jobs = [...ci.matchAll(/^ {2}([\w-]+):\s*$/gm)]
      .map((m) => m[1])
      // `on:` children (push, pull_request, schedule) share the indent; keep the jobs.
      .filter((name) => jobBlock(ci, name).includes('runs-on:'));
    assert.deepStrictEqual(jobs.sort(), [
      'fuzz-tests',
      'test-bson7',
      'test-mangodb',
      'test-mongodb',
      'type-tests',
      'typecheck',
    ]);
    const scheduled = jobs.filter(
      (name) => !jobBlock(ci, name).includes("if: github.event_name != 'schedule'")
    );
    assert.deepStrictEqual(scheduled.sort(), ['fuzz-tests', 'test-mongodb']);
  });

  it('lets only the MangoDB-only job skip the dual-target fuzz tests', () => {
    // Under CI=true the harness fails a dual-target test with no MONGODB_URI; test-mangodb
    // has no MongoDB by design, so it opts out explicitly. No other job may.
    for (const name of ['test-mongodb', 'fuzz-tests', 'typecheck', 'type-tests']) {
      assert.doesNotMatch(jobBlock(ci, name), /FUZZ_ALLOW_SKIP/, `${name} must not opt out`);
    }
    assert.match(jobBlock(ci, 'test-mangodb'), /FUZZ_ALLOW_SKIP: true/);
    assert.match(jobBlock(ci, 'test-bson7'), /FUZZ_ALLOW_SKIP: true/);
  });

  it('names the bson major each MangoDB-only job must run on (MAN-70)', () => {
    // test/unit/own-bson.test.ts fails when the installed major differs, so test-bson7 cannot
    // pass on bson 6 and test-mangodb cannot pass on 7. test-bson7 also installs bson 7 first.
    assert.match(jobBlock(ci, 'test-mangodb'), /EXPECT_BSON_MAJOR: 6$/m);
    assert.match(jobBlock(ci, 'test-bson7'), /EXPECT_BSON_MAJOR: 7$/m);
    assert.match(jobBlock(ci, 'test-bson7'), /npm install --no-save bson@\^7/);
  });

  it('runs the MongoDB jobs on the tracked server minor (MAN-70)', () => {
    for (const name of ['test-mongodb', 'fuzz-tests']) {
      assert.match(jobBlock(ci, name), /image: mongo:8\.3\b/, `${name} must use mongo:8.3`);
    }
    assert.doesNotMatch(ci, /mongo:8\.2/);
  });
});

describe('release.yml', () => {
  // Read in each test, so a missing file fails these tests and not the whole module. The file
  // name and the environment name are part of the contract: npm's trusted publisher names both.
  const release = () => readFileSync(new URL('release.yml', workflowDir), 'utf8');

  it('runs on a pushed v* tag and on nothing else', () => {
    assert.match(release(), /^on:\n {2}push:\n {4}tags: \['v\*'\]\n\n/m);
  });

  it('publishes only from the job that waits for approval, after the build job', () => {
    const publish = jobBlock(release(), 'publish');
    assert.match(publish, /^ {4}needs: build$/m);
    assert.match(publish, /^ {4}environment: npm$/m);
    assert.match(publish, /run: npm publish /);
    assert.doesNotMatch(jobBlock(release(), 'build'), /npm publish/);
  });

  it('gives the OIDC token to the publish job alone, and no other write access', () => {
    assert.match(release(), /^permissions:\n {2}contents: read\n/m);
    const writes = (text: string) => (text.match(/[\w-]+: write\b/g) ?? []).sort();
    assert.deepStrictEqual(writes(release()), ['id-token: write']);
    assert.deepStrictEqual(writes(jobBlock(release(), 'publish')), ['id-token: write']);
  });

  it('runs no dependency or repository code next to the OIDC token', () => {
    assert.doesNotMatch(jobBlock(release(), 'publish'), /npm (ci|install|run|test)|checkout@/);
  });

  it('holds no npm token', () => {
    assert.doesNotMatch(release(), /secrets\.|NODE_AUTH_TOKEN|NPM_TOKEN/);
  });

  it('checks the tag and runs the whole suite before it packs', () => {
    const build = jobBlock(release(), 'build');
    const steps = ['GITHUB_REF_NAME', 'run: npm run prepublishOnly', 'run: npm pack'];
    const at = steps.map((step) => build.indexOf(step));
    assert.ok(!at.includes(-1), `missing one of ${steps.join(', ')}`);
    assert.deepStrictEqual(
      at,
      [...at].sort((a, b) => a - b)
    );
  });

  it('does not restore a cache into a release build', () => {
    assert.doesNotMatch(release(), /^\s*cache:/m);
  });
});

describe('dependabot.yml', () => {
  for (const ecosystem of ['npm', 'github-actions']) {
    it(`watches ${ecosystem}`, () => {
      assert.match(dependabot, new RegExp(`package-ecosystem: ['"]?${ecosystem}['"]?`));
    });
  }

  it('keeps the mongodb driver on its current major until the driver-7 ticket lands', () => {
    assert.match(dependabot, /dependency-name: ['"]?mongodb['"]?/);
    assert.match(dependabot, /version-update:semver-major/);
  });
});
