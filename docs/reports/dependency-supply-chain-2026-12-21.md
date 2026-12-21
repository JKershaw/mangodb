# Dependency & Supply-Chain Review — 2026-12-21

Task: MAN-58, the **first** Dependency & Supply-Chain Review, so this is the **baseline** the next run measures against. No earlier report exists (`ls docs/reports` shows four reports, none dependency; `git log --all -- 'docs/reports/dependency*'` is empty). Review only: no code, dependency, lockfile, config or secret changed, no version bump, no publish, no follow-up task minted. (The operator note says "fix what this finds"; the same block forbids editing code, dependencies or the lockfile and says a remediation is a finding handed on, and `decision-6fc84b55` scopes the ticket to "just the task". The fixes therefore travel as project findings, below, and reach the code through review and merge of their own changes.)

## Summary

`@jkershaw/mangodb` keeps its minimal-runtime promise: **one runtime dependency, `bson`; `src/` imports only `bson` and Node built-ins; no vendored code; the published tarball carries no `node_modules`; `npm audit --omit=dev` is clean.** The lockfile is trustworthy: it resolves cleanly against the manifest, `npm install --package-lock-only` over it reproduces it byte for byte, there is one registry host, every one of the 260 entries has a `sha512` integrity, and there is no `git+`, `file:`, URL spec, override or deprecated package. Nothing was added to the tree since 0.2.0 (0 new packages, 0 direct dependencies added or removed).

What the review found is one place where the runtime dependency's range meets the ecosystem, and, on the development side of the line, what still reaches contributors, CI, anyone who installs from GitHub and the publish path:

- **`bson ^6.10.4` meets an ecosystem that has moved to bson 7.** An ObjectId from a bson 7 copy (what the current `mongodb` driver, 7.10.1, produces; the docs tell users to import `ObjectId` from `mongodb`) is silently not recognised: insert it, then find it by the same id, and you get `null`.
- **An unused devDependency, `mongodb-memory-server`, downloads a 140 MB `mongod` in its postinstall** on every `npm ci` in all five CI jobs, every contributor install and every `github:` install, and drags in 28 packages of its own, among them a second `bson` (7.0.0).
- **The publish path has no provenance and the repository has no guard rails**: `0.2.0` was published from a local machine (no attestation, one maintainer), `main` is unprotected and Dependabot alerts are off. Found by the second read; filed to John as it concerns his own systems.
- **CI has no pinning or update policy**: 12 mutable references (3 distinct), no Dependabot or Renovate, and a lockfile that has not moved since 0.1.1.

| # | Severity | Area | Finding | Breaks / blocks / safety | Record |
|---|---|---|---|---|---|
| 1 | **Medium** | storage (instanceof sites) with packaging (`dependencies.bson`) | `bson ^6.10.4` vs bson 7 in the ecosystem: a bson 7 ObjectId is silently not matched (`findOne` by the inserted id returns `null`, `$ne` keeps the row) | Breaks something (silent wrong results) | `finding-3662e016` (revised, was "does not break anything today") |
| 2 | **Medium** | packaging (`package.json`); `package-lock.json` unmapped | Unused `mongodb-memory-server` runs a postinstall that downloads a 140 MB `mongod` on every dev-tree install, CI job and `github:` install; owns 28 exclusive packages incl. a second `bson` | Touches safety (install-time code, a fetched binary); blocks work (a 140 MB download in each of 5 CI jobs, not timed) | `finding-1bb39ed3` (new) |
| 3 | Low | unmapped (repository settings, publish path) | `0.2.0` was published from a local machine with no provenance attestation; `main` has no branch protection or ruleset; Dependabot alerts and security updates are off; one maintainer | Touches safety (provenance of what consumers install) | `finding-ebcc6623` (to John, new) |
| 4 | Low | test-harness (`ci.yml`); lockfile and repo root unmapped | 12 mutable CI references (3 distinct), no `permissions:` block (mitigated by a read-only repo default), no update automation, lockfile frozen since 0.1.1 | Touches safety (CI provenance) | `finding-5328dff9` (new) |
| 5 | Low | packaging (`package.json` `prepare`) | A `github:` install runs `husky && npm run build` three times and, with it, the dev tree's install scripts (see 2) | Touches safety (install-time execution surface) | `finding-5540cb15` (revised) |
| 6 | Info | packaging / unmapped | `eslint-plugin-prettier` declared, never imported; `@types/node ^25` ahead of `engines >=22`; `tsd` alone owns 99 transitive packages; 96 source maps ship without their sources; 12 dev-only advisories, 3 left after a fresh resolve | Report only | none (not filed: nothing breaks, blocks or touches safety) |

Severity is by blast radius to people outside the repo first: 1 changes a consumer's query results, so it ranks above 2, which changes what runs on a contributor's or CI's machine (the cold second read, below, argued for that order and it is adopted); 3, 4 and 5 are provenance and policy. The raw advisory count (12) is not a headline: all 12 sit in dev tooling and none reaches `dist/` or a consumer (section "CVEs, triaged").

## Measured commit and commands

- **Commit measured:** `1b90e1c48c0a26a1f0cfdd412021acc522826203` (`main`, "MAN-57: Security Review report (2026-12-21) (#65)"), clean tree, Node v25.9.0 and npm 11.12.1 locally (CI uses Node 22). Every command below ran at that commit; anything that could write a manifest or lockfile ran on a copy of `package.json` and `package-lock.json` in the scratchpad (`git status --porcelain` in the repo was empty after each run).
- **Measured two ways.** Against the **0.2.0 tag** (`v0.2.0` = `7ac19e0`, the last published state) and against **HEAD**. The tags that exist are `v0.1.0` (`60188f0`) and `v0.2.0`; 0.1.1 and 0.1.4 are untagged, so `1d54db0` ("bump version to 0.1.1") stands for 0.1.1 and `bfcf4d3` ("Bump version to 0.1.4") did not touch the lockfile.

| Command | Result |
|---|---|
| `npm ci --dry-run --ignore-scripts` (copy) | resolves; "added 260 packages" |
| `npm ls --omit=dev --all` | `@jkershaw/mangodb@0.2.0` → `bson@6.10.4`, nothing else |
| `npm ls --all` | exit 0; 18 lines match `UNMET`, all `UNMET OPTIONAL DEPENDENCY` (optional peers such as `kerberos`, `snappy`, `jiti`; not installed by design); no `invalid`, `missing` or `extraneous` |
| `npm install --package-lock-only --ignore-scripts` over the committed lockfile (copy) | lockfile **identical** to the committed one |
| same, with the lockfile removed (copy) | fresh resolve: 180 packages same version, 74 newer in range, 7 only in the committed file, 26 only in the fresh one; same `lockfileVersion` 3, same top-level keys; **0** packages with the same version and a different `integrity` |
| `npm audit` / `npm audit --omit=dev` (copy) | 12 advisories (5 moderate, 5 high, 2 critical) / **0** |
| `npm audit` after a fresh resolve (copy) | 3 (all critical: `mongodb`, `mongodb-memory-server`, `-core`) |
| `npm pack --dry-run --json` | `@jkershaw/mangodb@0.2.0`, 195 files, 300 114 bytes packed, 1 517 042 unpacked |
| `npm run typecheck` | exit 0 |
| `npm run lint` | exit 0 |
| `npm test` (MangoDB mode) | 2 556 tests, 2 555 pass, 0 fail, 1 skipped, 18.5 s |
| `npm install github:JKershaw/mangodb#1b90e1c… --foreground-scripts` (scratch consumer, download dir redirected) | succeeded in 21 s; `prepare` ran 3 times; a 140 MB `mongod-arm64-darwin-8.2.1` landed in the download dir |
| registry reads: `npm view <pkg> time.created dist-tags.latest maintainers`, `api.npmjs.org/downloads/point/last-week/<pkg>`, `gh api` for the repo's workflow-token default and the actions' latest releases | read-only; results in the sections below |

## Scope audit: what was added to the ticket's list

The ticket's seven areas were all run. Added from "audit the scope": the second `bson` copy and the `bson` range against what the driver and registry have moved to (which produced finding 1); per-direct-dependency transitive closure (growth owner, and exclusive packages); `engines` of every locked package against Node 22; peer ranges; licences of the resolved tree; whether `dist/` embeds or re-exports a dependency; source maps in the tarball; the `github:` install path executed for real in a scratch project; CI actions and service image provenance, the repo's default workflow token; install text in the README and docs; `.env*` tracking; `rg` for vendored or bundled code and for TODO markers. Prior findings read first: all 72 open project findings, filtered for dependencies, packaging, CI, lockfile, `bson`, Node, husky, memory-server, permissions.

## CVEs, triaged (not headlined)

`npm audit --omit=dev` is clean; the runtime tree is `bson@6.10.4` and nothing else. All 12 advisories are in dev tooling. By reachability:

| Package (advisories) | Path | Does vulnerable code see untrusted input? |
|---|---|---|
| `mongodb` 6.21.0 (critical: SRV validation, timeout reply exposure, OIDC; direct, range "3.3.3 – 7.9.0-dev", fix is 7.10.1, a major) | test harness and fuzz harness (`test/test-harness.ts`, `test/fuzz/fuzz-harness.ts`, `test/cleanup-atlas.js`) | Connects to CI's own `localhost` `mongod`, or to the contributor's Atlas URI from the git-ignored `.env.mongodb`. No untrusted server in the loop. Not shipped. |
| `cross-spawn` 7.0.6 (critical, Windows only) | eslint, husky chain | Windows argument handling for commands the tools build themselves. CI is Linux. |
| `minimatch`, `brace-expansion`, `picomatch`, `js-yaml`, `ajv`, `flatted`, `semver`, `humanfs` (5 high, 4 moderate) | eslint, typescript-eslint, tsd, read-pkg | ReDoS or CPU cost on patterns, YAML or JSON the repo itself controls (lint globs, config, cache). A hostile pull request could in principle ship a pathological config; CI runs it in a throw-away runner with a read-only token. |
| `follow-redirects`, `yauzl` (moderate) | `mongodb-memory-server-core` | Fetch and unzip the mongod download from `fastdl.mongodb.org`: the only place network input meets a vulnerable parser, and it exists only because of the unused dependency (finding 2). |

After a fresh resolve of the same manifest 9 of the 12 disappear (they are lockfile staleness, covered by finding 4); the 3 that remain are `mongodb` (a major bump, and see finding 1 for what that does) and `mongodb-memory-server` with its `-core` (finding 2).

## Lockfile integrity and unexpected diffs — clean

- `package-lock.json` at HEAD: `lockfileVersion` 3, 261 entries (the root plus 260), root `version` 0.2.0 matches `package.json`.
- Registry hosts: `registry.npmjs.org` ×260, nothing else; every `resolved` is an `https` `…/-/<name>-<version>.tgz`; no `git+`, `file:`, `link`, URL or tarball spec.
- Integrity: all 260 entries have `sha512-`; none `sha1-` or missing.
- No `overrides`, no `resolutions`, no `deprecated` marker anywhere in the tree, no `peer: true` stragglers.
- Key order is sorted exactly as npm writes it; regeneration over the lockfile is byte-identical (above), so no sign of hand editing.
- History: `git log --follow` shows 13 commits touching the lockfile, all with package-manager-shaped diffs (largest: `739d323` ESLint/Prettier +1 486, `c8feeee` tsd +1 220, `a4778bd` Atlas test support +499, `f4cd98c` fast-check +41). `1d54db0` removed seven `peer: true` flags (an npm re-resolve). The last edit, `7ac19e0`, changed only the two `version` lines. **The package set has not changed since 0.1.1**, and `package.json` changed by 3 lines since 0.2.0 (`prepare` and an `exports` `default` condition, MAN-51), neither a dependency.
- Duplicated names (21): all but two are dev-only major splits (`semver` ×3, `type-fest` ×4, `minimatch`, `brace-expansion`, `picomatch`, `find-up`, …). The two that matter: **`bson` 6.10.4 (root, runtime) and 7.0.0 (under `mongodb-memory-server-core`, dev)**, and **`mongodb` 6.21.0 (test driver) and 7.0.0 (under `mongodb-memory-server-core`)**. The runtime tree has one copy; the second `bson` exists only because of finding 2.

## Direct dependencies and newly introduced packages

**New since 0.2.0: none** (no direct dependency added or removed; no lockfile package added or removed). Baseline for the whole direct set, registry read on 2026-12-21:

| Package | Range | Created | Maintainers | Last-week downloads | Note |
|---|---|---|---|---|---|
| `bson` (runtime) | `^6.10.4` | 2011-04 | 2 (MongoDB) | 23.5 M | resolved 6.10.4; latest is 7.4.0 (finding 1) |
| `mongodb` | `^6.21.0` | 2011-06 | 2 (MongoDB) | 22.7 M | latest 7.10.1 |
| `mongodb-memory-server` | `^11.0.1` | 2017-05 | 2 | 3.25 M | unused; install script (finding 2) |
| `fast-check` | `^4.5.2` | 2017-12 | 1 | 66.2 M | latest 5.0.1 |
| `tsd` | `^0.33.0` | 2012-10 | 2 (sindresorhus) | 0.64 M | 99 exclusive transitives |
| `husky` | `^9.1.7` | 2014-06 | 1 | 56.5 M | |
| `eslint-plugin-prettier` | `^5.5.4` | 2017-01 | 6 | 38.6 M | unused (info) |
| `eslint-config-prettier` | `^10.1.8` | 2017-01 | 3 | 73.5 M | used |
| `eslint`, `@eslint/js`, `typescript-eslint`, `prettier`, `typescript`, `@types/node` | see manifest | 2013–2023, 2019 | 1–11, all org-owned or well known | — | `typescript` latest is 7.1.2, outside `typescript-eslint`'s peer range `<6.0.0` (the `^5.7.2` range keeps it at 5.9.3) |

No direct dependency is young, none is a near-name of a popular package (all are the canonical names), and none is a plausible hallucinated name. Transitives named in the ticket: `@humanfs/node` and `@humanfs/core` (created 2024-01, one maintainer), `yauzl` (2014, two), `flatted` (2018, one), `new-find-package-json` (2021, one, the `mongodb-memory-server` maintainer), `async-mutex` (2016, one), `pend`, `buffer-crc32`, `spdx-exceptions`: none recent, none renamed. The single-maintainer ones (`flatted`, `async-mutex`, `new-find-package-json`, `pend`) are dev-only and `new-find-package-json` and `async-mutex` go with finding 2.

## Dependency-tree growth

| Ref | Lockfile packages | Runtime / dev | Direct runtime / dev | Install-script packages |
|---|---|---|---|---|
| `v0.1.0` (`60188f0`) | 159 | 1 / 158 | 1 / 11 | 1 |
| 0.1.1 (`1d54db0`, stand-in; 0.1.4 `bfcf4d3` left the lockfile untouched) | 260 | 1 / 259 | 1 / 13 | 1 |
| `v0.2.0` (`7ac19e0`) | 260 | 1 / 259 | 1 / 13 | 1 |
| HEAD (`1b90e1c`) | 260 | 1 / 259 | 1 / 13 | 1 |

All of the growth (+101) landed in one release, 0.1.0 → 0.1.1, with `tsd` (`c8feeee`) and `fast-check` (`f4cd98c`); it has been flat since. **Where it concentrates** (closure of each direct dependency, and the part no other direct dependency also needs): `tsd` 117 / **99 exclusive**; `typescript-eslint` 105 / 18; `eslint-plugin-prettier` 92 / 5; `eslint` 85 / 0 (shared with the others); `mongodb-memory-server` 45 / **28**; `mongodb` 12 / 3; `fast-check` 2 / 2; `@types/node` 2 / 2; `husky` 1 / 1; `bson` 1 / 0. So `tsd` (one script, `test:types`) owns 38% of the lockfile, and the unused `mongodb-memory-server` owns 11%. The runtime surface did not grow at all; the dev surface grew once and is stable. That is a measured trend, not a finding: nothing breaks and nothing in it is unjustified except what findings 2 and 6 name.

## Install-time and CI-time execution

- **Packages with an install script: 1**, `mongodb-memory-server@11.0.1` (`postinstall: node ./postinstall.js`, a devDependency). Its script calls `postInstallEnsureBinary(undefined, true)` in `mongodb-memory-server-core`, which **uses the network**: it downloads mongod 8.2.1 from `https://fastdl.mongodb.org` and compares it with an MD5 fetched from the same host (`MD5_CHECK` default true). It is skipped only if `MONGOMS_DISABLE_POSTINSTALL` or `MONGOMS_SYSTEM_BINARY` is set. Proven by running it (finding 2). Nothing else in the 260 packages declares `hasInstallScript`.
- **Project lifecycle scripts:** `prepare` = `husky && npm run build` (runs on a git-checkout install and for `github:` installs, not for registry installs: `docs/areas/packaging.md`, MAN-51); `prepublishOnly` = `clean && build && test`; `.husky/pre-commit` = `npm run precommit` = `tsc`. Hooks are installed by `husky` setting `core.hooksPath`; `.husky/_` is generated and git-ignored via the husky default. In the scratch `github:` install, `prepare` ran three times (finding 5).
- **CI** (`.github/workflows/ci.yml`): `npm ci` in all 5 jobs (the lockfile is honoured everywhere in CI; docs install text uses `npm install @jkershaw/mangodb` for consumers and `npm ci` in the CI examples, README line 18 and `docs/TESTING.md`, `docs/MIGRATION.md`). Mutable references: `actions/checkout@v4` ×5, `actions/setup-node@v4` ×5, `mongo:8.2` ×2 = **12 references, 3 distinct**. No `permissions:` block; the repository's default workflow token is `read` (`gh api …/actions/permissions/workflow` gives `default_workflow_permissions: read`, `can_approve_pull_request_reviews: false`). The workflows read no secret. `mongo:8.2` is a deliberate minor pin (`docs/areas/test-harness.md`, MAN-46) and is reported as such, not as a defect. Triggers (`push`/`pull_request` only) are `finding-32d8af11`'s.

## Declared vs used — mechanical result

`rg` over every non-relative import specifier:

- `src/`: **`bson` (8 imports) and Node built-ins (`node:crypto`, `node:fs`, `node:fs/promises`, `node:path`, `node:stream`) only.** No other package; no `require`, no dynamic `import(`.
- `test/` and `eslint.config.js`: `bson`, `mongodb`, `fast-check`, `tsd`, `@eslint/js`, `typescript-eslint`, `eslint-config-prettier`, `@jkershaw/mangodb` (the type tests importing the package itself), Node built-ins. All declared.
- Undeclared imports: **none.** Dev packages imported from `src/`: **none.**
- Declared and never imported: **`mongodb-memory-server`** (finding 2) and **`eslint-plugin-prettier`** (the ESLint config imports `eslint-config-prettier` only; Documentation already noted this). The others are CLIs or ambient (`eslint`, `prettier`, `husky`, `typescript`, `@types/node`).
- `dist/` imports exactly `bson` and the same Node built-ins; **`dist/` does not embed or re-export any dependency** (`rg "export .* from 'bson'"` over `src` and `dist` is empty). Five `.d.ts` files import types from `bson`, which is why it is a `dependency` and not a peer. The docs' claim that consumers get `bson` "only transitively" is not true: it is a direct dependency, and TROUBLESHOOTING.md:190 tells users to `import { ObjectId } from 'bson'`.
- `.env.mongodb` (Atlas credentials for `test:mongodb`) is git-ignored and not tracked (`git ls-files | rg -i '\.env'` is empty). No secret value was read or copied.

## The published artifact

`npm pack --dry-run` **of the HEAD working tree** (not the published 0.2.0, which `npm view` reports as 187 files with `prepare: "husky"` and no `exports.default`): 195 files: `LICENSE`, `README.md`, `package.json`, 48 `.js`, 48 `.d.ts`, **96 `.map`**. No `node_modules`, no `src/`, no tests, no `.env`. `CHANGELOG.md` is in `files` but not in the tarball because the file does not exist (`finding-ee6525b6`, unchanged). The maps total 601 419 bytes (40% of the unpacked size), carry **no `sourcesContent`**, and point at `../src/*.ts`, which is not shipped, so they cannot be followed by a consumer; they hold relative paths only (no absolute path or home directory; `rg '/Users/'` over `dist` maps is empty). A consumer sees `dependencies: { bson: ^6.10.4 }` and `engines.node >=22.0.0`. The shipped `.d.ts` files import Node types (`dist/cursor.d.ts`, `dist/gridfs.d.ts`: `node:fs`, `node:stream`), and `@types/node` is neither a dependency nor a peer, so a TypeScript consumer needs their own (info: normal for libraries, and `skipLibCheck` hides it in many projects). The `^6.10.4` range excludes bson 7 by design; whether that is right is finding 1.

## Licences — clean

Resolved tree (260): MIT 200, Apache-2.0 25, ISC 17, BSD-2-Clause 9, BSD-3-Clause 1, `(MIT OR CC0-1.0)` 4, 0BSD 1, CC0-1.0 1, CC-BY-3.0 1 (`spdx-exceptions`, data package), Python-2.0 1 (`argparse`). No copyleft, no `UNLICENSED`, none missing. The one runtime package, `bson`, is Apache-2.0, compatible with the repo's MIT licence; nothing is bundled, so no notice obligation arises from `dist/`. Everything outside MIT-style terms is dev-only.

## Engines and peers — clean

No locked package's `engines.node` excludes Node 22 (the strictest are `>=20.19.0`, `^18.18.0 || ^20.9.0 || >=21.1.0`, `>=18.18.0`). `typescript-eslint` and `@typescript-eslint/*` peer `typescript >=4.8.4 <6.0.0` and `eslint ^8.57.0 || ^9.0.0`; the manifest's `typescript ^5.7.2` (5.9.3) and `eslint ^9.39.2` sit inside. Not proven either way (info): `@types/node ^25.0.3` types the code against Node 25 APIs while `engines` promises 22 and CI runs Node 22 only, so a Node-24-only API used in `src/` would typecheck and fail only where a test reaches it. Locally Node 25 is used for the same tests. `engines >=22.0.0` is also looser than the dev scripts, which need `--experimental-strip-types` (Node 22.6+).

## Since 0.2.0 — where work landed

`git diff --stat 7ac19e0..HEAD -- package.json package-lock.json .github .husky`: `package.json | 5 +++--` (3 insertions, 2 deletions: `exports['.'].default`, `prepare`), nothing else. All 67 files changed between the tag and HEAD, by area (first match wins in `docs/areas/areas.json`):

| Area | Files | Which |
|---|---|---|
| packaging | 1 | `package.json` |
| errors | 10 | `src/errors.ts`, `src/bson-format.ts`, `src/aggregation/stage-errors.ts`, 7 under `test/integration/errors/` |
| storage | 6 | `src/collection.ts`, `src/cursor.ts`, `src/db.ts`, `src/document-utils.ts`, `src/gridfs.ts`, `src/stream-json.ts` |
| indexes | 2 | `src/index-manager.ts`, `src/query-analyzer.ts` |
| test-harness | 1 | `test/test-harness.ts` |
| unmapped | 47 | 26 other `src/` files (`src/aggregation/*`, `src/geo/*`, `src/schema/validator.ts`, `src/index.ts`, `src/query-matcher.ts`, `src/update-operators.ts`, `src/utils.ts`), 9 other `test/` files, 8 `docs/*` plus `docs/areas/*`, 4 `docs/reports/*` |

`package-lock.json`, `.github/` and `.husky/` did not change. The only non-relative import lines added under `src/` since the tag are `node:stream` and a `type` import from `bson` (`git diff 7ac19e0..HEAD -- src | rg "^\+.*(from|import\()\s*['\"][^./'\"]"`): no new package is imported.

## Findings

### 1. `bson ^6.10.4` meets bson 7: a bson 7 ObjectId is silently not recognised — Medium · storage with packaging · `finding-3662e016` (revised)

- **Area:** storage (`src/document-utils.ts`, `src/query-matcher.ts`, `src/index-manager.ts`, `src/collection.ts`, `src/gridfs.ts`) and packaging (`dependencies.bson`).
- **Breaks / blocks / safety:** breaks something, silently (no error, wrong result); no safety impact.
- **Evidence:** the appendix script, run against the built `dist/` with the two `bson` copies in the tree (6.10.4 root, 7.0.0 under `mongodb-memory-server-core`): with a bson 6 ESM-copy ObjectId (the one `src/` imports), `insertOne`/`findOne`/`$in`/`$ne` all behave; **with a bson 7 ObjectId, `findOne({_id: oid})` right after `insertOne({_id: oid})` returns `null`, `findOne` by a bson 6 ObjectId of the same hex returns `null`, `find({_id: {$in: [oid]}})` returns 0 documents, and `find({_id: {$ne: oid}})` returns the row it should exclude.** The cause is any foreign `bson` copy, not only major 7: an ObjectId imported from the repo's own `mongodb` 6.21.0 CJS entry (`node_modules/mongodb/lib/index.js`, loaded from an ESM script) is also not matched (`insertOne` then `findOne` by the same id returns `null`), while an ObjectId from `bson` (ESM) matches, so the CJS/ESM dual-package split is enough. `bson` latest is 7.4.0 and `mongodb` latest is 7.10.1 (depends on `bson ^7`); `docs/EXAMPLES.md:100,185,214` import `ObjectId` from `mongodb`, while `docs/TROUBLESHOOTING.md:190` imports it from `bson`. The existing record already said "an ObjectId from a second bson copy is handled by some paths and not others" and "does not break anything today"; this proves it breaks. The audit's own remedy for the test driver (`mongodb` critical → 7.10.1, a major) would put the project's dual-target tests in the same position.
- **Delta:** new (baseline). The range is unchanged since 0.1.0.
- **Smallest fix direction:** the record's own: one `isObjectIdValue` (`instanceof` or `_bsontype === 'ObjectId'`) used at every site, then a test with a bson 7 ObjectId; and a decision on the range (keep `^6.10.4` and document it, or admit 7).

### 2. Unused `mongodb-memory-server` downloads a 140 MB `mongod` on every dev-tree install — Medium · packaging · `finding-1bb39ed3` (new)

- **Area:** packaging (`package.json:73`); `package-lock.json` is unmapped.
- **Breaks / blocks / safety:** touches safety (install-time code and a fetched binary, integrity-checked only by an MD5 from the same host); blocks work (the download is part of each of the five CI jobs' `npm ci`; not timed here).
- **Evidence:** `rg -n 'mongodb-memory-server' --glob '!package-lock.json' --glob '!docs/reports/**' .` returns only `package.json:73`. `package-lock.json` `node_modules/mongodb-memory-server` has `hasInstallScript: true`; the package's `scripts` is `{ postinstall: 'node ./postinstall.js' }`; the script reaches `mongodb-memory-server-core/lib/util/postinstallHelper.js`, which sets `RUNTIME_DOWNLOAD=true` and calls `MongoBinary.getPath()`; the default version is `8.2.1` (`resolveConfig.js:52`) and the mirror `https://fastdl.mongodb.org`. A `github:` install in a scratch project (`MONGOMS_DOWNLOAD_DIR` redirected) left `mongod-arm64-darwin-8.2.1`, 140 MB, in the cache dir; on this machine `node_modules/.cache/mongodb-memory-server` is the same 140 MB. Closure: 45 packages, 28 exclusive: `mongodb-memory-server-core`, nested `mongodb@7.0.0`, `bson@7.0.0`, `mongodb-connection-string-url`, `follow-redirects`, `yauzl`, `tar-stream`, `streamx`, `https-proxy-agent`, `find-cache-dir`, `async-mutex`, `new-find-package-json`, `tslib`, and others.
- **Delta:** new (baseline). Present since before 0.1.0 (it is in the `v0.1.0` lockfile). Picks up Security Review finding 8, which noted it unused and handed the provenance question here.
- **Smallest fix direction:** remove the devDependency and regenerate the lockfile (a manifest change for its own PR); if it is kept, set `MONGOMS_DISABLE_POSTINSTALL=1` in CI and document it.

### 3. The publish path has no provenance and the repository has no guard rails — Low · unmapped · `finding-ebcc6623` (new, to John)

- **Area:** unmapped (GitHub repository settings and the npm publish path; `.github/` has no release workflow).
- **Breaks / blocks / safety:** touches safety (provenance of what consumers install); nothing breaks. Filed to the person, not the project, because it concerns their own systems. Found by the cold second read and re-verified by the author of this report.
- **Evidence:** `npm view @jkershaw/mangodb@0.2.0 dist.attestations` is empty (registry signatures only), `dist.fileCount` 187; `npm view @jkershaw/mangodb maintainers` lists one maintainer; `ls .github` is `workflows`, containing `ci.yml` only, so `prepublishOnly` runs on a local machine; `gh api repos/JKershaw/mangodb/branches/main/protection` is 404 "Branch not protected", `…/rulesets` is `[]`, `…/vulnerability-alerts` is 404, `security_and_analysis.dependabot_security_updates` is `disabled`. Clean: secret scanning and push protection are enabled; the default workflow token is read-only; a second reader rebuilt the `v0.2.0` tag with `tsc` and `diff -rq` against the published `dist` was silent.
- **Delta:** new (baseline).
- **Smallest fix direction:** the owner's call: publish from CI with `npm publish --provenance`, a ruleset on `main` requiring the CI checks, Dependabot alerts and security updates on.

### 4. CI has no pinning or update policy — Low · test-harness · `finding-5328dff9` (new)

- **Area:** test-harness (`.github/workflows/ci.yml`); `package-lock.json` and the repo root (no Dependabot/Renovate file) are unmapped.
- **Breaks / blocks / safety:** touches safety (CI provenance): `npm ci` runs every lifecycle script of 260 packages through unpinned actions. Exposure is bounded by a read-only default token and no secrets in the workflows.
- **Evidence:** `rg -n 'uses: |image: ' .github/workflows/ci.yml`: `actions/checkout@v4` ×5, `actions/setup-node@v4` ×5, `mongo:8.2` ×2. Latest releases read on 2026-12-21: `actions/checkout` v7.0.1, `actions/setup-node` v7.2.0. `ls .github` shows `workflows` only; no `.npmrc`, `.nvmrc` or `.node-version` (the Node version is `'22'` in the workflow). A fresh resolve of the unchanged manifest moves 74 of 254 shared packages and clears 9 of 12 advisories.
- **Delta:** new (baseline); the pinning half of Security Review finding 7.
- **Smallest fix direction:** pin both actions by commit SHA with a version comment, add `permissions: contents: read`, add a minimal `dependabot.yml` (npm and github-actions). `mongo:8.2` stays a deliberate tag.

### 5. A `github:` install executes the whole dev tree — Low · packaging · `finding-5540cb15` (revised)

- **Area:** packaging (`package.json` `scripts.prepare`).
- **Breaks / blocks / safety:** touches safety (install-time execution surface); nothing breaks.
- **Evidence:** the scratch `npm install github:JKershaw/mangodb#1b90e1c… --foreground-scripts` ran `husky && npm run build` three times (three `tsc -p tsconfig.build.json`), and ran finding 2's postinstall. The existing record asked whether the install-time build belongs in the package; this adds what it costs.
- **Delta:** worsened by 0.2.0 → HEAD only in the sense that `prepare` gained `npm run build` (MAN-51); the postinstall predates it.
- **Smallest fix direction:** the record's own question, plus finding 2.

### 6. Report only (Info)

- `eslint-plugin-prettier` is declared and never imported (5 exclusive packages); Documentation noted it.
- `@types/node ^25.0.3` is ahead of `engines >=22.0.0` and CI's Node 22 (no break proven).
- `tsd` owns 99 of 260 lockfile packages for one script.
- 96 `.map` files (601 KB, 40% of the unpacked tarball) reference `../src/*.ts`, which is not shipped, and carry no `sourcesContent`.
- 12 advisories, all dev tooling, triaged above; 9 clear on a fresh resolve.
- Cross-referenced, not re-filed: `finding-ee6525b6` (`CHANGELOG.md` in `files`, verified absent from the tarball), `finding-c45c58ff` (CI and the hook run neither lint nor format; `npm run lint` is clean at HEAD), `finding-32d8af11` (CI triggers), `finding-81075d20` (mongo 8.3, the reason for the `mongo:8.2` pin).

## Minimal-runtime posture — held

One runtime dependency: `bson ^6.10.4` (resolved 6.10.4). Evidence: `npm ls --omit=dev --all` lists `bson@6.10.4` and nothing else; every non-relative import under `src/` is `bson` or a Node built-in (`node:crypto`, `node:fs`, `node:fs/promises`, `node:path`, `node:stream`); `npm audit --omit=dev` is 0; `rg --files` finds no `vendor/`, `third_party/` or bundled copy (the "curated runtime set" is the one `bson` dependency); `dist/` embeds and re-exports nothing from a dependency; the tarball holds `dist`, `LICENSE`, `README.md`, `package.json`. **No newly introduced runtime dependency; none to justify.** New development-only dependencies since 0.2.0: none.

## Appendix: scripts used (inline, none committed)

Run from the repo root (read-only) unless noted. The lockfile scan:

```js
// scan.mjs: node scan.mjs [package-lock.json]
import fs from 'node:fs';
const lock = JSON.parse(fs.readFileSync(process.argv[2] || 'package-lock.json', 'utf8'));
const P = lock.packages, keys = Object.keys(P);
const hosts = {}, noInt = [], odd = [], dep = [], inst = [], byName = {};
for (const k of keys) { if (k === '') continue; const p = P[k];
  (byName[k.split('node_modules/').pop()] ??= []).push(p.version);
  if (p.resolved) { const u = new URL(p.resolved); hosts[u.host] = (hosts[u.host] || 0) + 1;
    if (u.protocol !== 'https:' || !/\/-\/[^/]+\.tgz$/.test(u.pathname)) odd.push([k, p.resolved]); }
  else if (!p.link) odd.push([k, 'no resolved']);
  if (!p.integrity) noInt.push(k); else if (!/^sha512-/.test(p.integrity)) odd.push([k, p.integrity]);
  if (p.deprecated) dep.push([k, p.deprecated]);
  if (p.hasInstallScript) inst.push([k, p.version, !!p.dev]);
}
console.log({ entries: keys.length - 1, hosts, noInt, odd, dep, inst, overrides: 'overrides' in lock,
  dupes: Object.entries(byName).filter(([, v]) => v.length > 1).length,
  nonDev: keys.filter(k => k && !P[k].dev) });
```

Closure per direct dependency (growth owner; "exclusive" = in no other direct dependency's closure):

```js
// closure.mjs: resolve a dependency name from a lockfile key by walking node_modules up the tree
const resolve = (from, name) => { let base = from; for (;;) {
  const k = (base ? base + '/' : '') + 'node_modules/' + name; if (P[k]) return k;
  const i = base.lastIndexOf('/node_modules/'); if (i < 0) { return P['node_modules/' + name] ? 'node_modules/' + name : null; } base = base.slice(0, i); } };
const closure = roots => { const seen = new Set(), st = [...roots]; while (st.length) { const k = st.pop(); if (seen.has(k)) continue; seen.add(k);
  const p = P[k], deps = { ...p.dependencies, ...(k === '' ? p.devDependencies : {}), ...p.optionalDependencies, ...p.peerDependencies };
  for (const d of Object.keys(deps)) { const r = resolve(k, d); if (r) st.push(r); } } return seen; };
// for each direct dependency d: closure([resolve('', d)]).size, and the members absent from every other direct dependency's closure
```

Growth: `git show <ref>:package-lock.json` and `git show <ref>:package.json` for `60188f0`, `1d54db0`, `7ac19e0`, `1b90e1c`, counting `Object.keys(packages)` minus the root, `dev: true` entries, and `hasInstallScript`.

Lockfile regeneration (in a scratch directory holding a copy of `package.json` and `package-lock.json`, never the repo): `npm install --package-lock-only --ignore-scripts` with the lockfile (compare with `diff`), then again with the lockfile deleted (compare versions and integrity per key).

Finding 1, run against the built `dist/` and the two bson copies (a scratch script outside the repo; the data directory is a fresh temp dir):

```js
import { MangoClient } from '<repo>/dist/index.js';
import { ObjectId as OID7 } from '<repo>/node_modules/mongodb-memory-server-core/node_modules/bson/lib/bson.node.mjs';
import { ObjectId as OID6 } from '<repo>/node_modules/bson/lib/bson.node.mjs';
const c = new MangoClient(tmpDir); await c.connect(); const col = c.db('t').collection('c');
for (const [label, O] of [['bson6', OID6], ['bson7', OID7]]) {
  const id = new O(); await col.deleteMany({}); await col.insertOne({ _id: id, x: 1 });
  console.log(label, 'findOne same id:', !!(await col.findOne({ _id: id })),
    'findOne by bson6 copy of same hex:', !!(await col.findOne({ _id: new OID6(id.toHexString()) })),
    '$in:', (await col.find({ _id: { $in: [id] } }).toArray()).length,
    '$ne (expect 0):', (await col.find({ _id: { $ne: id } }).toArray()).length);
}
```

Output: `bson6 … true true 1 0`, `bson7 … false false 0 1`.

Imports: `rg -oN --no-filename "(from|import\()\s*['\"]([^./'\"][^'\"]*)['\"]" src` and the same over `test eslint.config.js` and `dist`, sorted and counted. Areas: `docs/areas/areas.json`, first match wins, applied to `git diff --name-only 7ac19e0..HEAD`.

## Adversarial Second-Read

- **Tier used:** Tier 2, a fresh-context sub-agent that carried no memory of the report-writing turn. It was given the repo path, the branch and the report path, the question below verbatim, and the read-only rules; no conclusions. It reproduced commands itself and changed nothing (`git status --porcelain` empty).
- **Question:** "What is the largest item in this window that this report missed or misfiled?"
- **Reader's answer, in full (condensed only by dropping its restatement of checks that agreed):**
  - *Misfiled:* "Finding 2 [the `bson` major mismatch] is ranked below a dev-only item. It is the only finding that changes a consumer's results at runtime. The report puts it second, under the `mongodb-memory-server` postinstall, which only affects contributors and CI." It reproduced the report's script against `dist/` with the two `bson` copies: `bson6 true true 1 0`, `bson7 false false 0 1`; confirmed `mongodb@7.10.1` depends on `bson ^7.3.4` and `bson` latest is 7.4.0; noted `docs/EXAMPLES.md:100,185,214` import `ObjectId` from `mongodb`. "The report's own prose says finding 2 'changes answers' while finding 1 'changes what runs on a machine'. That is a wrong ordering, even though both are labelled Medium."
  - *Missed (closest, rated Low to Medium, "a gap in coverage, not a defect"):* the publish path of `@jkershaw/mangodb` itself. `npm view @jkershaw/mangodb@0.2.0 dist.attestations` is empty (registry signatures only); one maintainer; no release or publish workflow (`ls .github` is `workflows/ci.yml`), so `prepublishOnly` runs locally; `gh api …/branches/main/protection` 404 "Branch not protected" and `rulesets` `[]`; `vulnerability-alerts` 404 and `dependabot_security_updates` `disabled`, so the 12 triaged advisories are surfaced nowhere. The published tarball itself is sound: it rebuilt `v0.2.0` with `tsc` in scratch and `diff -rq` against the published `dist` was silent, and found no secrets or absolute paths in the published tarball.
  - *Verdict:* "I **disagree** that the top-ranked finding is the right one. Finding 2 should be #1. Yes, my answer differs from the report's top-ranked finding."
  - *Claims it found loose:* the "published artifact" section labels a HEAD-tree `npm pack` as if it were 0.2.0 (the published 0.2.0 is 187 files, `prepare: "husky"`, no `exports.default`); the shipped `.d.ts` files import `node:fs` and `node:stream` types and `@types/node` is neither a dependency nor a peer.
  - *Confirmed by it:* `src/` imports only `bson` and Node built-ins; `npm audit --omit=dev` 0; `npm ls --omit=dev --all` shows only `bson@6.10.4`; `mongodb-memory-server` referenced only at `package.json:73`; the 140 MB cache; default workflow permissions `read`.
- **outcome:** disagree
- **differed:** yes (the reader's largest misfiled item, the `bson` finding, is not the report's top-ranked finding as first written; its largest missed item, the publish path, was not in the report)
- **disposition:** fixed in place. The author re-verified each claim (`dist.attestations` absent, 187 files, one maintainer, 404 on branch protection, `rulesets` `[]`, alerts off, `.d.ts` Node imports) and then: moved the `bson` finding to rank 1; added the publish-path finding (3) and filed it to John (`finding-ebcc6623`) as a statement about his own systems; relabelled the pack section as the HEAD tree and gave the published 0.2.0 figures; added the `@types/node` consumer note. Nothing is escalated further.

## Trend ledger

Baseline: no previous run exists, so every "vs previous run" cell is "baseline"; "since 0.2.0" is computed. Use these names and totals unchanged in the next run.

| Finding (stable name) | Severity | Record | Delta |
|---|---|---|---|
| `bson-major-range-vs-bson7-objectid` | Medium | `finding-3662e016` (revised) | new (baseline) |
| `unused-mms-postinstall-binary-download` | Medium | `finding-1bb39ed3` | new (baseline) |
| `unprotected-main-unattested-local-publish` | Low | `finding-ebcc6623` (to John) | new (baseline) |
| `ci-mutable-refs-no-update-automation` | Low | `finding-5328dff9` | new (baseline) |
| `github-install-runs-dev-tree-and-build` | Low | `finding-5540cb15` (revised) | new (baseline) |
| `unused-eslint-plugin-prettier` | Info | none | new (baseline) |
| `types-node-ahead-of-engines` | Info | none | new (baseline) |
| `tsd-owns-99-transitives` | Info | none | new (baseline) |
| `dangling-source-maps-in-tarball` | Info | none | new (baseline) |

| Running total | HEAD `1b90e1c` | At 0.2.0 `7ac19e0` | Change since 0.2.0 | Since previous run |
|---|---|---|---|---|
| Direct runtime dependencies | 1 | 1 | 0 | baseline |
| Direct dev dependencies | 13 | 13 | 0 | baseline |
| Lockfile packages (runtime / dev) | 260 (1 / 259) | 260 (1 / 259) | 0 | baseline |
| Packages with install scripts | 1 (`mongodb-memory-server`) | 1 | 0 | baseline |
| New packages this cycle | 0 | n/a | 0 since 0.2.0 | baseline (none) |
| Open advisories, all / `--omit=dev` | 12 (2 critical, 5 high, 5 moderate) / 0 | not measured | n/a | baseline |
| Advisories after a fresh resolve | 3 (all critical) | not measured | n/a | baseline |
| Repository guard rails (branch protection / rulesets / Dependabot alerts / security updates / secret scanning) | none / none / off / off / on | not measured | n/a | baseline |
| Published 0.2.0 provenance attestation | none | n/a | n/a | baseline |
| Mutable-tag CI references | 12 (3 distinct) | 12 (3 distinct; `ci.yml` unchanged) | 0 | baseline |
| Lockfile registry hosts / entries without integrity / `git+`, `file:`, URL specs / overrides | 1 / 0 / 0 / 0 | same | 0 | baseline |
| Files in the tarball (of which `.map`) | 195 (96) | not measured | n/a | baseline |
| Findings recorded (new / revised) | 3 / 2 (one of the 3 to John) | n/a | n/a | baseline |
