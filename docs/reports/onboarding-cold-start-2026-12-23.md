# Onboarding & Cold-Start Review — 2026-12-23

Task: MAN-100. Review only: no code, config, docs or secrets changed beyond this report. No version bump, no publish. No follow-up task minted. (The operator note says "fix what this finds"; the task scopes this run to the performed walk, this report and project findings, so the fixing happens downstream through the backlog, review and merge.)

**This is the baseline run.** The `onboarding-journey` series has never run (`GET /api/proxy/periodicals` read `never`; `docs/reports/` holds eight sibling reports and no onboarding one; `GET /api/proxy/records?to=project&state=open&text=onboarding` and `…text=cold-start` returned no record from an earlier onboarding run). Nothing is compared, and every row of the trend ledger is `new`. The ledger uses stable step names (`<journey>/<step>`) and four outcome words (`proceeded`, `had to guess`, `hard-blocked`, `capability-gated`) so the next run can diff it by name.

## Summary

MangoDB's cold-start journeys **mostly work when a newcomer follows them on `main`, and break in several places that matter**. The common thread is a seam, not a bug in any one file: the README and `docs/` describe `main`, `npm install @jkershaw/mangodb` delivers 0.2.0, and a newcomer is never told which is which. The headline promise ("same code, one environment variable, real MongoDB") held in the walk for the README snippet (it compiles under `strict` and ran on files and on a real `mongod` 8.2.4 with identical code), and failed the moment the program touched an `ObjectId`.

| # (finding number, see Findings) | Severity | Area | Finding | Trend |
|---|---|---|---|---|
| 3 | **High, silent data loss** (journey 1, every newcomer who installs from npm) | docs / packaging (seam) | README and docs describe `main`; the published 0.2.0 differs in ways that give silently wrong results. An unknown operator is treated as match-all: `deleteMany({n:{$gtt:2}})` returned `{acknowledged:true, deletedCount:3}` and emptied the collection, `updateMany` modified every document, and `find` returns every document (`main` and `mongod` refuse with code 2). Also: options silently ignored, array file vs NDJSON, `require()` fails, no 10,000-document warning. finding-67c554cf | new |
| 1 | High (hard block on headline journeys 1 and 3) | storage / packaging (the published package) | The released 0.2.0 does not carry the MAN-68 fix: with `mongodb` 6, 7 or 8, `findOne({_id})` by an `ObjectId` imported from the driver returns `null` on files (it returns the document on `mongod`), and a stored reference is written as `{i0,i1,i2,i3}`. Fixed on `main`; revised on `finding-37f14945` | new |
| 2 | High, objective breakage (headline journey 3, journey 5) | docs / packaging / test-harness (cross-area) | The docs tell users to `import { ObjectId } from 'bson'`. With the current driver (`mongodb` 8.0.0, bson 8) that fails `tsc --strict` and returns HTTP 500 `BSONVersionError` on a real server, on `main` too. finding-23ed40b1; to the person finding-f0cba522 | new |
| 4 | High, touches safety, objective breakage (journey 6) | packaging (`package.json`) / docs (`CLAUDE.md`) | `npm run test:mongodb` without `.env.mongodb` prints the whole environment, then runs the suite against MangoDB, not MongoDB. finding-c4fa155e; to the person finding-99ad0a2d | new |
| 5 | High, objective breakage (journey 2) | docs / packaging | README says pin a GitHub install to "a commit or tag"; the only tag (`v0.2.0`) installs a package with no `dist/` (`ERR_MODULE_NOT_FOUND`). finding-41fcf09b; to the person finding-b3d86c8c | new |
| 6 | Medium (journey 1 first step) | docs | The README Quick Start has no run instruction and fails in a default `npm init -y` project. finding-87056a00 | new |
| 7 | Medium (journeys 4, 5) | docs | Three doc snippets do not compile under `tsc --strict`. finding-276cdab0 | new |
| 8 | Medium (journey 6) | docs | README's "Run against MongoDB" names no server version; against `mongod` 8.2.4 two suites that pin 8.3 behaviour fail. finding-5cd32777 | new |
| — | revised | docs | `finding-d1b25ece` (README/MIGRATION switching snippet): the README and MIGRATION part is **fixed since** and walked clean; the remainder is finding 2 | revised |
| — | ended | docs | `finding-c21ab42c` (stale JSON-array wording): **settled**, re-run live; ended `done` | ended |
| — | none | docs | No hosted surface, sign-up, account or funnel telemetry exists (see "No funnel telemetry") | — |

Nothing here is a crash in the library on `main` itself: every high finding is a mismatch between what the newcomer is told, what they install and what the current ecosystem ships (driver 8, `npm init` defaults, an untagged build step). Findings 1 and 3 are closed in the larger part by a release that carries `[Unreleased]`, which is John's to cut; this run did not bump or publish. A live secret was not found. A clean result is stated as clean in "Scope audit" and in the journey ledgers.

## Measured commits and environment

| Item | Value |
|---|---|
| HEAD measured | `f4cf45aa5caf9efd90d59bd8fae62244926fe50a` (`main`, MAN-99, #121). `git fetch` at the start showed `origin/main` unchanged; branch `MAN-100-onboarding-cold-start-report` cut from it |
| Published package measured | `@jkershaw/mangodb@0.2.0` from the registry (`npm view` read `0.2.0`; published 2026-12-20; `time` also lists 0.1.2 to 0.1.4). Compared with a GitHub install of `f4cf45a` |
| Zero state | macOS 27.2.1 (arm64), Node v25.9.0, npm 11.12.1, Node 22.24.0 via `npx -y node@22` for a second pass; every journey in a new empty directory under the scratchpad; `npm install --cache <empty dir> --prefer-online` (clean cache); no `.env.mongodb`; no `node_modules` carried over; the review checkout (`./mangodb`) was **not** walked in (its `node_modules`/`dist` are stale, `docs/areas/docs.md`) and journey 6 used a fresh `git clone` |
| Machine facts that shaped the walk | A system `mongod` (Homebrew, `/opt/homebrew/etc/mongod.conf`) was already running on 27017, another session held 27099, and another process held port 3000. None was used. A scratch `mongod 8.2.4` ran on 27177 with its own `--dbpath` for the live half of journey 3 and for the README's "Run against MongoDB" step. One early live run reached the other session's 27099 by mistake and inserted one document into its `myapp.users`; I deleted exactly that document (`deletedCount: 1`) |
| Tools in the walk projects | `typescript` 7.1.2, `@types/node` 26.6.12, `mongodb` 8.0.0 (also 7.x and 6.22.0 in the matrix), `express` 5.3.0, `commander` 15.1.0, `fastify`, `vitest` 4.1.12, `jest` 30, `tsd` (the repo's own) |
| `npm ci` (journey 6) | exit 0, 4 s; `prepare` ran `husky && npm run build`; printed "10 vulnerabilities (3 moderate, 5 high, 2 critical)" for the dev tree |
| `npm run typecheck` / `lint` / `build` / `test:types` | exit 0 each (3 s / 5 s / 2 s / 1 s) |
| `FUZZ_RUNS=25 npm test` (no `MONGODB_URI`, no `CI=true`) | exit 0, 727 s (the previous report's run took 547 s on a quieter machine): 21,008 tests, 880 suites, 20,981 pass, **0 fail**, 27 skipped |
| README "Run against MongoDB" (`MONGODB_URI=… FUZZ_RUNS=25 npm test`) | started twice: the first attempt ran against a scratch `mongod` that had shut down (my own broad `pkill`, probably) and its timeout failures were discarded. Second, clean attempt against `mongod` 8.2.4 on a clean clone: **not finished** after about 25 minutes; stopped with about 3,986 passing lines and 48 failing lines in two suites (`$split, $replaceOne and $replaceAll with a regex, and object to string (MongoDB)`, `String to date (MongoDB)`), which pin MongoDB 8.3 behaviour; no 8.3 server was run (finding 8) |
| Window rule | closest sibling measured `9062587`; Drift measured `c80bcf6`. `git diff --name-only 9062587..f4cf45a` lists **two files**, `docs/reports/drift-coherence-2026-12-22.md` and `docs/reports/seams-tangles-2026-12-22.md`, both unmapped in `docs/areas/areas.json` (`docs/reports/` is in no area; `finding-80771525` stays open). **No user-visible surface changed** since `9062587` (README, `docs/`, `package.json`, `CHANGELOG.md`, `src/index.ts` untouched). The relevant window for this review is `v0.2.0` (`7ac19e0`) to `f4cf45a`: 206 files; README, `package.json` and `src/index.ts` changed (`exports` gained `default`, `bson` range `^6.10.4 || ^7`, `prepare` now builds, `files` shipped CHANGELOG, new exports) |

Commands and scripts are in Appendix A. A next run records its own hash and repeats the same walk by step name.

## Frozen destination

Read live before walking (README top, `package.json` `description`, `docs/COMPATIBILITY.md` intro), frozen as this run's destination:

- README: "A file-based MongoDB drop-in replacement for TypeScript/Node.js." "SQLite is to SQL as MangoDB is to MongoDB." "MangoDB stores your data as plain-text files on disk while exposing the same API as the official MongoDB driver. Write your application once, develop locally without any database setup, then deploy to real MongoDB by changing a single environment variable." Ideal for local development, tests, CI, prototyping, small datasets; not for production, large datasets, more than one process on a data directory, or transactions.
- `package.json` `description`: "File-based MongoDB drop-in replacement for TypeScript/Node.js. SQLite is to SQL as MangoDB is to MongoDB."
- `docs/COMPATIBILITY.md` intro: the one list of what is supported, what is not and where MangoDB behaves differently.
- **Delta against the brief's paragraph:** the live README matches it, with the changes the brief anticipated (a "plain-text files" wording, the GitHub-install section, the cast, the 10,000-document note). The published 0.2.0 README, which is what the npm page shows, is an older text: "simple JSON files", "Feature Coverage" counts, "The API is identical", no cast, no GitHub-install section (diff in the journey 1 ledger). Reported as a seam (finding 3), not as a changed purpose.

"Reached" per journey, stated before walking:

| # | Journey | Reached means |
|---|---|---|
| 1 | npm hello world | `npm install` of the published package, then a program that inserts and finds a document, run once, using only the README |
| 2 | GitHub install | `npm install github:JKershaw/mangodb#<ref>` for a real commit, a real tag and a missing ref; the first two give an importable package, the third a clear error |
| 3 | Switch to MongoDB | the README snippet compiles under `strict`, runs with no `MONGODB_URI` (files) and with `MONGODB_URI` at a real `mongod`, **the same code both times**, including a program that uses an `ObjectId` |
| 4 | Test-suite adopter | the TESTING.md first test passes under `node --test` and Vitest, the data directory is cleaned, the 10,000-document warning is seen |
| 5 | Example copier | two or more EXAMPLES.md blocks copied verbatim compile and run |
| 6 | Contributor | clone, install, typecheck, lint, build, test, `test:types`, a first test and a commit through the husky hook, using README and CLAUDE.md only |
| 7 | Error-driven | from each first mistake, the product's own error text or the doc it points to gets the newcomer unstuck |
| 8 | Agent / programmatic | from `node_modules/@jkershaw/mangodb` alone, a machine-readable route to what is supported |

## Scope audit

What the brief named, and what this run added. A clean result is stated as clean.

| Surface | Named in brief? | Result |
|---|---|---|
| npm hello world (journey 1) | named | walked; first-run friction and a published-vs-main seam (findings 3, 6) |
| GitHub install (journey 2) | named | walked; the tag path is broken (finding 5); SHA and bad ref work |
| Switch to MongoDB, TypeScript `strict`, `tsd` (journey 3) | named | walked live against `mongod` 8.2.4; the README snippet is **clean**; ObjectId breaks it (findings 1, 2). `tsd` passed (`npm run test:types` exit 0, in `contributor/test-types`) |
| Test-suite adopter, `node --test` + Vitest + Jest (journey 4) | named | walked; passes; the cleanup works; strict snippet errors (finding 7); Jest needs config the doc omits (advisory) |
| Framework-example copier (journey 5) | named | Express, Commander, Fastify run; Repository compiled only; Express breaks on a real server (finding 2); NestJS, aggregation, geospatial and text-search blocks **not walked** (the first four cover the instruction pattern; the last three are API calls, owned by API Quality) |
| Contributor from a clone (journey 6) | named | walked end to end; one safety finding (finding 4); the rest is clean or advisory |
| Error-driven (journey 7) | named | walked six mistakes; text mostly gets a newcomer unstuck; documented deviations are advisory |
| Agent / programmatic (journey 8) | named | `types` resolves; no machine-readable route to the support list from the package (advisory in the ledger) |
| CommonJS `require()` consumer | added | **fails on the published 0.2.0** (Node 25.9 and 22.24: `ERR_PACKAGE_PATH_NOT_EXPORTED`), works on `main` (finding 3) |
| Plain JavaScript ESM consumer | added | clean (`entry-audit/plain-js-esm`) |
| Node 22 vs current | added | Node 22.24.0 ran the Quick Start, the CJS probe and the probes; clean. Only 22.24.0 was available; an early 22.x may need a flag or `tsx` to run a `.ts` file, which the README does not say (**not verified**, no such Node installed) |
| Relative links and anchors in README, CLAUDE.md, `docs/*.md` | added | 70 checked by script (Appendix A.2): 0 broken. **Clean** |
| `npm run` scripts vs CLAUDE.md | added | the 17 scripts in `package.json` and CLAUDE.md's list agree. **Clean** |
| `docs/INITIAL-PROMPT.md` landing | added | reachable by path only (the README table no longer links it); opens by saying it is the original prompt. **Clean**, one stale design page that no newcomer is sent to |
| npm page | added | what npm shows is the 0.2.0 README, whose relative links resolve against the repository's default branch, so they open `main`'s docs (finding 3). The browser view itself is **capability-gated** |
| Windows, an Atlas URI, GitHub Issues, a browser | added | **capability-gated**: no Windows machine. Visible without one, and **not verified**: `package.json` scripts use POSIX-only syntax (`MANGODB_PARSE_TRIPWIRE=1 node …` prefix on `test`, `export $(cat …)`, `[ -f … ]`, `rm -rf`), and the README does not say Windows is unsupported, so `npm test` probably fails under cmd.exe. Also no Atlas credential, no browser. Nothing is claimed about them. `test/cleanup-atlas.js` was read, not run against Atlas |
| Hosted surface, sign-up, funnel | named | none exists (see below) |
| Dev-tree vulnerability count (10, 2 critical) | considered, set aside | owned by the Dependency & Supply-Chain Review |
| Aesthetics, rendered first experience | considered, set aside | MangoDB has no UI, so Design & Interface has almost nothing to review here |

Additions fold into "what was examined", not "what is reported": only what broke something is a finding.

## Prior findings, re-checked live as walked steps

| Record | Walked as | Result |
|---|---|---|
| `finding-d1b25ece` README/MIGRATION lines 45-56 (switching snippet does not compile) | `switch-to-mongodb/typescript-cast-compiles`, MIGRATION's `createClient`, typed-function and factory snippets under `tsc --strict` | **Fixed since** for README and MIGRATION (compiles; the `type AppClient` variant is now a "do not"; without the cast TS2349 appears exactly as README says). The remainder (EXAMPLES) is finding 2. Revised |
| `finding-07695880` (the same fact kept in several files) | counted live | **Still true**: the switching pattern is in README, MIGRATION (three times) and EXAMPLES, and the Express example is in EXAMPLES and MIGRATION. It is a size-of-move tidy; nothing breaks. Left open, unchanged |
| `finding-c21ab42c` (stale JSON-array wording in TROUBLESHOOTING/TESTING/CLAUDE.md/MIGRATION) | `test-suite-adopter/stale-json-array-wording` | **Settled**: TESTING.md:492 and TROUBLESHOOTING "Inspect stored data" describe NDJSON; the snippet, run verbatim, printed the documents from an NDJSON and a legacy JSON-array directory. Ended `done` |
| `finding-80771525` (areas.json maps no area to most of `src/`) | window mapping | **Still true**: the two window files, under `docs/reports/`, are in no area. Unchanged |
| `finding-37f14945` (driver's ObjectId not recognised) | `switch-to-mongodb/objectid-driver-import-*` | **Fixed on `main`, not in the published 0.2.0**; revised (finding 1) |

## Journey 1 — npm consumer, hello world, and the published-versus-main seam

`npm install @jkershaw/mangodb` into an empty project took 3.7 s and installed 0.2.0 with `bson` 6.10.4. The README Quick Start was run verbatim.

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `npm-install-hello-world/install` | README "npm install @jkershaw/mangodb" | **proceeded** | added 2 packages in 3s; npm ls: @jkershaw/mangodb@0.2.0, bson 6.10.4 |
| `npm-install-hello-world/quickstart-run` | README Quick Start TS block, no run instruction | **had to guess** | `node quickstart.ts` in npm-init-y project (type commonjs): "SyntaxError: Cannot use import statement outside a module"; fixed by `npm pkg set type=module` (Node 25.9 and 22.24 strip types natively) |
| `npm-install-hello-world/first-output` | Quick Start declares `user` and never prints it | **had to guess** | program exits 0 with no output; newcomer cannot tell it worked until they find data/myapp/users.json |
| `npm-install-hello-world/data-file-matches-readme` | README "plain-text JSON files (one document per line)" | **had to guess** | published 0.2.0 wrote data/myapp/users.json as a pretty-printed JSON array (`[\n  {\n    "name": "Alice"...`); main writes NDJSON with header {"mangodb":"ndjson","v":1} |
| `npm-install-hello-world/node22` | engines >=22 | **proceeded** | Node 22.24.0 `node quickstart.ts` rc 0 (strips types by default) |
| `published-vs-main/unknown-operator` | CHANGELOG [Unreleased] vs 0.2.0 | **proceeded** | SILENT WRONG RESULT. 0.2.0: find({a:{$nope:1}}) returns all docs; main: MongoServerError code 2 "unknown operator: $nope" |
| `published-vs-main/unknown-operator-write` | same | **proceeded** | 0.2.0: deleteMany({n:{$gtt:2}}) on 3 docs -> {acknowledged:true, deletedCount:3}, countDocuments() 0 (SILENT DATA LOSS); updateMany({n:{$gtt:1}}) matchedCount 2 modifiedCount 2; main throws MongoServerError code 2 unknown operator (mongod refuses too) |
| `published-vs-main/unsupported-option` | same | **proceeded** | 0.2.0: find({}, {collation}) silently ignored, returns docs; main: UnsupportedOptionError code 72 |
| `published-vs-main/error-types` | same | **proceeded** | 0.2.0 e.name DuplicateKeyError, hint error code 17007 msg "planner returned error: bad hint - nope"; main e.name MongoServerError code 2 "hint provided does not correspond..." |
| `published-vs-main/drop-index-missing` | same | **proceeded** | 0.2.0 throws IndexNotFoundError code 27; main returns undefined |
| `published-vs-main/data-dir-downgrade` | CHANGELOG Breaking: NDJSON | **hard-blocked** | 0.2.0 reading a main-written dir: "SyntaxError undefined Expected a JSON array in pdata_from_main/d/u.json" (no hint); main reads 0.2.0 dir fine |
| `published-vs-main/npm-page-links` | npm-shipped README (78 lines) links ./docs/*.md; tarball has dist, LICENSE, package.json, README.md only (no docs/, no CHANGELOG.md in 0.2.0 install list) | **had to guess** | relative links resolve to repo main docs, which describe unreleased behaviour |

What the walk showed, in the order it happened:

- **First run fails in a default project.** `npm init -y` (npm 11) writes `"type": "commonjs"`. `node quickstart.ts` died with `SyntaxError: Cannot use import statement outside a module`. Node's own warning above it says to set `"type": "module"`, which is how I got unstuck; the README says nothing (finding 6). After the fix the program ran with no output, because the Quick Start never prints `user`.
- **The files on disk do not match the README on the published package.** README (`main`) says "plain-text JSON files (one document per line)". The 0.2.0 file was a pretty-printed array (`[\n  {\n    "name": "Alice" …`). `main` writes `{"mangodb":"ndjson","v":1}` then one document per line. The 0.2.0 README, which is what the npm page shows, says "simple JSON files", so the two READMEs are each consistent with their own code, and the seam is that the reader is never told which one they have (finding 3).
- **Probes against both builds** (`probe.mjs`, Appendix A.4; same script, 0.2.0 from the registry, `main` from `github:…#f4cf45a`):

| Probe | published 0.2.0 | `main` |
|---|---|---|
| duplicate key | `DuplicateKeyError`, code 11000 | `MongoServerError`, code 11000 (class still `DuplicateKeyError`) |
| `find({}, {collation:{locale:'en'}})` | returns documents, option ignored | `UnsupportedOptionError`, code 72, "…MangoDB would ignore it and return a different result than MongoDB. See docs/COMPATIBILITY.md…" |
| `.hint('nope')` | `BadHintError` 17007 "planner returned error: bad hint - nope" | `MongoServerError` 2 "hint provided does not correspond to an existing index" |
| `dropIndex('nope')` | `IndexNotFoundError` 27 | returns |
| `find({a:{$nope:1}})` | **returns both documents, no error** | `MongoServerError` 2 "unknown operator: $nope" |
| `deleteMany({n:{$gtt:2}})` on 3 documents | **`deletedCount: 3`, collection empty, no error**; `updateMany` with the same filter modified every document | `MongoServerError` 2 "unknown operator" (and `mongod` refuses it too) |
| file after `insertMany` | JSON array, pretty-printed | NDJSON, header line |
| `require('@jkershaw/mangodb')`, Node 25.9 and 22.24 | `ERR_PACKAGE_PATH_NOT_EXPORTED` | works |
| 10,000-document warning | none | `[MANGODB_COLLECTION_SIZE] MangoDBWarning: Collection t.big holds 10,000 documents…` |
| a directory written by the other build | `SyntaxError: Expected a JSON array in pdata_from_main/d/u.json` (no hint) | reads the 0.2.0 directory; the first write converts it (documented in MIGRATION) |

Most of these differences are in `CHANGELOG.md` `[Unreleased]` (the file format, the option errors, the error classes, `dropIndex`, `require()`, the 10,000-document warning); I found no entry for the plain `find` unknown-operator case (the entries I matched on "unknown operator" concern aggregation and update pipelines). The 0.2.0 install does not contain a CHANGELOG at all (its tarball holds `LICENSE`, `package.json`, `README.md` and `dist/`; `npm pack --dry-run` on `main` lists `CHANGELOG.md`), so a newcomer on 0.2.0 cannot find the list of what differs.

**Reached?** Destination reached in about 2 minutes for "a program that inserts and finds a document" (after one guess). Not reached for "using only the README" without the `type: module` guess; the Node warning would have shown the way.

## Journey 2 — GitHub install

Cold cache each time.

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `github-install/tag-v0-2-0` | README "Pin <ref> to a commit or tag" | **hard-blocked** | npm install github:JKershaw/mangodb#v0.2.0 -> 57s, "added 2 packages", node_modules/@jkershaw/mangodb has LICENSE package.json README.md only, no dist; import -> ERR_MODULE_NOT_FOUND .../dist/index.js. Tag package.json prepare is only "husky" |
| `github-install/commit-sha` | README | **proceeded** | install of f4cf45a: 1m32s wall (README says "takes a few seconds"), dist present, import works; npm warn "skipping integrity check for git dependency ssh://git@github.com/..."; lockfile resolved git+ssh:// |
| `github-install/bad-ref` | npm error text | **proceeded** | "npm error The git reference could not be found ... pathspec 'no-such-ref' did not match" (npm's own text, clear) |

The README sentence "Pin `<ref>` to a commit or tag" is the trap: `v0.1.0` and `v0.2.0` are the only tags (`git ls-remote --tags`), both predate `prepare` building the package, so the tag install reports success and leaves nothing to import. `ls node_modules/@jkershaw/mangodb` printed `LICENSE package.json README.md`. The SHA install built `dist/` and imported. The README also says the build "takes a few seconds"; it took 57 s and 1 m 32 s on this connection (the dev tree installs). `npm` printed `skipping integrity check for git dependency ssh://git@github.com/JKershaw/mangodb.git` and wrote `git+ssh://` into the consumer's `package-lock.json`, which a CI runner without an SSH key cannot fetch (advisory; npm's behaviour, but the README is silent). Destination reached for a SHA in about 2 minutes, **not** for a tag.

## Journey 3 — Switching to real MongoDB (the headline promise)

A `strict` TypeScript project (`module`/`moduleResolution` `nodenext`, `skipLibCheck: false`), `typescript` 7.1.2, `mongodb` 8.0.0, the published `@jkershaw/mangodb` 0.2.0; then the same with a GitHub install of `main`. A scratch `mongod` 8.2.4 on port 27177.

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `switch-to-mongodb/typescript-cast-compiles` | README snippet verbatim | **proceeded** | tsc --strict (typescript 7.1.2, mongodb 8.0.0, @types/node 26) rc 0; without cast TS2349 exactly as README says |
| `switch-to-mongodb/same-code-both-targets` | README "same code" | **proceeded** | switch.ts verbatim + one insert/find: files and MONGODB_URI=mongod(27177) both print {_id, name:'Alice'} |
| `switch-to-mongodb/objectid-driver-import-published` | COMPATIBILITY: import ObjectId from `bson` or `mongodb` | **hard-blocked** | published 0.2.0 + mongodb 6/7/8: insertOne({_id: new ObjectId()}) then findOne({_id}) -> null on files (works on mongod); stored ref ObjectId is written as {i0..i3}; `import from 'bson'` instead: tsc TS2741 vs driver types and on mongod BSONVersionError "bson types must be from bson 8.x.x" |
| `switch-to-mongodb/objectid-driver-import-main` | same | **proceeded** | main + mongodb 8: findOne by driver ObjectId works on files and mongod; `import from 'bson'` still TS2741 + BSONVersionError on mongod; result _id instanceof driver ObjectId is false on files |

Findings in the order they appeared:

- **The README snippet is clean.** Verbatim plus one insert and find, it compiled (`tsc` exit 0), ran with no `MONGODB_URI` and with `MONGODB_URI=mongodb://127.0.0.1:27177/`, and printed the same document shape. Without the cast `tsc` printed TS2349 as the README promises, so the cast explains itself. The `tsd` suite (`test/types/switching.test-d.ts`) ran as part of journey 6 (`contributor/test-types`, exit 0).
- **ObjectId breaks it on the published package.** `oid.ts`: `import { MongoClient, ObjectId } from 'mongodb'`; `insertOne({_id: id, n: 1})`; `findOne({_id: id})`. On 0.2.0, with `mongodb` 6.22, 7.x and 8.0.0, files return `null`, `ids typeof Object false`, and a stored `ref: id` came back as `{ i0: 7023390, i1: 6678027, i2: 16516745, i3: 16109972 }`; `mongod` returned the document every time. On a GitHub install of `main` with `mongodb` 8.0.0 the lookups return the document on both targets (the MAN-68 fix is `[Unreleased]`). So the released package fails this journey exactly where the first real program goes. Finding 1.
- **The documented alternative (`import { ObjectId } from 'bson'`) fails on both builds with the current driver.** `tsc` TS2741 "Property '[bsonType]' is missing" and, on `mongod`, `BSONVersionError: Unsupported BSON version, bson types must be from bson 8.x.x`. `mongodb` 8.0.0 became `latest` on 2026-12-21; MangoDB's range is `^6.10.4 || ^7` and the repo's own suite uses `mongodb ^6.21.0`. Finding 2.
- A residual on `main`: what MangoDB returns for `_id` is `instanceof ObjectId` false against the driver's class (it is another copy of the class). Not documented as a deviation in what I read; advisory because a `_bsontype` check works.

**Reached?** The README snippet, yes (about 5 minutes including `mongod` start). "The same code, including an ObjectId, on both targets" — **no on the published package**, yes on `main` only via `import … from 'mongodb'`.

## Journey 4 — Test-suite adopter

`docs/TESTING.md`, blocks copied verbatim into `type: module` projects.

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `test-suite-adopter/node-test-first-test` | TESTING.md "Basic Setup with Node Test Runner" verbatim | **proceeded** | `node --test basic.test.ts` pass 1 fail 0, 0.3s; no test-* temp dir left in os.tmpdir() |
| `test-suite-adopter/vitest-first-test` | TESTING.md Vitest block verbatim | **proceeded** | vitest 4.1.12 `vitest run` 1 passed, 0.3s |
| `test-suite-adopter/jest-first-test` | TESTING.md Jest block, no config shown | **had to guess** | jest 30 on jest.test.ts: "Jest failed to parse a file ... Missing semicolon (7:12)"; works only after hand-stripping types, ESM mode (NODE_OPTIONS=--experimental-vm-modules) and importing from @jest/globals |
| `test-suite-adopter/snippet-compiles-strict` | TESTING.md blocks under tsc --strict | **had to guess** | TS7034 "Variable 'db' implicitly has type 'any'" (basic.test.ts:10) and TS7005 x2 from `let db;` |
| `test-suite-adopter/ten-thousand-warning` | README "one-time warning ... how to silence it" | **proceeded** | main: "(node) [MANGODB_COLLECTION_SIZE] MangoDBWarning: Collection t.big holds 10,000 documents. ... Silence this with new MangoClient(dir, { warnOnCollectionSize: false })."; published 0.2.0 emits no warning at 10,000 (README on main documents it) |
| `test-suite-adopter/stale-json-array-wording` | finding-c21ab42c re-check | **proceeded** | TESTING.md:492, TROUBLESHOOTING inspectCollection snippet run on NDJSON and JSON-array dirs: both print the documents; CLAUDE.md:78 says NDJSON. Settled |

`node --test basic.test.ts`: 1 test, pass, 0.3 s, no `test-*` directory left in `os.tmpdir()`. Vitest: 1 passed. The Jest block fails with "Jest failed to parse a file … Missing semicolon (7:12)" because the doc shows no Jest/TypeScript/ESM config; it ran only after I removed the types, enabled `--experimental-vm-modules` and imported from `@jest/globals` (my own Jest knowledge, logged as a reach below; advisory, since it is Jest's setup). The 10,000-document warning appears on `main`'s build as one process warning with the option to silence it in the same sentence; on 0.2.0 there is none. Under `tsc --strict` the Basic Setup block gives TS7034 and two TS7005 for `let db;` (finding 7). Destination reached in about 3 minutes for `node --test` and Vitest.

## Journey 5 — Framework-example copier

`docs/EXAMPLES.md`, Express, Commander, Fastify and Repository blocks copied verbatim (port 3000 was held by another process, so the Express port was changed to 3457 and Fastify's to 3458; the only edit).

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `framework-examples/express-compiles` | EXAMPLES.md Express block verbatim | **had to guess** | tsc --strict, express 5.3, mongodb 8.0.0: TS2769 app.ts(40), TS2322 app.ts(64), (75): "Property '[bsonType]' is missing in type bson ObjectId" from `import { ObjectId } from 'bson'` |
| `framework-examples/express-runs-files` | same, run with node app.ts (port 3000 was taken by another process; changed only the port) | **proceeded** | POST 201, GET list/one 200, PUT {"updated":1}, duplicate email 409, DELETE 204 |
| `framework-examples/express-runs-mongod` | same with MONGODB_URI=mongod 8.2.4 | **hard-blocked** | POST 201 works; GET /users/:id -> HTTP 500 "BSONVersionError: Unsupported BSON version, bson types must be from bson 8.x.x" |
| `framework-examples/commander-cli-runs` | EXAMPLES.md Commander block verbatim | **proceeded** | add-user, list-users, stats all work (rc 0) |
| `framework-examples/commander-cli-compiles` | same under tsc --strict | **had to guess** | cli.ts(18,41) TS18046 "'u._id' is of type 'unknown'" on 0.2.0 and main types |
| `framework-examples/fastify-compiles-runs` | EXAMPLES.md Fastify block (port changed 3000->3458 only) | **proceeded** | tsc clean; POST /users 201 |
| `framework-examples/repository-pattern-compiles` | EXAMPLES.md Repository block | **had to guess** | repo.ts(8,5) TS2322 WithId<T> not assignable to T; (12,5); (63,12) TS2304 Cannot find name 'client' (fragment relies on a client defined elsewhere) |

Express on files: POST 201, GET list and by id 200, PUT `{"updated":1}`, a duplicate email 409, DELETE 204. Express on the real `mongod`: POST 201, then `GET /users/:id` returned the Express error page `BSONVersionError: Unsupported BSON version, bson types must be from bson 8.x.x` (HTTP 500). That is the example's own `import { ObjectId } from 'bson'`. Commander ran (`add-user`, `list-users`, `stats`). Destination: reached for two examples on files, not on a real server for Express.

## Journey 6 — Contributor from a clean clone

`git clone https://github.com/JKershaw/mangodb.git` into a throwaway directory, then README and CLAUDE.md only.

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `contributor/clone` | git clone | **proceeded** | 0.9s, HEAD f4cf45a |
| `contributor/npm-ci` | CLAUDE.md "npm install" / "prepare runs on npm install"; no doc says ci vs install | **proceeded** | `npm ci` rc 0, 4s, prepare ran husky+build; "10 vulnerabilities (3 moderate, 5 high, 2 critical)" printed |
| `contributor/typecheck` | npm run typecheck | **proceeded** | rc 0, 3s |
| `contributor/lint` | npm run lint | **proceeded** | rc 0, 5s |
| `contributor/build` | npm run build | **proceeded** | rc 0, 2s |
| `contributor/test-types` | npm run test:types | **proceeded** | rc 0, 1s |
| `contributor/npm-test-first-run` | CLAUDE.md `FUZZ_RUNS=25 npm test` | **proceeded** | rc 0, 727s: 21,008 tests, 20,981 pass, 0 fail, 27 skipped (Node 25.9.0, no MONGODB_URI, no CI=true) |
| `contributor/first-change-commit` | CLAUDE.md "Use the test harness in test/test-harness.ts" | **had to guess** | no single-file command documented; ran `node --experimental-strip-types --test <file>` (flags copied from package.json); new test passed; husky pre-commit ran `npm run precommit` = tsc only, 4s, commit made |
| `contributor/format-check-clean-main` | CLAUDE.md "run npm run format yourself" | **had to guess** | `npm run format:check` on unmodified main: "Code style issues found in 12 files"; running `format` would touch unrelated files (existing finding-c45c58ff) |
| `contributor/test-mongodb-without-env-file` | CLAUDE.md `npm run test:mongodb` "exports .env.mongodb ... (not committed)"; no doc says how to make the file | **hard-blocked** | `cat: .env.mongodb: No such file or directory` then `export` with no arguments prints every environment variable (seen: export SECRET_TOKEN_DEMO="hunter2" in a stripped env), then cleanup-atlas exits 0 and the suite runs "(MangoDB)" mode, not real MongoDB |
| `contributor/readme-run-against-mongodb` | README "MONGODB_URI=mongodb://localhost:27017 FUZZ_RUNS=25 npm test" | **hard-blocked** | clean clone, scratch mongod 8.2.4: two suites fail ('$split, $replaceOne and $replaceAll with a regex, and object to string (MongoDB)', 'String to date (MongoDB)'), 48 failing lines, ~3,986 passing lines when stopped at ~25 min (not finished); README names no server version; CLAUDE.md says MangoDB tracks 8.3 |

What a newcomer cannot tell from README + CLAUDE.md:

- **How to make `.env.mongodb`**, and what happens without it. This is finding 4: `npm run test:mongodb` ran `cat: .env.mongodb: No such file or directory`, then `export` with no arguments printed the entire environment (in a stripped environment with `SECRET_TOKEN_DEMO=hunter2` the output contained `export SECRET_TOKEN_DEMO="hunter2"`), then `test/cleanup-atlas.js` exited 0 (`if (!uri) process.exit(0)`) and the whole suite ran with `(MangoDB)` in the suite names. `npm run test:fuzz` guards the same line (`[ -f .env.mongodb ] &&`).
- **`npm ci` or `npm install`.** No doc says; both fire `prepare`. `npm ci` took 4 s.
- **How to run one test file.** CLAUDE.md lists none; I copied the flags from `package.json`'s `test` script (a reach, below).
- **That the pre-commit hook is typecheck only** (3.8 s here; it ran, the commit landed); lint and format are not in the hook and not in CI, and `npm run format:check` fails on **12 files of unmodified `main`**, so "run `npm run format` yourself" would reformat files the contributor never touched (owned by `finding-c45c58ff`, linked, not refiled).
- Nothing says how long `npm test` takes: 727 s here with `FUZZ_RUNS=25`.

- **The README's "Run against MongoDB" step** needs a server version it does not name. Against `mongod` 8.2.4 two suites fail (finding 8); CLAUDE.md says CI uses `mongo:8.3`. The step also took far longer than "minutes" (25+ minutes, unfinished, on a machine at load average 6 to 15).

**Reached?** Yes for every documented script on a clean clone except the README's "Run against MongoDB" step, which did not finish and fails two suites on `mongod` 8.2.4 (finding 8). First test and commit in about 10 minutes.

## Journey 7 — Error-driven path

Each mistake below was made, and only the product's text, or the doc that text names, was used to recover.

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `error-driven/unsupported-operator` | product error text | **had to guess** | main: MongoServerError code 2 "unknown operator: $nope" (the server's own text; no pointer to COMPATIBILITY); 0.2.0: silently returns every document |
| `error-driven/unsupported-option` | error text | **proceeded** | main: UnsupportedOptionError code 72 "find does not support the 'collation' option: ... See docs/COMPATIBILITY.md for the options each method honours." (a repo path; docs/ is not in the package) |
| `error-driven/missing-method` | error text | **had to guess** | TypeError "c.db(...).createCollection is not a function" / "c.startSession is not a function"; MIGRATION#TypeScript-Types explains |
| `error-driven/top-level-where` | README "Read its Deviations before you rely on ... top-level $where" | **proceeded** | main: find({$where}) -> [] (mongod 8.2.4 returns the match); documented as a deviation; no error to follow |
| `error-driven/second-process` | TROUBLESHOOTING "Data looks corrupted in files", EDGE-CASES "One process per data directory" | **proceeded** | two processes x 50 inserts: main both crash "MongoRuntimeError: Corrupt collection file shared/d/u.json, line 4: not a document or a frame line" and the collection is unreadable afterwards; 0.2.0 silently kept 51 of 100. Doc says this can happen; no repair |
| `error-driven/unwritable-path` | node fs error text | **proceeded** | "EPERM: operation not permitted, mkdir '/System/nope'"; ENOTDIR for /dev/null/x |
| `error-driven/legacy-json-array-file` | MIGRATION "Convert a collection file back to a JSON array" | **proceeded** | main reads a 0.2.0 JSON-array dir; the first write converts it to NDJSON (header line seen); documented |
| `error-driven/bson-version-mismatch` | driver error text | **had to guess** | "BSONVersionError: Unsupported BSON version, bson types must be from bson 8.x.x" (driver text; MangoDB docs do not name it; TROUBLESHOOTING:176 tells the reader to import from 'bson') |

- **Unsupported operator, unsupported option, missing method:** on `main` each throws a clear error (the operator error is the server's own text; the option error names the option and the doc). The option message says "See docs/COMPATIBILITY.md", a repository path: the package does not ship `docs/` (journey 8), and the message carries no URL (advisory).
- **Second process:** two processes inserting 50 documents each into one directory: on `main` both crashed with `MongoRuntimeError: Corrupt collection file shared/d/u.json, line 4: not a document or a frame line`, and the collection stayed unreadable (`readback.mjs` threw the same). On 0.2.0 the same script silently kept 51 of 100. `docs/EDGE-CASES.md` ("One process per data directory") and `docs/TROUBLESHOOTING.md` ("Data looks corrupted in files") describe both outcomes, including "Recover from a backup; there is no repair". The README's one-line "loses updates silently" understates what `main` does; advisory, because the linked docs are accurate.
- **`$where`:** README's "Read its Deviations before you rely on … top-level `$where`" is the pointer, and it is accurate: `find({$where:'this.a > 1'})` returned `[]` where `mongod` returned the document. No error exists to follow, so the walk could only rely on the README sentence (API Quality owns parity).
- **bson mismatch:** the text is the driver's, which names a version but not MangoDB's docs; TROUBLESHOOTING:176 then tells the reader to import from `bson` (finding 2).
- **Older JSON-array file:** `main` reads it and converts on first write; MIGRATION documents it and the one-way downgrade ("0.2.0 is the one probed"). Clean.

## Journey 8 — AI agent / programmatic consumer

Only `node_modules/@jkershaw/mangodb` and `npm pack`.

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `agent-consumer/types-entry` | package.json types ./dist/index.d.ts | **proceeded** | resolves; JSDoc with @example on MangoClient present in dist .d.ts |
| `agent-consumer/shipped-docs` | npm pack listing | **had to guess** | 0.2.0 tarball: LICENSE, package.json, README.md, 184 dist files. No docs/, no CHANGELOG.md. main would ship CHANGELOG.md. COMPATIBILITY.md ("the one list") is not in node_modules |
| `agent-consumer/honoured-options-export` | brief/CLAUDE.md name HONOURED_OPTIONS | **hard-blocked** | not exported: Object.keys(m).filter(/HONOUR/) is [] on 0.2.0 and main; the list is reachable only in the repo (src/options.ts) and docs/COMPATIBILITY.md |

`npm pack @jkershaw/mangodb@0.2.0`: `LICENSE`, `package.json`, `README.md` and 184 `dist` files. `package.json` has `types`, `repository`, `bugs` and `homepage`, so a tool can follow it to GitHub; there is no `docs/` in the tarball, so COMPATIBILITY.md ("the one list") is not in `node_modules`. `HONOURED_OPTIONS` is not exported (the search over `Object.keys` of the module returned nothing on 0.2.0 and on `main`, which exports `MongoServerError` and `UnsupportedOptionError`). The `.d.ts` carries JSDoc with `@example`s (checked on `MangoClient`).

## Journey 9 — Added by the scope audit

| Step | Product offered | Outcome | Evidence (this run) |
|---|---|---|---|
| `entry-audit/commonjs-require-published` | no doc states ESM-only | **hard-blocked** | 0.2.0 `require('@jkershaw/mangodb')` on Node 25.9.0 and 22.24.0: ERR_PACKAGE_PATH_NOT_EXPORTED "No \"exports\" main defined" (exports has only types+import); dynamic import() works |
| `entry-audit/commonjs-require-main` | same | **proceeded** | main (`default` condition added, CHANGELOG line 333): require works on Node 25.9 and 22.24 |
| `entry-audit/plain-js-esm` | - | **proceeded** | plain .js with "type": "module": insertOne acknowledged |
| `entry-audit/relative-links` | README, CLAUDE.md, docs/*.md | **proceeded** | script: 70 relative links and anchors checked, 0 broken |
| `entry-audit/script-inventory` | CLAUDE.md "Every script in package.json" | **proceeded** | CLAUDE.md scripts equal package.json scripts (17); no missing/extra |
| `entry-audit/initial-prompt` | docs/INITIAL-PROMPT.md | **proceeded** | reachable only by direct path (README table no longer links it); labelled "the original prompt ..." at the top |
| `atlas-and-windows/capability-gated` | - | **capability-gated** | no Atlas URI, no Windows machine, no browser (npm page, GitHub issues) |

## Reaches

Each is a point where I used knowledge a newcomer would not have, with whether a newcomer would have been stuck. The `src/` tree was **not** read to learn how to use the product; no sibling report was used to get unstuck.

| # | Journey step | What I reached for | What the surface should have said | Stuck without it? |
|---|---|---|---|---|
| R1 | `npm-install-hello-world/quickstart-run` | my knowledge that `"type": "module"` fixes it | how to run the block (finding 6). Node's own warning also names the fix | No, the warning suffices; the README is still silent |
| R2 | `test-suite-adopter/jest-first-test` | my Jest config knowledge (ESM, type-stripping, `@jest/globals`) | the Jest block's config or a pointer | Yes for a Jest user until they find Jest's TypeScript guide (the error links to it) |
| R3 | `contributor/first-change-commit` | the flags `--experimental-strip-types --test <file>` from `package.json`'s `test` script | one line in CLAUDE.md on running a single file | No, `package.json` is in the clone and one grep finds it |
| R4 | `github-install/tag-v0-2-0` → `commit-sha` | after the tag failed, I switched to a SHA from `git ls-remote` | "pin to a commit SHA" | Yes, unless they know to look at the refs |
| R5 | `published-vs-main/*` | `CHANGELOG.md` `[Unreleased]` to pick the probes | not a newcomer step; it is the comparison basis the brief asked for, and the 0.2.0 install does not contain it | n/a (reported as part of finding 3) |
| R6 | `contributor/test-mongodb-without-env-file` | reading `test/cleanup-atlas.js`, which CLAUDE.md names | that the script is a no-op without `MONGODB_URI` | No |

## Findings

### 1. High — the released package does not carry the ObjectId fix (`finding-37f14945`, revised)

Area: storage (`src/document-utils.ts`) and the published package (packaging). Breaks something: the first program that uses an `ObjectId` from the driver fails on files and works on `mongod`.

Evidence (steps `switch-to-mongodb/objectid-driver-import-published` and `-main`): 0.2.0 + `mongodb` 6.22, 7.x and 8.0.0: `find by driver ObjectId -> null`, `ids typeof Object false`, `ref: { i0: …, i1: …, i2: …, i3: … }`; `main` + `mongodb` 8.0.0: `find by driver ObjectId -> { _id: new ObjectId('…'), n: 1 }` on files and on `mongod` 8.2.4. The code fix is on `main` under `[Unreleased]` (MAN-68). Direction: a release (John's), and until then say on the README that the docs describe `main`. This run did not bump or publish.

### 2. High, objective breakage — the docs advise `import { ObjectId } from 'bson'` and it fails with the current driver (finding-23ed40b1, to the person finding-f0cba522)

Areas: docs (`docs/EXAMPLES.md` Express block, `docs/TROUBLESHOOTING.md:176`, `docs/COMPATIBILITY.md:378,425`), packaging (`bson` range), test-harness (`mongodb ^6.21.0`). Evidence: `tsc --strict`: `app.ts(40,7): error TS2769`, `(64,7): TS2322`, `(75,5): TS2322` "Property '[bsonType]' is missing in type … ObjectId"; on `mongod`, `GET /users/<id>` returned HTTP 500 `BSONVersionError: Unsupported BSON version, bson types must be from bson 8.x.x`; same probe on `main`: TS2741 and `BSONVersionError`. Direction: examples and TROUBLESHOOTING import from `mongodb`; decide the `bson` range; one CI leg on the latest driver.

### 3. High, silent data loss — README and docs describe `main`, the install is 0.2.0 (finding-67c554cf)

Areas: docs, packaging (seam). Ranked first because it loses data without a message. Evidence: the probe table in Journey 1. On 0.2.0 an unknown operator is match-all on the write path too: `deleteMany({n:{$gtt:2}})` printed `{ acknowledged: true, deletedCount: 3 }` and `countDocuments()` then returned 0; `updateMany` with the same filter reported `matchedCount: 2, modifiedCount: 2`. `main` throws code 2; so does `mongod`. The same table shows an ignored option, a different file format and a failing `require()`. Direction: a release carrying `[Unreleased]`, and a line saying which release the docs match.

### 4. High, touches safety, objective breakage — `npm run test:mongodb` dumps the environment (finding-c4fa155e, to the person finding-99ad0a2d)

Areas: packaging (`package.json`), docs (`CLAUDE.md`). Evidence: Journey 6, quoted above. Direction: guard the `export` as `test:fuzz` does, fail with a message, and add one line to CLAUDE.md on what the file contains.

### 5. High, objective breakage — "pin to a commit or tag" installs nothing for the only tag (finding-41fcf09b, to the person finding-b3d86c8c)

Areas: docs, packaging. Evidence: Journey 2. Direction: say "commit SHA", or tag a release that builds on install; state the real time.

### 6. Medium — the Quick Start has no run instruction (finding-87056a00)

Area: docs. Evidence: Journey 1. Direction: four lines (set `type: module`, `node quickstart.ts` on Node 22.18+ or `tsx`, print the result).

### 7. Medium — three snippets do not compile under `strict` (finding-276cdab0)

Area: docs. Evidence: `basic.test.ts(10,7) TS7034`, `(29,11) TS7005`, `(33,19) TS7005`; `cli.ts(18,41) TS18046`; `repo.ts(8,5) TS2322`, `(12,5) TS2322`, `(63,12) TS2304`. Direction: type `db`, give `_id` a type, compile every EXAMPLES block in a docs test.

### 8. Medium — the README's MongoDB-target step names no server version (finding-5cd32777)

Area: docs. Evidence: Journey 6, "Run against MongoDB" note above, and ledger row `contributor/readme-run-against-mongodb`. Direction: name `mongo:8.3` in the README step and say how long it takes.

## Advisory tail (friction, not filed)

- **Jest needs config the doc omits** (`test-suite-adopter/jest-first-test`).
- **The first program prints nothing** (`npm-install-hello-world/first-output`); included in finding 6's direction.
- **`UnsupportedOptionError` points to a repository path**, `docs/COMPATIBILITY.md`, which the package does not ship and the text does not link (`error-driven/unsupported-option`).
- **`HONOURED_OPTIONS` is not exported** and the support list is not in the package (`agent-consumer/honoured-options-export`); an agent in `node_modules` must follow `homepage` to GitHub.
- **`git+ssh` lockfile entry** and "skipping integrity check" warning for GitHub installs (npm's behaviour; the README could mention it).
- **No single-test command** in CLAUDE.md; **`format:check` fails on 12 files** of clean `main` (`finding-c45c58ff`).
- **The 10,000-document warning says "use insertMany instead of looping insertOne"** even when the program already used `insertMany` (the probe did); harmless.
- **`$where` and a second process** behave as the docs say but silently or destructively; API Quality owns the parity part.
- **`npm ci` prints "10 vulnerabilities (… 2 critical)"** for the dev tree; Dependency & Supply-Chain owns it.
- **Windows contributors** probably cannot run `npm test` (POSIX-only script syntax; see Scope audit; not verified, no Windows machine).
- `docs/INITIAL-PROMPT.md` is not linked from the README any more; the page still describes the original design.

## No funnel telemetry

MangoDB is a library. There is no account, hosted app, sign-up, email step, analytics or funnel, and none was looked for. GitHub Issues and the npm page are secondary human-feedback surfaces and are capability-gated here (no browser); the performed walk is the signal.

## Trend ledger

Mechanical: one row per step, stable names, four outcome words. Next run: diff by name; a row that changes outcome is a delta, a new name is `new`, a missing name is a regression in coverage. Severity is that of the finding the row feeds (blank where none).

| Step | Outcome | Severity | Finding | Delta |
|---|---|---|---|---|
| `npm-install-hello-world/install` | proceeded |  |  | new |
| `npm-install-hello-world/quickstart-run` | had to guess | Medium | finding-87056a00 | new |
| `npm-install-hello-world/first-output` | had to guess | Advisory |  | new |
| `npm-install-hello-world/data-file-matches-readme` | had to guess | Medium | finding-67c554cf | new |
| `npm-install-hello-world/node22` | proceeded |  |  | new |
| `published-vs-main/unknown-operator` | proceeded | High | finding-67c554cf | new |
| `published-vs-main/unknown-operator-write` | proceeded | High | finding-67c554cf | new |
| `published-vs-main/unsupported-option` | proceeded | Medium | finding-67c554cf | new |
| `published-vs-main/error-types` | proceeded | Medium | finding-67c554cf | new |
| `published-vs-main/drop-index-missing` | proceeded | Low | finding-67c554cf | new |
| `published-vs-main/data-dir-downgrade` | hard-blocked | Medium | finding-67c554cf | new |
| `published-vs-main/npm-page-links` | had to guess | Medium | finding-67c554cf | new |
| `github-install/tag-v0-2-0` | hard-blocked | High | finding-41fcf09b | new |
| `github-install/commit-sha` | proceeded |  |  | new |
| `github-install/bad-ref` | proceeded |  |  | new |
| `switch-to-mongodb/typescript-cast-compiles` | proceeded |  |  | new |
| `switch-to-mongodb/same-code-both-targets` | proceeded |  |  | new |
| `switch-to-mongodb/objectid-driver-import-published` | hard-blocked | High | finding-37f14945 (revised) | new |
| `switch-to-mongodb/objectid-driver-import-main` | proceeded |  | finding-23ed40b1 | new |
| `test-suite-adopter/node-test-first-test` | proceeded |  |  | new |
| `test-suite-adopter/vitest-first-test` | proceeded |  |  | new |
| `test-suite-adopter/jest-first-test` | had to guess | Advisory |  | new |
| `test-suite-adopter/snippet-compiles-strict` | had to guess | Medium | finding-276cdab0 | new |
| `test-suite-adopter/ten-thousand-warning` | proceeded |  |  | new |
| `test-suite-adopter/stale-json-array-wording` | proceeded |  | finding-c21ab42c (ended: settled) | new |
| `framework-examples/express-compiles` | had to guess | High | finding-23ed40b1 | new |
| `framework-examples/express-runs-files` | proceeded |  |  | new |
| `framework-examples/express-runs-mongod` | hard-blocked | High | finding-23ed40b1 | new |
| `framework-examples/commander-cli-runs` | proceeded |  |  | new |
| `framework-examples/commander-cli-compiles` | had to guess | Low | finding-276cdab0 | new |
| `framework-examples/fastify-compiles-runs` | proceeded |  |  | new |
| `framework-examples/repository-pattern-compiles` | had to guess | Low | finding-276cdab0 | new |
| `error-driven/unsupported-operator` | had to guess | Advisory |  | new |
| `error-driven/unsupported-option` | proceeded |  |  | new |
| `error-driven/missing-method` | had to guess | Advisory |  | new |
| `error-driven/top-level-where` | proceeded |  |  | new |
| `error-driven/second-process` | proceeded |  |  | new |
| `error-driven/unwritable-path` | proceeded |  |  | new |
| `error-driven/legacy-json-array-file` | proceeded |  |  | new |
| `error-driven/bson-version-mismatch` | had to guess | Medium | finding-23ed40b1 | new |
| `agent-consumer/types-entry` | proceeded |  |  | new |
| `agent-consumer/shipped-docs` | had to guess | Medium | finding-67c554cf | new |
| `agent-consumer/honoured-options-export` | hard-blocked | Low |  | new |
| `entry-audit/commonjs-require-published` | hard-blocked | Medium | finding-67c554cf | new |
| `entry-audit/commonjs-require-main` | proceeded |  |  | new |
| `entry-audit/plain-js-esm` | proceeded |  |  | new |
| `entry-audit/relative-links` | proceeded |  |  | new |
| `entry-audit/script-inventory` | proceeded |  |  | new |
| `entry-audit/initial-prompt` | proceeded |  |  | new |
| `contributor/clone` | proceeded |  |  | new |
| `contributor/npm-ci` | proceeded |  |  | new |
| `contributor/typecheck` | proceeded |  |  | new |
| `contributor/lint` | proceeded |  |  | new |
| `contributor/build` | proceeded |  |  | new |
| `contributor/test-types` | proceeded |  |  | new |
| `contributor/npm-test-first-run` | proceeded |  |  | new |
| `contributor/first-change-commit` | had to guess | Advisory |  | new |
| `contributor/format-check-clean-main` | had to guess | Advisory |  | new |
| `contributor/test-mongodb-without-env-file` | hard-blocked | High (safety) | finding-c4fa155e | new |
| `contributor/readme-run-against-mongodb` | hard-blocked | Medium | finding-5cd32777 | new |
| `atlas-and-windows/capability-gated` | capability-gated |  |  | new |

## Records filed

| Record | Kind | To | What |
|---|---|---|---|
| `finding-37f14945` | revised (v2) | project | the driver's ObjectId: fixed on `main`, not in 0.2.0 |
| `finding-d1b25ece` | revised (v2) | project | README/MIGRATION switching snippet: fixed since; remainder is finding 2 |
| `finding-c21ab42c` | ended `done` | project | stale JSON-array wording: settled |
| finding-23ed40b1 | finding | project | docs advise `import { ObjectId } from 'bson'` (finding 2) |
| finding-67c554cf | finding | project | README/docs vs published 0.2.0 (finding 3) |
| finding-c4fa155e | finding | project | `test:mongodb` environment dump (finding 4) |
| finding-41fcf09b | finding | project | tag install has no `dist/` (finding 5) |
| finding-87056a00 | finding | project | Quick Start has no run instruction (finding 6) |
| finding-276cdab0 | finding | project | snippets that do not compile under strict (finding 7) |
| finding-5cd32777 | finding | project | README MongoDB-target step names no server version (finding 8) |
| finding-c5cb9492 | finding | John “Sausage Roller” Kershaw | needs a release: 0.2.0 silent match-all deletes (finding 3) |
| finding-99ad0a2d, finding-b3d86c8c, finding-f0cba522 | finding | John “Sausage Roller” Kershaw | objective breakage, ranked 1 to 3 (findings 4, 5, 2) |

## Adversarial Second-Read

- **Tier:** 2 (a fresh-context sub-agent with no memory of the report-writing turn, given the report, the repo and the task text, not my conclusions). Tier 3 was not used.
- **Question:** "What is the largest item in this window that this report missed or misfiled?"
- **Reader's answer, in full (from its own probes before it read the ranking):** the README and `docs/` on `main` describe unreleased code while the published 0.2.0 behaves differently, with silent data loss as the worst case. On 0.2.0, `deleteMany({n:{$gtt:2}})` (a typo'd operator) returned `{ acknowledged: true, deletedCount: 3 }` and the collection was then empty: an unknown operator is match-all, with no warning. The 0.2.0 README says "simple JSON files" while `main` promises one document per line (0.2.0 wrote a pretty-printed array); the 0.2.0 tarball has no `docs/` and no CHANGELOG, so the newcomer cannot see what differs. It differed from the draft's row 1 (the driver `ObjectId` returning `null`); the report held that item and the seam as separate rows (1 and 3), and the reader's item is the seam with the write-path consequence ranked first.
- **Reader's other points:** the draft did not say the silent match-all reaches `deleteMany` and `updateMany` and ranked the seam third; the draft was unfinished (a `pending` ledger row for the README "Run against MongoDB" step, Appendix A.3's claim false, no Second-Read section); several `proceeded` outcomes relied on the CHANGELOG or a SHA a newcomer does not have (already logged as reaches R4 and R5); Windows was gated although the `package.json` scripts are visibly POSIX-only (possible miss, not verified).
- **Reader's spot-checks:** it re-ran the `ObjectId` `null`, the `{i0..i3}` stored reference, the unknown-operator match-all, the CJS `ERR_PACKAGE_PATH_NOT_EXPORTED`, the tag's `prepare: husky` with no committed `dist`, the `export` environment dump (with a `SECRET_TOKEN_DEMO`), the Quick Start `SyntaxError`, the `HONOURED_OPTIONS` absence and the `let db;` and `'bson'` import lines, and confirmed all. It had no `mongod` and did not re-run `tsc`, the Express 500, the NDJSON output, timings or the Node 22 results, so those are unverified by it.
- **Verdict fields:** `"judgement": "adversarial-read"`, `"outcome": "disagree"`, `"differed": "yes"`, `"disposition": "fixed in place"`.
- **What I did about it (fixed in place):** re-ran the reader's write-path probe myself (0.2.0: `deletedCount: 3`, 0 left; `updateMany` modified every document; `main` throws code 2) and added it to the ledger (`published-vs-main/unknown-operator-write`), the Journey 1 probe table and finding 3; ranked finding 3 first as silent data loss; revised `finding-67c554cf`; filed a finding to John that this needs a release; finished the README "Run against MongoDB" step (finding 8) and replaced the `pending` row; fixed Appendix A.3; noted the POSIX-only scripts under Windows as a possible, unverified miss. The reader's `proceeded`-relied-on-a-reach point is left as logged in "Reaches" (R4, R5); the rows keep the word `proceeded` because the step itself worked.

## Appendix A: scripts and commands

**A.1 Zero state.** `uname -a; sw_vers; node -v; npm -v; ps aux | grep mongod; ls .env.mongodb; npm config get cache`, then `npm install --cache <empty dir> --prefer-online`. Node 22: `npx -y node@22 -p process.execPath`.

**A.2 Link and anchor check** (run in a clone; 70 relative links, 0 broken):

```python
import re,os,glob
files=['README.md','CLAUDE.md']+sorted(glob.glob('docs/*.md'))
def slug(h):
    h=h.strip().lower(); h=re.sub(r'[`*_]','',h); h=re.sub(r'[^\w\- ]','',h); return h.replace(' ','-')
def heads(p): return {slug(m.group(2)) for m in re.finditer(r'^(#{1,6})\s+(.*)$',re.sub(r"```.*?```","",open(p).read(),flags=re.S),re.M)}
bad=n=0
for f in files:
    for m in re.finditer(r'\[([^\]]*)\]\(([^)\s]+)\)',re.sub(r"```.*?```","",open(f).read(),flags=re.S)):
        h=m.group(2)
        if re.match(r'^(https?:|mailto:)',h): continue
        n+=1; p,_,a=h.partition('#'); t=os.path.normpath(os.path.join(os.path.dirname(f),p)) if p else f
        if not os.path.exists(t): print('BROKEN FILE',f,h); bad+=1
        elif a and t.endswith('.md') and a not in heads(t): print('BROKEN ANCHOR',f,h); bad+=1
print(n,bad)
```

**A.3 Ledger check** (every name matches `^[a-z0-9-]+/[a-z0-9-]+$`, unique, one of four outcome words), run over the generated trend ledger table of this file before the PR:

```python
import re,sys
rows=[l.split('|') for l in open(sys.argv[1]) if l.startswith('| `') and l.count('|')==6]
names=[r[1].strip().strip('`') for r in rows]
ok={'proceeded','had to guess','hard-blocked','capability-gated'}
bad=[n for n in names if not re.match(r'^[a-z0-9-]+/[a-z0-9-]+$',n)]+[r[1] for r in rows if r[2].strip() not in ok]
print(len(names),'rows','dups',len(names)-len(set(names)),'violations',bad)
```

It printed `violations []` for the final file (an earlier draft had a `pending` row and two dotted names; both were fixed).

**A.4 Probes.** `probe.mjs`: `MangoClient(dir)`; `insertMany([{a:1},{a:2}])`; unique index `a_1`; then `insertOne({a:1})`, `find({}, {collation})`, `find().hint('nope')`, `dropIndex('nope')`, `find({a:{$nope:1}})`, each in try/catch printing `name`, `code`, `codeName`, constructor and message, and the first 120 characters of each file under `dir/d`. `oid.ts`: the README switching client; `insertOne({_id: id, n: 1})` with `id` from `mongodb`; `findOne({_id: id})`; `findOne({_id: new ObjectId(id.toHexString())})`; `insertOne({ref: id})`; `findOne({ref: id})`. `proc.mjs A|B`: 50 `insertOne` with a 2 ms pause into one directory from two processes. `big.mjs`: `insertMany` of 10,000 documents then `insertOne`. `test:mongodb`: `env -i PATH="$PATH" HOME="$HOME" SECRET_TOKEN_DEMO=hunter2 npm run test:mongodb`.

**A.5 What was not done.** Node 22.0 to 22.17 (no type stripping) was not available; Windows, Atlas and a browser were not available; the NestJS, aggregation, geospatial and text-search EXAMPLES blocks were not run.
