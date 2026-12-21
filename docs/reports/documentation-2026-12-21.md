# Documentation Review — 2026-12-21

Task: MAN-56. Review only: no code, config or secrets changed, and no docs beyond this report. No version bump, no publish. No follow-up task minted. (The operator note says "fix what this finds"; the plan's recorded decision `decision-83bb5c35` ("Just the task") scopes this task to the report and project findings, so the fixing happens downstream from the findings, not here.)

## Summary

The docs are readable and mostly well organised, and several of them are accurate where the project has recently worked: the GridFS section, the `Errors` section of COMPATIBILITY, the "Large collections" section of EDGE-CASES, every documented error deviation I tested, and all five area lessons that I could test by symbol. All 18 markdown files have working relative links and anchors.

The drift is concentrated in **everything written before 0.2.0 and never touched again** (README, API, EXAMPLES, MIGRATION, TESTING, TROUBLESHOOTING, most of COMPATIBILITY and EDGE-CASES), and it has one cause: the docs state facts about the code in several places, and nothing re-checks them. The coverage counts in the README are the 0.1.0 changelog numbers, still unchanged after the code grew past them. Four findings were proven against a real `mongod` 8.2.4, and three of them are things a reader will act on without a signal:

- **A doc teaches a data-loss pattern** (Finding 1): the `docs/TESTING.md` dual-target harness drops the whole database named `test`, on whatever server `MONGODB_URI` names.
- **A doc claims a feature the code does not have** (Finding 2): TTL indexes are listed "Yes", and nothing ever expires a document (80 s later MangoDB still holds the row, `mongod` does not).
- **No doc says which options are honoured** (Finding 3), and several are silently ignored with a wrong answer (`collation`, `countDocuments` `skip`/`limit`, update `hint`).

The rest is mostly "a reader trusts the doc and hits a loud failure": the headline switching pattern does not compile under `tsc` (4), the supported/unsupported tables are wrong in both directions and the counts cannot be reproduced (5), two examples call a method that is private (6), quoted error text is from before MAN-13 (7), the JSON-storage table is wrong (8), and the concurrency warning describes the wrong failure and the wrong scope (9). The agent guide (`CLAUDE.md`) lists 7 of 20 `src/` entries and 5 of 17 scripts and does not mention `docs/areas/` (11).

| # | Severity | Area | Finding |
|---|---|---|---|
| 1 | **High**, safety | unmapped (`docs/TESTING.md`) | The dual-target harness example drops the database `test` on whatever server `MONGODB_URI` names |
| 2 | **High**, breaks | unmapped (`docs/COMPATIBILITY.md`, `docs/API.md`); code in indexes (`src/index-manager.ts`) | TTL indexes are documented as supported; no document ever expires |
| 3 | **High**, breaks | unmapped (`docs/API.md`, `docs/COMPATIBILITY.md`); code storage (`src/collection.ts`) | No doc says which options are honoured; `collation`, `countDocuments` `skip`/`limit` and update `hint` are silently ignored |
| 4 | Medium, breaks | unmapped (`README.md`, MIGRATION, EXAMPLES, TESTING) | The front-door `MongoClient \| MangoClient` pattern does not compile (TS2349) |
| 5 | Medium, breaks | unmapped (`docs/COMPATIBILITY.md`, `README.md`, TROUBLESHOOTING) | Supported/unsupported tables are wrong in both directions (`$lookup` pipeline form, `$literal`); the headline counts cannot be reproduced |
| 6 | Medium, breaks | unmapped (`docs/API.md`, EXAMPLES, COMPATIBILITY, EDGE-CASES) | `.project()` and `$regexMatch`/`$regexFind` with a regex literal throw; "indexes don't optimize queries" is stale. Revises `finding-f9e126be` |
| 7 | Medium, breaks | errors (docs) | Quoted error messages and codes are from before MAN-13 |
| 8 | Medium, breaks | storage (`src/document-utils.ts`), unmapped (`docs/EDGE-CASES.md`) | "JSON Storage Differences" is wrong and incomplete; `Decimal128`, `Long`, `RegExp` and others lose their type; the sort-order list is wrong |
| 9 | Medium, breaks | unmapped (`docs/EDGE-CASES.md`, COMPATIBILITY, README) | Concurrency: the failure is lost updates, not corruption, and two clients in one process are enough |
| 10 | Medium, breaks | unmapped (`docs/API.md`, COMPATIBILITY, `CLAUDE.md`) | Proven deviations and missing API surface that no doc lists; there is no deviations register |
| 11 | Medium, breaks | unmapped (`CLAUDE.md`) | The agent guide has the wrong file layout, an incomplete command list and no pointer to `docs/areas/` |
| 12 | Low | test-harness (`package.json`, `test/fuzz/`) | `MONGODB_URI=… npm test` is right (hypothesis 1 does not hold) but takes 10+ minutes without `CI=true`, and the knob is documented nowhere |
| 13 | Low | unmapped (docs) | Stale or wrong troubleshooting, testing and migration entries (list) |
| 14 | Low, larger tidy | unmapped (`docs/`) | The same fact is kept in several files; size of move |
| 15 | Low | unmapped (`docs/reports/`, `docs/areas/`) | Reports and area lessons are not indexed from `README.md` or `CLAUDE.md`. Revises `finding-5afed00c` |
| 16 | Low | unmapped / storage / indexes | Inline comments: four stale, one missing "why" (list) |
| 17 | Low | errors (`docs/areas/errors.md`) | One area lesson is stale; the other four are true |
| 18 | Low, human decision | packaging (`package.json`) | `CHANGELOG.md` is listed in `files`, was deleted, and 0.2.0 shipped without one |
| 19 | Human decision | unmapped (`docs/INITIAL-PROMPT.md`) | Keep, move or delete the original prompt, which the README indexes as if it were a doc |

The numbers are stable identifiers (the project records cite them); the table is in rank order.

Records: findings 1, 2, 3, 4, 5, 7, 8, 9, 10, 11 filed `to: project`, plus one code record for the wrong `$week`/`$toDate`/expression-accumulator results found while running API.md; finding 6 revises `finding-f9e126be`; finding 15 revises `finding-5afed00c`; finding 14 (larger tidy), 18 and 19 (human decisions) filed as `project` findings. `finding-01e4b1b2` is ended: the review found it settled at HEAD. Findings 12, 13, 16 and 17 break nothing and stay in this report.

## Measured commit and commands

- **Commit measured:** `cf22633f90333ba99e15135247874e1d2f71e18f` (`main`, "MAN-55: Code Quality Review report (2026-12-21) (#63)"), clean tree, Node v25.9.0 locally (CI uses Node 22). `git fetch` showed `origin/main` unchanged during the run; the post-rebase check is stated under "Records filed and changed". Line numbers are at this commit.
- **Window:** the docs were last touched by the commits `e91ba4e` (MAN-54), `94818f8` (MAN-21), `e99d277` (MAN-13) and `6ae0eed` (MAN-51); `README.md`, `CLAUDE.md`, `docs/MIGRATION.md`, `TESTING.md`, `TROUBLESHOOTING.md`, `EXAMPLES.md` and `INITIAL-PROMPT.md` have not been edited since the 27 Dec 2025 docs rewrite (`9f86b85`), while `src/` was rewritten around them.
- **Method:** a claim ledger, not a read-through: each doc class was turned into checkable assertions (a path, script, export, signature, option, error text or code, count, file layout, link) and each was checked against the source or by running code, never against another doc. All probes ran in a scratch copy made with `git archive HEAD` (`node_modules` symlinked), outside the repo, with scratch data directories.

| Command | Result |
|---|---|
| `npm run typecheck` | exit 0 |
| `npm run lint` | exit 0 (ESLint, `src/` and `test/`) |
| `npm test` (MangoDB mode) | 2 556 tests, 2 555 pass, 0 fail, 1 skipped, ~15 s |
| `CI=true MONGODB_URI=mongodb://127.0.0.1:27999 npm test` (throwaway local `mongod` 8.2.4, the CI pin, scratch `--dbpath`) | 2 520 tests, 2 520 pass, 0 fail, 0 skipped, 123 s |
| the same without `CI=true` | **not completed**: stopped after more than 8 minutes inside the fuzz suites (Finding 12) |
| `npm run test:types` (`tsd`) | exit 0 |
| `npm run format:check` | **fails**: 13 files, all under `test/` (open `finding-c45c58ff`; the count is unchanged) |
| `npm pack --dry-run` | tarball holds `LICENSE`, `README.md`, `package.json`, `dist/`; no `CHANGELOG.md` (Finding 18) |
| link, anchor and path check over all 18 tracked `*.md` (Appendix B) | 0 broken links, 0 broken anchors; every backticked repo path exists |
| `tsc` over the documented snippets (scratch project, Appendix C) | 4 × TS2349, 1 × TS2341, 1 × TS2345 (Findings 4 and 6) |
| differential probes (scripts quoted in each finding) | the same call on MangoDB (`src/index.ts`) and on the throwaway `mongod` 8.2.4 |

What did not run: the Express/Fastify/NestJS/Commander examples (they need third-party packages; I checked the MangoDB names they import and the calls they make, not the frameworks), the per-operator behaviour of the 128 expression operators beyond the counts, and the geospatial examples beyond the error paths in Finding 7. The `mongod` on port 27999 was started for this run and stopped at the end (`pgrep mongod` shows none of mine).

## Scope audit (what I added to the ticket's list, including the clean results)

| Surface | What I did | Result |
|---|---|---|
| Seed hypothesis 1 (`MONGODB_URI=… npm test`) | read `package.json`, `test/test-harness.ts:267-271`, ran it | **Does not hold as drift.** `isMongoDBMode()` switches on `MONGODB_URI`, so README:105 and TESTING:343 are right, and `npm run test:mongodb` (CLAUDE.md:8) is a second way that also runs `test/cleanup-atlas.js` and `--test-concurrency=8`. The real gap is Finding 12 (it is slow without `CI=true`; nothing says so) and Finding 11 (CLAUDE.md lists only one of the two). |
| Seed hypothesis 2 (README coverage table) | counted the registries (Appendix A) | Holds: Finding 5. |
| Seed hypothesis 3 (CLAUDE.md Architecture) | listed `src/` | Holds: Finding 11. |
| Seed hypothesis 4 (small datasets, multi-process) | read README, EDGE-CASES, TROUBLESHOOTING; ran a concurrency probe | "Small datasets" is consistent with the streaming section (clean). "Multi-process" is right in direction and wrong in detail: Finding 9. |
| Seed hypothesis 5 (pre-0.2.0 behaviour that moved) | probed each: streaming cursors, index superset, error text, GridFS and `Binary`, duplicate `_id` | Streaming and index superset are documented correctly in the files MAN-21/54 touched and wrongly in the ones they did not (Findings 6, 12, 13); errors: Finding 7; GridFS: clean; duplicate `_id`: correct in the docs, stale in a code comment (Finding 16). |
| Seed hypothesis 6 (code examples) | ran API.md calls on both targets; `tsc` over the typed snippets; read every example for MangoDB names | Findings 4, 6, 3. Return shapes in API.md match the driver. |
| Seed (c): documented-deviation docs against what the prior reports proved | checked `dropIndexes(array)`, pipeline updates, `$where` | `dropIndexes(array)` is still undocumented: Finding 10, with three more. |
| `package.json` (`description`, `files`, `exports`, `engines`, scripts) | read; `npm pack --dry-run` | `description`, `exports`, `engines`, `main`, `types` are accurate. `files` lists a missing `CHANGELOG.md` (Finding 18). 17 scripts, 5 documented (Finding 11). |
| `.github/workflows/ci.yml`, `.husky/pre-commit` | read against CLAUDE.md and TESTING | CI runs coverage, MongoDB mode (pinned `mongo:8.2`), typecheck, `tsd`, fuzz. It does not run lint or format (known, `finding-c45c58ff`). TESTING and MIGRATION's CI examples are not this workflow and say nothing wrong, but they are three copies of one YAML (Finding 14). |
| `eslint.config.js`, `.prettierrc` against CLAUDE.md style claims | read | `.prettierrc` matches "single quotes, trailing commas". "Prettier enforced" is false (known). `eslint-plugin-prettier` is a devDependency the config never imports (noted in Finding 18). `test/types/**` is excluded from ESLint. |
| `LICENSE` | read | MIT, "2024 J Kershaw"; the repo's first commit is 2025-12-20. Probably a typo; nothing depends on it. |
| `test/types/index.test-d.ts` (executable API docs) | `tsd` passes; read the sections for `stats`, cursor | They assert `stats()` and the cursor shapes of MangoDB, never the compatibility with the driver's `Db`/`Collection` types: that is why Finding 4 is not caught. |
| `test/test-harness.ts` header comments | read | Accurate ("If MONGODB_URI is set"). It is also the counter-example to Finding 1. |
| `docs/INITIAL-PROMPT.md` | read | A question of intent: Finding 19. |
| `docs/areas/*.md` (5 notes, `areas.json`) | every named symbol grepped (Appendix A); every path in `areas.json` exists | 4 of 5 notes fully true; one stale count (Finding 17). |
| `docs/reports/` | read both prior reports, their open records | Cited, not re-derived. Not indexed from anywhere: Finding 15. |
| inline comments in `src/` and `test/` | grepped every `MAN-n`, `Phase n`, `getX()` and backticked identifier in a comment (Appendix B); read the comments on the non-obvious paths | Finding 16. The streaming and index-superset paths are well explained; that is clean. |
| the public `.d.ts` shape | built in scratch (`prepare` ran under `npm pack`) | The shipped types are the ones `tsc` checked in Appendix C. |

## Findings

### 1. The dual-target harness example drops the database `test` on whatever server `MONGODB_URI` names — High, safety (area: unmapped, `docs/TESTING.md`)

**The doc.** `docs/TESTING.md:264-335` ("Dual-Target Testing") gives a `createTestClient()` that, when `MONGODB_URI` is set, connects a real `MongoClient` to it and returns `cleanup: async () => { await client.db('test').dropDatabase(); await client.close(); }` (l.285-289). The usage example opens `client.db('test')` (l.322). `docs/TESTING.md:343` and `README.md:105` tell the reader to run it with `MONGODB_URI=mongodb://localhost:27017`.

**The source.** The project's own harness does the opposite on purpose: `test/test-harness.ts:292-293` names the database `_mtest_<24 hex>` per run, and `test/cleanup-atlas.js:2-3,16` only drops databases that start with `_mtest_` ("Safe to run because _mtest_ prefix is exclusively for tests").

**What is true.** `test` is the `mongosh` default database name. A reader who copies the example, with `MONGODB_URI` on a dev or shared server, drops whatever lives in `test` at the end of every run, with no prompt and no signal.

**Cost.** Data loss on a shared or long-lived dev server for anyone who follows the doc. This is the only finding here that touches safety.

**Direction.** Replace the example's fixed name with a generated, prefixed one and drop only that, or delete the example and point at `test/test-harness.ts`.

### 2. TTL indexes are documented as supported; no document ever expires — High, breaks (area: unmapped docs; code in indexes, `src/index-manager.ts`)

**The doc.** `docs/COMPATIBILITY.md:253` ("TTL | Yes | `expireAfterSeconds`"), `docs/API.md:534` ("`expireAfterSeconds: 3600, // TTL index`"), and the "Index Types 9/9" headline (`README.md:79`). `src/types.ts:428` repeats it: "documents expire after this many seconds".

**The source.** `expireAfterSeconds` is validated (`src/index-manager.ts:660-680`) and stored on the index (`:868-870`). `grep -rn expireAfterSeconds src` finds no other use: nothing reads it afterwards, and no code deletes a document.

**What is true.** Probe: `createIndex({t:1},{expireAfterSeconds:1})`, insert a document dated 100 s ago, wait 80 s, `countDocuments()`: **MangoDB 1, `mongod` 8.2.4 0** (the server's TTL monitor runs every 60 s; an earlier 1.5 s probe showed 1 on both, so the difference is the monitor, not timing).

**Cost.** Code that depends on expiry (sessions, tokens, caches, one-time codes) works in production and keeps its data forever in dev and test, and any test that asserts a row is gone cannot pass on MangoDB. Silent: the index is created and listed.

**Direction.** Either the table says "accepted and stored, never enforced" (cheapest), or the code expires on read. The doc fix is a one-line row change.

### 3. No doc says which options are honoured; several are silently ignored — High, breaks (area: unmapped docs; code in storage, `src/collection.ts`, `src/types.ts`)

**The doc.** `docs/API.md` shows each method with the options its examples use and says nothing about the rest; `docs/COMPATIBILITY.md` lists methods as "Fully supported" (l.266-278) with no per-option statement. The ticket's own question: supported versus silently ignored options.

**The source.** `countDocuments(filter)` takes no options parameter (`src/collection.ts:1373`); `FindOptions` has no `collation` (`src/types.ts:213-218`); `UpdateOptions` is `{upsert, arrayFilters}` only (`:202-205`); `AggregateOptions` is an empty interface, "Reserved for future options like allowDiskUse, batchSize, etc." (`:687-689`); `CreateIndexOptions` accepts `collation` (`:449`) and the index-build code validates it (`index-manager.ts:687-691`).

**What is true** (same call on both targets, `mongod` 8.2.4):

| Call | MangoDB | `mongod` |
|---|---|---|
| `find({s:'a'}, {collation:{locale:'en',strength:2}})` over `{s:'a'},{s:'A'}` | 1 row | 2 rows |
| `countDocuments({}, {skip: 2})` over 3 docs | 3 | 1 |
| `countDocuments({}, {limit: 1})` | 3 | 1 |
| `updateOne(f, u, {hint: 'bogus_1'})` | matches, no error | error 2 "hint provided does not correspond to an existing index" |
| `aggregate(p, {allowDiskUse: true})` | accepted | accepted (harmless) |

**Cost.** A silent wrong answer on the first use of an option the reader assumed was honoured. TypeScript callers using the MangoDB types are stopped at compile time for some of these; callers through the docs' own untyped `let db;` snippets (TESTING.md throughout) or through the driver's types are not.

**Direction.** One "options honoured / ignored" table per method, kept in COMPATIBILITY (replacing prose that is repeated per doc), and make the unsupported ones throw where the driver would. The code part is a project decision; the doc part stands alone.

### 4. The front-door `MongoClient | MangoClient` pattern does not compile — Medium, breaks (area: unmapped, `README.md`, `docs/MIGRATION.md`, `docs/EXAMPLES.md`, `docs/TESTING.md`)

**The doc.** `README.md:41-56` ("The API is identical… rest of your code works unchanged"), `docs/MIGRATION.md:35-48` and `:71-85` ("Both clients expose compatible interfaces. For type safety across both": `type AppClient = MongoClient | MangoClient`), `docs/EXAMPLES.md:18-22`, `docs/TESTING.md:268-309`.

**What is true.** Under `tsc` 5.x (strict, `NodeNext`), `const client = cond ? new MongoClient(u) : new MangoClient('./d'); client.db('x').collection('y')` fails: `TS2349: This expression is not callable. Each member of the union type … has signatures, but none of those signatures are compatible with each other`. The same error hits `MIGRATION.md`'s `AppClient` function and `EXAMPLES.md`'s `ReturnType<typeof client.db>`; handing a `MangoDb` to a function that takes the driver's `Db` (the `Db`-typed functions in EXAMPLES) is `TS2345`. It runs at runtime, so a TypeScript user finds out on their first compile. Appendix C has the file.

**Cost.** The first thing a TypeScript user does after the README does not build, and the doc's stated remedy (MIGRATION's "type safety" section) is the version that fails.

**Direction.** Document one pattern that compiles (a small shared interface that the package exports, or `as unknown as Db`) and delete the four variants.

### 5. The supported/unsupported tables are wrong in both directions, and the counts cannot be reproduced — Medium, breaks (area: unmapped, `docs/COMPATIBILITY.md`, `README.md`, `docs/TROUBLESHOOTING.md`)

**Wrong rows.**

| Doc | Says | True (MangoDB and `mongod` agree) |
|---|---|---|
| `COMPATIBILITY.md:149,179-189`, `TROUBLESHOOTING.md:329-343` | `$lookup`: "Basic form only"; the pipeline form (`let`, `pipeline`) is "NOT supported" and "returns empty results" | The pipeline form works: `{from:'o', let:{a:'$_id'}, pipeline:[{$match:{$expr:{$eq:['$_id','$$a']}}}], as:'r'}` returns the same joined row on both |
| `COMPATIBILITY.md:240` | `$literal`: "Not implemented" | Implemented (`src/aggregation/expression.ts:62`); `{$literal:'$x'}` returns `"$x"` on both |
| `COMPATIBILITY.md:239` | `$getField` "(with $$)": "Limited variable support" | `{$getField:{field:'name', input:'$$ROOT'}}` works; the row names no case that fails |
| `COMPATIBILITY.md:242` | `$sampleRate`: an unsupported *expression* | It is a *query* operator (accepted and silently matching nothing, Finding 10) |

**Counts.** `README.md:73-79` and `COMPATIBILITY.md:7-14` give 31/32, 20/20, 29/34, 121/127, 9/9 (and 24/27 for methods). They are the numbers of the 0.1.0 changelog entry (`git show 4881416^:CHANGELOG.md`) and were never recomputed. Appendix A has the counting script. What the code and the docs' own tables say:

| Row | Doc headline | Count from the doc's own table | Count from `src/` |
|---|---|---|---|
| Query operators | 31/32 | 32 rows, 1 "No" → 31 | matcher agrees except `$where`, `$sampleRate`, `$alwaysTrue/False` are accepted and do nothing |
| Update operators | 20/20 | **18 rows** | 15 operators + 4 `$push` modifiers + 3 positional forms |
| Aggregation stages | 29/34 | 29 supported + **7** unsupported = 36 | 29 `case` labels in `runStage` and `$documents` handled in `db.ts` |
| Expression operators | 121/127 | category table sums to **126** (String and Date are each one short) | registry holds **128**, plus `$literal` |
| Index types | 9/9 | 9 rows | `index-manager.ts` agrees |
| Collection methods | 24/27 | **26** "fully supported" + 3 unsupported = 29 | 26 public API methods |

The denominators (what MongoDB offers) are the manual's and cannot be derived from the repo; the numerators and the doc's own tables disagree with each other, which is enough to show the headline is stale. `$group` "12 accumulator operators" and `$setWindowFields` "22 window operators" are both correct (`accumulators.ts:285-307`; `aggregation/cursor.ts:1866-2364`).

**Cost.** A user is told a working feature (`$lookup` with a pipeline, the most-used join form) is unsupported and routes around it; a maintainer reading "121/127" believes six operators are missing when the registry has more than the numerator.

**Direction.** Delete the counts and the README copy of the table (Finding 14); fix the four rows; keep the two tables.

### 6. `.project()` and `$regexMatch`/`$regexFind` examples fail, and "indexes don't optimize queries" is stale — Medium, breaks (area: unmapped docs; revises `finding-f9e126be`)

**The docs.** `docs/API.md:46` and `docs/EXAMPLES.md:39` chain `.project({ password: 0 })` onto `find()`. `docs/COMPATIBILITY.md:260` ("Indexes enforce constraints but don't optimize queries. MangoDB performs full collection scans"), `:297` ("Query execution | Index-optimized | Full collection scan") and `docs/EDGE-CASES.md:263-265` ("Indexes Don't Optimize Queries … All queries perform full collection scans").

**The source.** `src/cursor.ts:449` declares `private project(doc: T): T`: TypeScript reports `TS2341: Property 'project' is private`, JavaScript calls it with the spec as a document and fails with `c.find(...).project(...).toArray is not a function`. The driver has a public `FindCursor.project`, so the example works on real MongoDB and fails on MangoDB, which is the opposite of the doc's promise. The supported route is `find(filter, {projection})`, which works. For indexes, MAN-51/54 added index lookups (`docs/areas/indexes.md`, `src/query-analyzer.ts`), and `docs/EDGE-CASES.md:354-356`, 90 lines further down the same file, already says "any filter an index can serve".

**A third failing example (added by the second-read).** `docs/API.md:401-402` shows `{ $regexMatch: { input: '$text', regex: /pattern/ } }` and the same for `$regexFind`. On MangoDB both throw 51105 "needs 'regex' to be of type string or regex"; on `mongod` 8.2.4 they return `true` and `{match:'pat', idx:2, captures:[]}`. A string `regex` works on both. `checkRegexArgs` (`src/aggregation/operators/string.ts:346-349`) does accept a `RegExp`, so the literal is lost before it gets there, consistent with the `RegExp → {}` round trip in Finding 8. Every `$regexMatch`/`$regexFind` test uses a string. The `RegExp` value type is the common cause; the doc shows the form every driver user writes.

**Cost.** Examples that throw in the most-read doc, and a performance limitation that has not existed since MAN-51, which makes a reader skip creating indexes.

**Direction.** `finding-f9e126be` named these three claims; all three are still present at HEAD. It is revised with the extra locations and the cause rather than re-filed.

### 7. Quoted error messages and codes are from before MAN-13 — Medium, breaks (area: errors, docs)

**The docs.** `docs/EDGE-CASES.md:408` and `docs/TROUBLESHOOTING.md:117` quote `"$near requires a 2d or 2dsphere index"`; `EDGE-CASES.md:419` quotes `"$geoNear is only valid as the first stage"`; the "Error Code Compatibility" table (`EDGE-CASES.md:428-433`) gives code `-` for three rows.

**What is true** (MangoDB and `mongod` 8.2.4 give identical output for each):

| Case | Code / name | Message |
|---|---|---|
| `$near`, no geo index | 291 `NoQueryExecutionPlans` | `error processing query: ns=<db>.<coll>Tree: GEONEAR field=loc maxdist=1.79769e+308 isNearSphere=0 … planner returned error :: caused by :: unable to find index for $geoNear query` |
| `$geoNear` after a non-empty `$match` | 40603 | `$geoNear was not the first stage in the pipeline after optimization. Is optimization disabled or inhibited?` (an *empty* leading `$match` is optimised away on both, so the example only throws with a real filter) |
| `dropIndex('nope_1')` | 27 `IndexNotFound` | `index not found with name [nope_1]` (doc: code `-`) |
| `dropIndex('_id_')` | 72 `InvalidOptions` | `cannot drop _id index` (doc: code `-`) |
| `$text`, no text index | 27 `IndexNotFound` | `text index required for $text query` (doc: code `-`) |

The three non-`$near`/`$geoNear` messages in the docs are right; the codes are not. The same table contradicts the exact-parity "Errors" section of `COMPATIBILITY.md:305-346`, which is correct.

**Cost.** Error text is an interface: a reader who searches TROUBLESHOOTING for the string their program printed finds nothing, and one who asserts on `err.code` against the table asserts `undefined`.

**Direction.** Delete the EDGE-CASES table and link COMPATIBILITY "Errors"; fix the two quoted messages and the TROUBLESHOOTING heading.

### 8. "JSON Storage Differences" is wrong and incomplete; the sort-order list is wrong — Medium, breaks (area: storage for the code, unmapped for the doc)

**The doc.** `docs/EDGE-CASES.md:291-298` lists `undefined`, `NaN`, `±Infinity`, binary data and `Decimal128` ("Native decimal | JavaScript number"). `:166-184` lists the sort order "Empty arrays, null/missing, numbers, strings, objects, non-empty arrays, ObjectId, boolean, date".

**What is true.** Round trip of one document through MangoDB and `mongod` 8.2.4 (values from the same `bson` package):

| Value | MangoDB returns | `mongod` returns |
|---|---|---|
| `Decimal128.fromString('1.50')` | plain `{bytes: …}` (**not** a number) | `Decimal128` |
| `Long` | plain `{low, high, unsigned}` | `Long` |
| `Int32(5)`, `Double(2)` | `{value: 5}`, `{value: 2}` | the numbers 5 and 2 |
| `Timestamp` | plain `{low, high, unsigned}` | `Timestamp` |
| `/ab+c/i`, `BSONRegExp` | `{}` and `{pattern, options}` | `RegExp` |
| `MinKey`, `MaxKey` | `{}` | `MinKey`, `MaxKey` |

`NaN`, `undefined` and `Infinity` behave as the table says. No open project record covers the typed-value loss (`finding-96277419` is only about matching a `BSONRegExp`), so a code finding is filed beside the doc finding. For sorting, `mongod` orders an array by its minimum element (an ascending sort puts `[1]` among the numbers, not after the objects), and puts BinData before ObjectId; MangoDB's order differs for BinData (open `finding-4802bfc0`), and the list omits BinData altogether.

**Cost.** A reader who stores a `Long` or a `Decimal128` and reads back an object, with a doc that says it comes back as a number. The failure is in the code; the doc is what makes it a surprise.

**Direction.** Replace the table with the types that actually round-trip; point the sort section at the manual instead of keeping a second, wrong, copy.

### 9. Concurrency: the failure is lost updates, not corruption, and a second client in one process is enough — Medium, breaks (area: unmapped, `docs/EDGE-CASES.md`, COMPATIBILITY, README)

**The doc.** `docs/EDGE-CASES.md:437-450`: "not safe for concurrent writes from multiple processes … May cause data corruption", with `client1`/`client2` as "Process 1/Process 2". `COMPATIBILITY.md:298`: "Single process only". `README.md:95`: "Multi-process access" is not recommended.

**What is true.** Probe (Appendix A, `p8`): two `MangoClient`s on one directory **in one process**, 200 concurrent `updateOne({_id:1},{$inc:{n:1}})` split across them, end at `n = 101`, not 200; the file is still valid JSON (writes are rename-atomic, `collection.ts:401-440`). The same 200 through one client, even through two `db.collection()` calls, give 200 (the handle is cached, `src/db.ts:90-95`). The mutex that serialises writes is per handle (`src/mutex.ts`, whose only comment is "Simple in-process mutex"; MAN-55 finding 5 and open `finding-ce0ac1d6`).

**Cost.** A test suite that opens one client per file against a shared directory (a common layout) loses writes with no error, and reads "multi-process" as "not my case". The doc's example is also the one that shows the unsafe configuration, so it cannot be told apart from the safe one.

**Direction.** "One `MangoClient` per data directory. A second client, in this process or another, loses updates silently; use separate directories." Replace "corruption" with "lost updates".

### 10. Proven deviations and missing API surface that no doc lists; there is no deviations register — Medium, breaks (area: unmapped, `docs/API.md`, COMPATIBILITY, `CLAUDE.md`)

`CLAUDE.md:55` says "Document any intentional deviations (there should be almost none)". The deviations that are documented are accurate (a clean result, below). These are proven and not documented:

| Deviation | Evidence | Doc says |
|---|---|---|
| `dropIndexes(['a_1'])` drops only `a_1` | `collection.ts:855-878` (MangoDB-only `string[]` signature); after `createIndex` a, b: MangoDB keeps `['_id_','b_1']`, `mongod` keeps `['_id_']` (driver ignores the array and drops all) | nothing (the MAN-53 report noted it, l.226) |
| `collection.stats()` is MangoDB-only | the driver 6.x `Collection` has no `stats`; `typeof` is `function` here, `undefined` there | COMPATIBILITY:278 "Fully supported"; API.md:179 |
| `updateOne(f, [{$set:…}])` (pipeline update) matches, changes nothing, returns no error | open `finding-1d9d7d93` | COMPATIBILITY:93-127 "Update Operators 20/20, Full coverage" |
| `$where`, `$sampleRate`, `$alwaysTrue/False` as top-level filters match **nothing**, with no error (`query-matcher.ts:810-816`, `:1023`), where `mongod` runs them | probe: `[]` vs the documents | COMPATIBILITY:67 "`$where` | No | JavaScript execution not supported" (a reader expects an error) |
| absent `Db` methods: `createCollection`, `collections`, `dropCollection`, `renameCollection`, `command`, `admin`, `createIndex` | `Object.getOwnPropertyNames` against the driver's `Db` (Appendix A) | `API.md` has no `Db` or `Client` section; `MangoDb` has only `collection`, `dropDatabase`, `listCollections`, `stats`, `aggregate` |
| absent: `Collection.options/indexExists/isCapped/initialize*BulkOp`, `MongoClient.startSession/withSession`, cursor `map/count/explain/maxTimeMS/collation` | same | partly: COMPATIBILITY lists `watch` and the bulk builders |
| `ObjectId` and `Binary` are not exported, so every example imports from `bson`, a transitive dependency | `src/index.ts` exports | EXAMPLES:12, TROUBLESHOOTING:190 import it without saying to install it (fails under pnpm or yarn PnP) |

**Cost.** Each is a "works in dev, fails or differs on real MongoDB" surprise, which is the failure the project exists to prevent.

**Direction.** One deviations table in COMPATIBILITY (CLAUDE.md already says to keep one) and a `Db`/`Client` list in API.md; export `ObjectId` or say to install `bson`.

### 11. The agent guide has the wrong file layout, an incomplete command list and no pointer to `docs/areas/` — Medium, breaks (area: unmapped, `CLAUDE.md`)

**The doc.** `CLAUDE.md:42-49` (Architecture) lists 7 entries; `:7-11` (Commands) lists 5 scripts; `:36` "Prettier enforced"; `:24` "Mark Linear tasks as Done"; `:55` "almost none".

**What is true.** `src/` has 17 top-level files and 3 directories (20 entries). The list omits `cursor.ts`, `index-manager.ts`, `query-analyzer.ts`, `stream-json.ts`, `mutex.ts`, `errors.ts`, `bson-format.ts`, `db.ts`, `client.ts`, `utils.ts`, `types.ts`, `index.ts` and `schema/`, which are exactly the files the area lessons are about. `package.json` has 17 scripts; the guide names 5, and not `test:types`, `test:fuzz`, `build`, `test:coverage:ci` (the CI test command) or `format:check`. It never mentions `docs/areas/`, which holds the lessons an agent most needs (for example "CI's MongoDB image must be pinned"), or `docs/reports/`. "Prettier enforced" is false (open `finding-c45c58ff`: CI and the hook run neither lint nor format, and `format:check` fails on 13 files). Tracker ids in this repo are `MAN-n`; "Linear" is a stale tool name.

**Cost.** An agent that lands in the repo cold builds its map from this file, finds 7 of 20 entries, never learns the area notes exist, and believes formatting is gated. The layout is Medium because it is wrong, not just short.

**Direction.** Replace the Architecture list with a pointer to `docs/areas/areas.json` and `src/index.ts`; list each script once (or point at `package.json`); link `docs/areas/`; fix the two claims.

### 12. `MONGODB_URI=… npm test` is right, but takes 10+ minutes without `CI=true`, and nothing says so — Low (area: test-harness)

Seed hypothesis 1 asked which command runs which target. All of these are true: `npm test` runs MangoDB mode, or MongoDB mode when `MONGODB_URI` is set (`test/test-harness.ts:267-271`); `npm run test:mongodb` reads `.env.mongodb`, first runs `test/cleanup-atlas.js` and uses `--test-concurrency=8`; `npm test` also matches `test/fuzz/tests/*.fuzz.test.ts`. What no doc says: the fuzz suites run 100 properties per run unless `CI=true` (25) or `FUZZ_RUNS` is set (`test/fuzz/config.ts:5-8,22-24`), and against a real server this took 123 s with `CI=true` and more than 8 minutes without. README:105, TESTING:343 and TROUBLESHOOTING:396 all give the bare command. In MangoDB mode the 26 dual-target fuzz tests return immediately and report as passed (open `finding-42432295`). A contributor following README:98-108 waits a long time and may conclude the suite hangs.

**Direction.** One line in the README: "`CI=true` runs the fuzz suites at 25 runs." Nothing breaks, so no record.

### 13. Stale or wrong troubleshooting, testing and migration entries — Low (area: unmapped, docs; report only)

- `TROUBLESHOOTING.md:39-53` "ENOENT: Data directory doesn't exist … `mkdirSync`": `connect()` creates the directory (probe: `connect creates dir: true`), and an insert before `connect()` also works. `:279-292` "Data not persisting: Client not connected": a client that was never connected persists normally (probe).
- `TROUBLESHOOTING.md:21` quotes an error `This package requires Node.js >= 22.0.0`; npm's message for `engines` is a `EBADENGINE` warning.
- `TESTING.md:402` "MangoDB loads all documents into memory for each operation": true for writes and sorts, false since MAN-21 for scans (`EDGE-CASES.md:340-360`).
- `TESTING.md:178-184`: `createIsolatedClient` returns a `cleanup` that never closes the client.
- `MIGRATION.md:271-292` ("Import to MangoDB"): says only "ensure ObjectIds are `{ "$oid" }`", the default of `mongoexport`. The same export also writes `{"$numberDecimal"}`, `{"$numberLong"}`, `{"$numberDouble":"NaN"}` and pre-1970 `{"$date":{"$numberLong"}}`, which MangoDB reads back as plain objects (probe with a hand-written export: only `$oid`, `$date` and `$binary` are revived).
- `MIGRATION.md:203,231` pin `mongo:7`; the project's CI pins `mongo:8.2` and says why (`ci.yml`, `docs/areas/test-harness.md`). `MIGRATION.md:220,241` use the obsolete compose `version:` key.
- `TESTING.md:202` `import fixtures from './fixtures/users.json'` needs `resolveJsonModule` or an import attribute; not said.
- Code bugs found while running the API.md expression examples on both targets (filed as one code record, not doc findings): `{$week:'$date'}` for 2023-06-15 returns 23 on MangoDB and 24 on `mongod`; `{$toDate:'12'}` returns 2001-12-01 where the server errors (code 241); `$sum`/`$avg`/`$min`/`$max`/`$stdDevPop`/`$stdDevSamp` are listed in API.md under "Accumulators (in $group)" and are rejected as expressions in `$project` ("Unknown expression $sum") where the server accepts the array forms.
- API.md `// Returns: Document[]`-style comments are right; the return shapes of `insertOne`, `insertMany`, `updateOne`, `deleteOne`, `findOneAndUpdate` match the driver's keys on both targets (clean).

### 14. The same fact is kept in several files; size of move — Low, larger tidy (area: unmapped, `docs/`)

Not a finding that breaks anything on its own, but the cause of Findings 3 to 10. Direction is subtractive; one `project` finding carries it as a size of move.

- Coverage counts: `README.md:73-79` and `COMPATIBILITY.md:7-14`. "Recommended use cases": `README.md:83-96`, `COMPATIBILITY.md:388-402`, TROUBLESHOOTING. Environment switching: README, MIGRATION (four times), EXAMPLES, TESTING. GitHub Actions YAML: MIGRATION, TESTING, and `ci.yml`. An Express example: EXAMPLES and MIGRATION. Deviations: COMPATIBILITY "Errors" and "Architectural Differences", EDGE-CASES "Small deviations" and "JSON Storage Differences" (no single register, Finding 10).
- Size without a reader: `API.md:365-522` (about 160 of 540 lines) restates one-line expression-operator signatures that the MongoDB manual defines; `EXAMPLES.md:5-338` (about 330 of 524 lines) is Express, Fastify, NestJS, a repository pattern and a Commander CLI whose only MangoDB line is the constructor. `docs/` is 3 433 lines for a 17-file public surface; the three reports add 540 more (Finding 15).
- Counts and tables that were copied once and then rotted are the clearest case: the README copy of the coverage table is wrong in four of five rows.

### 15. Reports and area lessons are not indexed from `README.md` or `CLAUDE.md` — Low (area: unmapped; revises `finding-5afed00c`)

`docs/reports/` holds two reports (three with this one) and `docs/areas/` five lessons files. `README.md`'s docs table (l.60-69) links eight docs and neither directory; `CLAUDE.md` names neither; `docs/TESTING.md` and `docs/areas/areas.json` do not mention `docs/reports/`. Open `finding-5afed00c` already says this for `reports/`; it is revised to include `docs/areas/` and the second and third reports. Open `finding-ef733ae4` (the MAN-53 report restates ten filed findings, pinned to `e99d277` line numbers) is still true: the reports are point-in-time and decay against the code, which is the argument for indexing them as such rather than as docs.

### 16. Inline comments — Low (area: storage, indexes, unmapped; report only)

The comments on the non-obvious paths are good: `stream-json.ts:1-25` (why a streaming reader exists), `collection.ts:344-358` (`streamIfScan`: "a scan is always a correct answer"), `fileStamp` and the atomic write, the index-superset rule. Stale or missing, as prose:

- `src/gridfs.ts:296-298`: "Raised here because `MangoCollection.insertOne` does not enforce `_id` uniqueness." False since MAN-13 (probe: `insertOne({_id:1})` twice gives 11000 from the collection). `docs/areas/storage.md` says the check is redundant; open `finding-9964603e` tracks removing it, and the comment is the stale half.
- `src/index-manager.ts:23`: "Result of `getGeoIndexInfo()`": no such function exists.
- `src/types.ts:209-212`: `FindOptions` is documented as "find and findOne" with `sort` and `skip` "(findOne only)"; `find()` takes the same options object (`collection.ts:1177`).
- 22 "Phase n" labels (4 in `src/`: `index-manager.ts:889`, `types.ts:283,447,489`; the rest in `test/`, including 6 in `test-harness.ts` and a dozen test-file headers) point at planning docs that `9f86b85` deleted.
- `src/mutex.ts:2` "Simple in-process mutex" does not say it is per handle, which is the fact Finding 9 and MAN-55 finding 5 depend on.

No stale `MAN-n` reference was found: every ticket id named in a comment (13, 21, 28-34, 40, 46, 51, 54) exists in the history. The code-quality finding about the misplaced `compareValues` JSDoc is MAN-55's and is not re-flagged.

### 17. One area lesson is stale; the others are true — Low (area: errors; report only)

Every symbol and path named in `docs/areas/{errors,indexes,packaging,storage,test-harness}.md` exists (Appendix A), the CI pin is `mongo:8.2`, `prepare` is `husky && npm run build`, and `docs/areas/areas.json` points only at paths that exist. One concrete claim is stale: `errors.md` ("MAN-13 … left seven classes in `src/geo/errors.ts` … that nothing threw"): the file now has two classes and both are thrown (`GeoIndexRequiredError` twice, `GeoNearIndexRequiredError` once). The lesson's principle stands; the history in it is out of date, and no ticket is named for the cleanup. The MAN-53 report counted 38 of 54 changed files unmapped by `areas.json`; that is still the shape of the registry (all of `aggregation/`, `geo/`, `schema/`, `query-matcher.ts`, `update-operators.ts`, `utils.ts`, `types.ts` have no area).

### 18. `CHANGELOG.md` is listed in `files`, was deleted, and 0.2.0 shipped without one — Low, human decision (area: packaging)

`package.json` `files` is `["dist","CHANGELOG.md"]`. The file was added in `d6f729d` (#41) and deleted by the squash commit `4881416` ("Fix MAN-40, bump version", #48). `npm pack --dry-run` silently skips the missing entry, so nothing breaks, but the 0.1.1 package carried a changelog and 0.2.0 does not, and 0.2.0 has user-visible changes an upgrader needs (typed error classes now report `name: 'MongoServerError'`, streaming cursors, GridFS, `Binary`). No doc points at a changelog. This is the maintainer's release decision (restore it, or drop it from `files`), so it is a human-decision record, not a fix. `eslint-plugin-prettier` is a devDependency the ESLint config never imports (config, not docs: noted here only).

### 19. `docs/INITIAL-PROMPT.md`: keep, move or delete — human decision (area: unmapped)

The file is the project's first AI prompt, kept "as part of our 'open source with AI' philosophy" (l.3) and indexed in the README's docs table (`README.md:69`) beside the API reference. Parts have been overtaken (it says "no configuration options", "no performance optimizations until correctness is complete", and "set up the documentation files listed above", with no list), so a newcomer or an agent can read it as the spec. This is a question of intent, not drift. Recommendation: keep the file, drop its row from the README index, and say in `CLAUDE.md` that it is history. Filed as a human decision, not a doc fix.

## What is clean (so the next review does not re-derive it)

- **GridFS** (`COMPATIBILITY.md:350-370`, `API.md:182-202`, `MIGRATION.md:251-269`): file layout, no `chunks` collection, `start`-without-`end` error text, the bucket-name refusal, `openUploadStream().id`, rename and delete all match on both targets.
- **COMPATIBILITY "Errors" section** and its known-differences table: the two rows I could test (a unique index on an array field is not enforced per element; a second text index is allowed) are true and the real server rejects both.
- **EDGE-CASES "Large collections and cursor iteration"** (l.335-385): matches `docs/areas/storage.md` and the code.
- **Return shapes** in `API.md` (`insertOne`, `insertMany` with `insertedCount`, `updateOne`, `deleteOne`, `findOneAndUpdate` returning the document, `createIndex` returning the name, `indexes()`), `bulkWrite` ordered default stopping at the first error, `drop` of a missing collection, `rename`, `dropIndexes()`: identical on both targets.
- **README Quick Start** runs as written; the on-disk layout (`<db>/<collection>.json`, `<collection>.indexes.json`, GridFS `<bucket>/<id>`) is as documented.
- **`package.json`**: `description`, `exports`, `main`, `types`, `engines` and the documented scripts that exist.
- **Links and anchors**: none broken in 18 files. **`tsd`**, `typecheck`, `lint` pass; the suite passes in both modes.
- **Area lessons**: all symbols exist except the one stale count in Finding 17.

## Records filed and changed

Source for each: "Documentation Review, 2026-12-21".

Filed as `finding`, `to: project`:

| Finding | Record | Kind |
|---|---|---|
| 1 dual-target harness drops `test` | `finding-bf78cbd6` | safety |
| 2 TTL claimed, never enforced | `finding-ef9f69bb` | breaks |
| 3 option support undocumented / silently ignored | `finding-86f19d93` | breaks |
| 4 front-door union pattern does not compile | `finding-d1b25ece` | breaks |
| 5 supported/unsupported tables and counts | `finding-5b4033b5` | breaks |
| 7 quoted error text and codes | `finding-43aff6d4` | breaks |
| 8 JSON-storage table and typed-value loss | `finding-22a93959` | breaks |
| 9 concurrency failure mode and scope | `finding-88d52efd` | breaks |
| 10 undocumented deviations and API surface | `finding-06c11673` | breaks |
| 11 agent guide | `finding-41d12596` | breaks |
| 14 doc set, size of move | `finding-07695880` | larger tidy |
| 18 `CHANGELOG.md` in `files` | `finding-ee6525b6` | human decision |
| 19 `INITIAL-PROMPT.md` | `finding-8e024159` | human decision |
| 13 wrong `$week`/`$toDate`, expression accumulators (code) | `finding-fb24f257` | breaks |

Revised (backlog-first; not re-filed):

- `finding-f9e126be` (three wrong claims): re-verified, all three still present; Finding 6 (including the regex-literal example the second-read added) is its new text, with the two extra locations and the cause of the `.project()` failure. A record for Finding 6 was filed by mistake as `finding-46aea04a` and ended `declined` as a duplicate straight away.
- `finding-5afed00c` (nothing points to `docs/reports/`): now three reports, and `docs/areas/` is also unlinked (Finding 15).

Ended: `finding-01e4b1b2` (multikey index misses element equality): settled by MAN-54. Re-run at `cf22633`: `createIndex({tags:1})`, `insertOne({tags:['x','y']})`, `find({tags:'x'})` returns 1 row on MangoDB and on `mongod` 8.2.4; `docs/areas/indexes.md` says MAN-54 closes it.

Linked, not filed (a doc that states buggy behaviour as fact links the code record): `finding-1d9d7d93` (pipeline updates, Finding 10), `finding-ce0ac1d6` (per-handle mutex, Finding 9), `finding-4802bfc0` (type order and BinData, Finding 8), `finding-c45c58ff` (Prettier not enforced, Finding 11), `finding-9964603e` (GridFS `_commit`, Finding 16), `finding-ef733ae4` (Finding 15), `finding-42432295` (fuzz passes silently without a server, Finding 12), `finding-81075d20` (mongo 8.3 `dropIndex`, `docs/areas/test-harness.md` and `ci.yml` already say why `mongo:8.2` is pinned: true).

Left open and still true at `cf22633`: the other 31 open project records. None other than the three above was settled or made untrue by what this review found.

Nothing is addressed to a person: no live secret, nothing about the person's own systems. Findings 12, 13, 16 and 17 and the "clean" results are report-only (they break nothing). The two human decisions (18, 19) are for the maintainer.

**Rebase check.** `origin/main` was `cf22633` when the run began and when the PR was opened; the line numbers in this report are at that commit.

## Adversarial Second-Read

**Tier used: Tier 2.** A fresh-context sub-agent (no `fork`) with no memory of the report-writing turn. It was given the repo path, the report path, the surfaces in scope, a real `mongod` 8.2.4 on a scratch port to compare against, and the question below; it was not given this run's notes or any hypothesis, and was told to work in a scratch copy. It was read at head `b4c03aa4f7d25c0fb9ba38a9d8b899ba4e31bac7`.

**Question:** "What is the largest item in this window that this report missed or misfiled?"

**Reader's full answer (condensed only where it quoted a probe table):**

*Top answer: the API.md `$regexMatch`/`$regexFind` example throws on MangoDB, and the report misses it.* `docs/API.md:401-402` shows `{ $regexMatch: { input: '$text', regex: /pattern/ } }` and the same shape for `$regexFind`. Probed against `mongod` 8.2.4: with a regex literal MangoDB throws 51105 "needs 'regex' to be of type string or regex" (also with `options:'i'` and inside `$expr`) where the server returns `true` / `{match, idx, captures}`; a string `regex` works on both. `checkRegexArgs` (`string.ts:343-357`) accepts `instanceof RegExp`, so the literal is most likely already `{}` when it arrives (the report's own `RegExp → {}`). Every `$regexMatch`/`$regexFind` test uses a string. It is the only API.md example the reader found that throws on MangoDB and works on MongoDB, and the report's claim to have run the API.md calls should have caught it; it is arguably worse than `.project()` because no workaround is stated.

*Runners-up:* (1) `{ $week: '$date' }` is wrong and silent: 23 on MangoDB, 24 on `mongod` for 2023-06-15 (found in a 112-example sweep). (2) Finding 1 is over-ranked: it is an illustrative helper that touches the default scratch database name, whereas TTL (2) and the ignored options (3) are silent wrong answers in normal use; the reader would put 2 and 3 on par with 1 or above it. (3) Smaller drifts not in the report: `$toDate:'12'` returns 2001-12-01 where the server errors; `$sum`/`$avg`/`$min`/`$max`/`$stdDevPop`/`$stdDevSamp` fail as expressions in `$project`; `$bucketAuto` null handling differs.

*Verdict on the report's own top item:* "only partly": the High/Medium ordering is defensible; the main failure is coverage, since the "ran API.md calls on both targets" check skipped the aggregation-expression section.

**Outcome: disagree. Differed: yes** (the reader's top item is not the report's top item, Finding 1). **Disposition: fixed in place.**

What I did with it:

- Re-ran the probes myself on both targets: the regex literal throws on MangoDB and works on `mongod` (`$regexMatch`, `$regexFind`); `$week` 23 vs 24; `$toDate:'12'` 2001-12-01 vs error 241; `$sum` as an expression "Unknown expression" vs 3. All confirmed.
- The regex-literal example is added to Finding 6 (`finding-f9e126be` revised again), with its likely common cause in Finding 8. The `$week`, `$toDate` and expression-accumulator results are code bugs: listed in Finding 13 and filed as one code record (`finding-fb24f257`). `$bucketAuto` null handling I did not probe.
- Not adopted: the re-ranking of Finding 1. It stays High because it is the only finding where the doc's own instruction destroys data (the example's `cleanup` drops a database by a name the reader's server may already use), where 2 and 3 are wrong answers and a missing feature. I state the disagreement here rather than reorder: the severity scheme was fixed before the review ("data loss with no signal" is High), and TTL and options are also High, so the ranking among Highs is a tie, not an inversion. The report's own check should have covered the aggregation section; it did not, and Appendix A now says which probes ran.
- The report's head differs from the one the reader read only by this section, the Finding 6 and 13 additions, and the summary lines that cite them.


## Appendix A: probes and counting scripts

Probes were run from outside the repo, in a `git archive` copy of `cf22633` with a symlinked `node_modules`, against a throwaway `mongod` 8.2.4 on port 27999 with a scratch `--dbpath` (stopped afterwards). Each probe calls the same function on `MangoClient` and on the driver's `MongoClient` and prints both results.

```ts
// dual.ts: the harness every dual-target probe shares
const mango = new MangoClient(mkdtempSync(join(tmpdir(), 'probe-')));
const mongo = new MongoClient('mongodb://127.0.0.1:27999');
const dbs = { mangodb: mango.db(name), mongodb: mongo.db(name) };
export async function both(label, fn) {
  for (const [k, db] of Object.entries(dbs)) {
    try { console.log(label, k, 'ok', JSON.stringify(await fn(db))); }
    catch (e) { console.log(label, k, 'ERR', e.name, e.code, e.codeName, e.message); }
  }
}
```

The probes quoted by finding, each a one-liner over `both`:

- Finding 2: `createIndex({t:1},{expireAfterSeconds:1})`; `insertOne({t:new Date(Date.now()-1e5)})`; sleep 80 s; `countDocuments()` → MangoDB 1, `mongod` 0.
- Finding 3: `find({s:'a'},{collation:{locale:'en',strength:2}})`, `countDocuments({}, {skip:2})`, `countDocuments({}, {limit:1})`, `updateOne(f,u,{hint:'bogus_1'})`.
- Finding 5: the `$lookup` pipeline form, `{$literal:'$x'}`, `{$getField:{field:'name',input:'$$ROOT'}}`.
- Finding 7: `find({loc:{$near:…}})` with no index, `aggregate([{$match:{a:true}},{$geoNear:…}])`, `dropIndex('nope_1')`, `dropIndex('_id_')`, `find({$text:…})` with no text index.
- Finding 8: `insertOne` of `Decimal128`, `Long`, `Int32`, `Double`, `Timestamp`, a `RegExp`, `BSONRegExp`, `MinKey`, `MaxKey`, `NaN`, `undefined`, then `findOne`; `sort({k:1})` over null, missing, `[]`, `[1]`, 5, `'str'`, `{a:1}`, BinData, ObjectId, boolean, Date.
- Finding 9: two `MangoClient`s on one directory, `Promise.all` of 200 `updateOne({_id:1},{$inc:{n:1}})` split by parity; read `n`.
- Finding 6 (second-read): `aggregate([{$project:{m:{$regexMatch:{input:'$text',regex:/pattern/}}}}])`, and `$week`, `$toDate:'12'`, `$sum:[1,2]` as expressions.
- Finding 10: `dropIndexes(['a_1'])` after `createIndex` a and b; `typeof collection.stats`; `find({$where:'this.v > 1'})`, `find({$sampleRate:1})`, `find({$alwaysTrue:1})`; `updateOne(f,[{$set:{z:1}}])`; `Object.getOwnPropertyNames(X.prototype)` for each of `Db`, `Collection`, `MongoClient`, `FindCursor` against the Mango class, listing what is missing.

Counts from `src/`:

```ts
import { operators } from './src/aggregation/operators/index.ts';
console.log(Object.keys(operators).length);   // 128 (+ $literal, special-cased in expression.ts:62)
```

By category in `operators/index.ts`: arithmetic 17, string 20, comparison 7, boolean 3, conditional 4, array 22, set 7, type 10, date 20, object 3, trigonometry 15 = 128. `grep -c "case '\$" ` over the `runStage` switch gives the 29 stages; `accumulators.ts:285-307` gives 12 accumulators; the window switch in `aggregation/cursor.ts` gives 22 operators. `MangoCollection` has 26 public API methods.

Area-lesson symbols checked (each exists in `src/` unless noted): `expressionParseError`, `asWriteError`, `formatValueForError`, `formatServerValue`, `codeNameFor`, `MONGO_ERROR_CODES`, `readDocumentsWithStamp`, `isBuiltFor`, `tryIndexLookup`, `IndexData.multikey`, `builtIndexInfos`, `isIndexableOperand`, `keyTypeRank`, `compareKeyValues`, `indexLookupCount` (also in `test/`), `isBinaryValue`, `isObjectIdLike` (exported, `document-utils.ts:525`), `checkUniqueConstraints`, `indexFilePath`, `streamDocuments`, `streamIfScan`, `hasTextSearch`, `valuesEqual`; `createGridFSBucket` and `INDEX_SCAN_SEED` live in `test/`.

## Appendix B: link, path and comment scans

`links.py` (not committed; run from outside the repo): for every tracked `*.md`, outside fenced code, it resolves each `](relative)` link against `git ls-files`, checks each `#anchor` against the target's headings (GitHub slug rules), and checks every backticked repo path. Result: 18 files, 0 broken links, 0 broken anchors, 0 backticked repo paths that do not exist (the 78 raw hits were bare file names such as `ci.yml` in prose, checked by hand).

`comments.py`: for every `//` or `*` comment line in `src/` and `test/`, extracts backticked identifiers and `name()` calls and reports those with no declaration anywhere (24 hits, 3 real: `getGeoIndexInfo()` and two descriptive ones; the rest are English words and external names such as `Buffer`). Separately `grep -rn -o 'MAN-[0-9]*' src test` for ticket ids and `grep -rn 'Phase [0-9]'` for the stale phase labels.

## Appendix C: the type-check of the documented snippets

A scratch project outside the repo (`tsc --noEmit`, `strict`, `NodeNext`, types from the package's `src/index.ts` and the installed `mongodb` 6.21):

```ts
import type { MongoClient, Db, Document } from 'mongodb';
import { MongoClient as RealClient } from 'mongodb';
import { MangoClient } from '../head/src/index.ts';

type AppClient = MongoClient | MangoClient;                       // MIGRATION.md:78
export async function getUsers(client: AppClient): Promise<Document[]> {
  return client.db('myapp').collection('users').find({}).toArray(); // TS2349
}
const client = process.env.MONGODB_URI                             // README.md:50
  ? new RealClient(process.env.MONGODB_URI) : new MangoClient('./data');
client.db('x').collection('y');                                    // TS2349
new MangoClient('./d').db('x').collection('y').find({}).project({ password: 0 }); // TS2341
const f = async (db: Db) => db.collection('a').countDocuments();
f(new MangoClient('./d').db('x'));                                 // TS2345
```
