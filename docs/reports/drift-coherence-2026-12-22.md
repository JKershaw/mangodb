# Drift & Coherence Review — 2026-12-22

Task: MAN-98. Review only: no code, config or secrets changed. No version bump, no publish. No follow-up task minted. (The operator note says "fix what this finds"; the recorded decision `decision-d9f63036` scopes this task to the report and project findings, so the fixing happens downstream from the findings, not here.)

**This is the baseline run.** There is no earlier Drift & Coherence report. Every row of the trend ledger is therefore `new` against this family, and the "measured at" values below are the numbers the next run diffs against. Where a finding extends a record a sibling review already filed, the ledger says `extends <record>`.

## Summary

The drift this review was built to find is mostly **already on the backlog**: 219 open project findings, of which about 80 are drift-shaped (second copies of a decision, parallel type tables, registers that disagree with code). The five sibling reports and the MAN-64..MAN-97 pieces found and filed most of what a cross-module read turns up. What this run adds is (1) a measurement of the whole window, (2) a clean result for the parse-at-the-command contract and for the options of the collection *methods*, and (3) **two new findings** (a projection that leaks a field it was told to hide; a unique index that enforces nothing) and three measured corrections to records that exist.

The window `e91ba4e..9062587` (56 commits, MAN-64..MAN-97) did what it set out to do. At the command, an invalid filter, expression, update pipeline or nested pipeline now throws on an empty collection exactly where `mongod` 8.2.4 does (40 probes, no divergence; Appendix A). Every option the collection methods honour acts as `mongod` acts (14 probes, one deliberate refusal); the options of `createIndex` are not under that rule (finding 2). Bare BSON classification outside `src/bson-types.ts` is **zero** sites, and `src/` has no `eslint-disable`, `@ts-*` or `TODO`.

| # | Severity | Area | Finding | Trend |
|---|---|---|---|---|
| 1 | High, touches safety | unmapped (`src/utils.ts`) with storage (`src/collection.ts`, `src/cursor.ts`) | A `find` projection honours only the literal `1` and `0`; `false`, other numbers, strings and expressions silently return the whole document, so `{ ssn: false }` returns `ssn` | new |
| 2 | High | indexes (`src/index-manager.ts`) against the options register | `createIndex` accepts `collation` and never applies it: a case-insensitive unique index lets `'a'` and `'A'` both in (`mongod`: E11000); a hidden index can be hinted | new (second-read) |
| 3 | Medium | unmapped (`src/types.ts`) with unmapped (`src/aggregation/cursor.ts`) | `PipelineStage` types 14 of the 29 stages the engine runs and `COMPATIBILITY.md` lists as supported; 9 of 10 pipelines I compiled are TS2353 | extends `finding-0b0c2b5f` (revised: 15 missing, not one) |
| 4 | Medium, larger tidy | unmapped (`src/utils.ts`, `src/query-matcher.ts`, `src/aggregation/`) | The import cycle is two cycles (11 + 4 modules, 15 of 67 files); one edge, `utils.ts → query-matcher.ts`, holds the 11 together: cutting it leaves a 5-module cycle | extends `finding-ddbeaffb` (revised) |
| 5 | Medium | unmapped (`docs/areas/areas.json`) | 70% of `src/` lines and 65% of the window's `src/` file changes sit in no area, including the whole parse-at-the-command contract | extends `finding-80771525` (revised) |
| — | none | — | Clean results and items owned elsewhere (see Scope audit) | — |

Nothing here breaks a build, and no live secret was found. Finding 1 touches safety and finding 2 lets duplicate data in; both are filed as such.

## Measured commits and commands

| Item | Value |
|---|---|
| HEAD measured | `90625877c07888fcd1c2c9011dfa2a1a48dcf220` (`main`, MAN-45, #119) |
| Window | `e91ba4e6f8e8cdc7913690a650c010bea6d931ac..HEAD`, 56 commits, MAN-64..MAN-97 and the report PRs. Superset: `e99d277..HEAD` |
| Prior reports measured at | `cf22633` (Code Quality, Documentation), `e91ba4e` (window start) |
| Real MongoDB | `mongod` 8.2.4 on a throwaway port (27999) and `--dbpath` in the scratchpad; driver `mongodb` 6.21.0. CI pins `mongo:8.3` and MangoDB tracks 8.3, so a divergence below is a 8.2.4 divergence; none of the findings rests on a 8.2/8.3 difference. The workstation's own `mongod` was not touched |
| Node | v25.9.0 locally (CI uses 22; `engines` says `>=22`) |
| `npm run lint` | exit 0 |
| `npm run typecheck` | **failed locally** with TS2307 for `bson6` and `bson7` in `test/integration/bson/bson-copies.test.ts`. The local `node_modules` was installed on 16 Dec, before MAN-70 added the `bson6`/`bson7` aliases to `devDependencies`; this is a stale install, not a repo defect. See "Run results" for the re-run after `npm ci` |
| `npm run format:check` | exit 1: 12 files, all under `test/` (Code Quality measured 13) |
| `npx tsc --noEmit --noUnusedLocals --noUnusedParameters` | stdout only: `src/client.ts:24 connected` (src), plus test-only `_target`, `_err`, `_GeoDocument`, `name` and the two `bson6`/`bson7` errors |
| `npm test` (MangoDB mode) | see "Run results" |
| Real-MongoDB mode | see "Run results" |
| Cycle scan | `graph.mjs`, a throwaway script (Appendix B), plus the prior report's own `cycles.mjs` run unchanged |

## Run results

| Command | Result |
|---|---|
| `npm run lint` | exit 0 |
| `npm run typecheck` | first run on the stale local `node_modules`: exit 2 (TS2307 `bson6`, `bson7`, installed 16 Dec, before MAN-70). After `npm ci --ignore-scripts`: **exit 0** |
| `npm run format:check` | exit 1, 12 files, all under `test/` |
| `npm test`, MangoDB mode (stale install) | 21 001 tests, 20 973 pass, 27 skipped, **1 fail**: `test/integration/bson/bson-copies.test.ts`, the missing `bson6`/`bson7` aliases. Re-run of that file after `npm ci`: 8 of 8 pass. So: no failure that is not the stale install |
| `npm test`, real MongoDB (`MONGODB_URI` on `mongod` 8.2.4, `CI=true FUZZ_RUNS=25`) | 19 858 tests, 19 757 pass, 4 skipped, **97 fail**. **This does not show a MangoDB defect, and I did not prove it does not.** CI pins `mongo:8.3` and the suite tracks 8.3 (`docs/areas/test-harness.md`); I only had 8.2.4. The failures cluster where MAN-70 says 8.3 answers differ from 8.2: `$split`/`$replaceOne`/`$replaceAll` with a regex (the server answers code 10503900 "found: regex"), bad-hint on every verb, `dropIndex` of a missing index, `$near`/`$nearSphere` argument errors, the parse-time oracle. 8.3 itself was not available, so the split between "8.2/8.3 difference" and "real divergence" is not established; run the same command against `mongo:8.3` to settle it |
| 8.2.4-vs-8.3 | no finding in this report rests on an 8.2/8.3 difference: each probe above was a wrong-answer or accepted-invalid-input case on 8.2.4 that the repo's own docs state the same way for 8.3 |

Note for the next run: the suite is not green on the previous minor of the server, by design; a local run needs `mongo:8.3`.

## Scope audit

The ticket's list was a floor. Each surface below was read or probed; clean ones are stated.

| Surface | What I did | Result |
|---|---|---|
| Parse-at-the-command contract vs every entry point | 40 invalid-input probes (filter, `$expr`, update pipeline, `$lookup`/`$unionWith`/`$facet`/`$graphLookup` sub-pipelines, `$group`/`$setWindowFields` expressions, bulk entries, cursors' `hasNext`/`next`/`forEach`/iterate/`explain`/`count`) on an **empty** collection, MangoDB with `MANGODB_PARSE_TRIPWIRE=1` against `mongod` 8.2.4; caller census of `matchesFilter`/`evaluateExpression`/`prepareFilter` | **Clean for filters, expressions and pipelines**: every probe throws at the command on both targets. The inputs the contract does not cover (an update document, a find `projection`, a sort direction, `bulkWrite([])`, an index key spec, a `$out` name, `partialFilterExpression`) diverge and are each owned elsewhere or finding 1; see Owned elsewhere |
| `hint` validation by collection state | 15 methods × never-created / created-empty / one-document, both targets (Appendix A.3) | **Clean**: MangoDB matches `mongod` in all 45 cells. (My first probe showed a divergence on "empty"; it was my probe, which compared a created collection on `mongod` with a never-created one on MangoDB. Recorded so the next run does not repeat it.) |
| `HONOURED_OPTIONS` vs what the methods do | 14 probes that set an honoured option to a valid value (`ordered`, `skip`, `limit`, `sort`, `projection`, `returnDocument`, `arrayFilters`, `hint`) and compared the result, plus the call census of `validateOptions` | Collection methods: **clean**, results equal; the one divergence, `includeResultMetadata`, is the designed `UnsupportedOptionError`. `validateOptions` is called by all 17 option-taking verbs. **`createIndex` is outside the map** and takes a large option bag (`unique`, `collation`, `hidden`, `partialFilterExpression`, `expireAfterSeconds`, …): `collation` and `hidden` are accepted and not honoured (**finding 2**, found by the second-read, not by my first pass) |
| `COMPATIBILITY.md` vs behaviour | Read what `compatibility-options` and `compatibility-surface` pin; compared the doc's stage and expression lists with `KNOWN_STAGES` and the `operators`/`parsers` registries | Stages: all 29 named. Expression operators: 134 registered, 134 with a parse function (no operator without a parser), 22 not named individually because the doc lists categories "etc."; `API.md` carries examples. Not a drift |
| `src/types.ts` vs implementation | Compiled ten literal pipelines; read `ProjectionSpec`; compared `PipelineStage` with `KNOWN_STAGES` | **Findings 1 and 3** |
| `src/index.ts` exports vs `package.json` `exports`/`files` | Read both | One entry point, `dist/` only. `dist/` is git-ignored and built by `prepare` (`docs/areas/packaging.md`); 22 public-signature types not exported is `finding-86e18e3e` |
| Import direction | `graph.mjs` (value and type edges, layers from the ticket) | **Finding 4**; one upward value edge (`utils.ts → query-matcher.ts`), one upward type-only edge (`types.ts → schema/types.ts`) |
| `docs/areas/areas.json` vs the tree | Line counts and window file changes per area | **Finding 5** |
| BSON classification | `grep instanceof ObjectId|Decimal128|Long|Binary|Timestamp` and `_bsontype` outside `src/bson-types.ts` | **Zero sites**. The canonical classifier holds. The `toHexString()` id-to-string rule is still written inline in 9 places (`finding-fdfc4871`-class, owned) |
| Error construction | Counted `throw new Error(` and the three error homes | 13 bare sites (Code Quality: nine). 9 are internal invariants or test seams (`requires database context` ×5, `internal:` ×2, tripwire, fault injection, key-state); 2 are reachable by a value only (`date.ts:363,528`, an Invalid `Date` literal); 1 invariant `collection.ts:2270`. The three homes are coherent: `errors.ts` the named classes, `aggregation/stage-errors.ts` message builders (it holds no class), `geo/errors.ts` two classes. Code spelling is `finding-d2e8ac59` |
| Escape hatches | `as unknown as`, `eslint-disable`, `@ts-`, `TODO|FIXME|HACK` in `src/` | `as unknown as`: 19 (collection 6, aggregation/cursor 4, stage-errors 3, index-manager 2, operators/object 2, db 1, type-conversion 1); `eslint-disable`/`@ts-`/`TODO`: **0** (Code Quality found one lint escape: improved). `_getBSONTypeOrder` is gone |
| Sync vs async file I/O, atomic writes | `grep` for sync `fs` and for writers outside `collection-file.ts` | No sync `fs` in `src/`. Writers outside `collection-file.ts`: `index-manager.saveIndexes` (temp + rename), `gridfs` byte rename, `collection.drop`/`rename` unlink; all under `withLocks`. Coherent |
| Which write paths take the lock | `withLocks` call sites vs write sites | `collection.ts` ×16, `db.ts`, `gridfs.ts` ×3. Coherent |
| Dead exports | Scan of exports with no importer (Appendix B) | 2 dead (`normalizeTimeUnit`, `mergeVars`; `finding-f8244b1c`, unchanged); 19 exports exist only for tests (counters, fault hooks), listed in Appendix B; 81 are exported and used only in their own file |
| Tests vs `test-harness.ts` | Counted harness users and direct client constructors | 104 test files use the harness; 19 construct `MangoClient` directly, all MangoDB-only storage, lock and format tests where a second target makes no sense. `CLAUDE.md` says "all tests must pass against both"; the carve-out is not written down. Noise: nothing breaks |
| Gates | `CLAUDE.md` commands vs `package.json` scripts vs `ci.yml` vs `.husky` | Every script is in `CLAUDE.md` and the reverse. Lint and `format:check` still run in no gate (`finding-c45c58ff`, unchanged); `format:check` fails on 12 files |
| `dist/` | `.gitignore`, `package.json` | Ignored, built by `prepare`; `test:types` needs a build (CI builds first). Coherent |

**Owned elsewhere** (probed and confirmed still true; not refiled). Update document operators and conflicts: `finding-93eda4eb`, `finding-06bb7491`, `finding-2128fff9`. Sort directions and forms: `finding-59833952`. Verb argument shapes and `bulkWrite([])`: `finding-8d5babf4`. Index key spec forms (`createIndex({a:'bogus'})` is accepted; `mongod` code 67): `finding-95ea4ea6`. `partialFilterExpression` parsed lazily: `finding-cc7a0aa7` (decided out of scope in `src/parse-tripwire.ts`). `$out` name rules: `finding-9f13ea46`.

## Census

**There is no committed census tool.** `grep -ril census` (excluding `node_modules`, `.git`, `dist`) is empty, there is no `scripts/` directory, and no `package.json` script, `test/**/generate-*.ts` or `.github/` file is a code-shape census. So there is no mustRule table to rule on and no two-commit run. The census section is the repeatable searches in Appendix B, run at HEAD only (baseline). The `generate-*` files under `test/` (`generate-order-tables.ts`, `generate-matcher-table.ts`) generate test fixtures, not code-shape reports.

## Findings

### 1. A `find` projection honours only the literal `1` and `0` — High, touches safety

*Area:* unmapped (`src/utils.ts`) with storage (`src/collection.ts`, `src/cursor.ts`): a cross-area seam. *Trend:* new.

Two engines decide what a projection means. The aggregation `$project` stage walks every value through the expression engine (truthy and falsy numbers and booleans, field paths, `$literal`, operators). The find-side projection, `applyProjection` (`src/utils.ts:363`), reads a value only if it is `1`, `0`, `$slice`, `$elemMatch` or `$meta`. `projectionMode` (`src/utils.ts:342-361`) skips any other value (`if (value !== 0 && value !== 1) continue`), and `applyProjection` then has no branch for it, so the call falls into exclusion mode and copies the whole document. Nothing refuses the value: `prepareProjection` (`src/utils.ts:323`), called at the command from `collection.ts:1450`, `:2251`, `:2334` and `:2471`, only prepares an `$elemMatch` body. The `ProjectionSpec` type (`src/types.ts:308-311`) is `0 | 1 | …`, which stops a typed MangoDB caller but not a JavaScript caller or the README's switching pattern, which casts `MangoClient` to the driver's `MongoClient` and so gets the driver's `Document` projection type.

Probe (Appendix A.4): documents `{_id:1, a:2, s:'q'}`, `find({}, {projection: P})` on both targets.

| `P` | `mongod` 8.2.4 | MangoDB |
|---|---|---|
| `{ s: false }` | `{_id:1, a:2}` | `{_id:1, a:2, s:'q'}` |
| `{ a: true }` | `{_id:1, a:2}` | whole document |
| `{ a: 2 }`, `{ a: -1 }`, `{ a: 0.5 }`, `{ a: NaN }` | `{_id:1, a:2}` | whole document |
| `{ _id: false, a: 1 }` | `{a:2}` | `{_id:1, a:2}` |
| `{ x: { $add: ['$a', 1] }, a: 1 }` | `{_id:1, a:2, x:3}` | `{_id:1, a:2}` (x dropped) |
| `{ k: { $literal: 5 } }` | `{_id:1, k:5}` | whole document |
| `{ s: false, a: true }` | code 31253 | whole document, no error |

The same aggregate `$project` returns `x:3`, so the two engines in one package disagree about one projection. `findOne`, `findOneAndUpdate`, `findOneAndReplace` and `findOneAndDelete` share `applyProjection`.

*Cost a change would hit / why it matters:* a projection written to keep a field out of a response (`{ passwordHash: false }`, the idiom Mongoose and the driver docs use) returns the field, with no error and no warning; a caller who tested against `mongod` and switched to MangoDB (the package's purpose) leaks it. This is the "honoured or refused, never silently ignored" principle of MAN-74 (`src/options.ts` header), applied to the *value* of an honoured option. `docs/COMPATIBILITY.md` lists `projection` as honoured and names no restriction.

*Suggested direction:* decide the projection once, at the command, in `prepareProjection` (the parse-at-the-command home that already runs first): accept the booleans and numbers the server accepts, with the server's mix rule (31253/31254); refuse a value the find side cannot evaluate (an expression) with the server's code rather than ignore it, or route expression values through the `$project` parse. Probe the server's text for each refusal before writing it. A test per row of the table above, run on both targets, is the witness. Adjacent open records: `finding-e51884ff` (projection through arrays of documents) and `finding-59833952` (`projection: 'a'` is ignored), which name the argument shape, not the value.

### 2. `createIndex` accepts `collation` and never applies it — High (a unique constraint that enforces nothing)

*Area:* indexes (`src/index-manager.ts`, `src/collection.ts createIndex`) against the options register (`src/options.ts`, `docs/COMPATIBILITY.md`). *Trend:* new. *Found by the second-read (tier 2), not by this review's first pass; re-verified by the author.*

MAN-74 made every collection *method* honour an option or refuse it (`HONOURED_OPTIONS` + `validateOptions`). `createIndex` is outside that map: its options (`CreateIndexOptions`, `src/types.ts`) are checked for shape (`src/index-manager.ts:724`, locale required) and **stored**, and rendered in error text (`:247`, `:258`), but no key comparison uses them. `createIndex({n:1}, {unique:true, collation:{locale:'en', strength:2}})` succeeds on both targets; then `insertOne({n:'a'})` and `insertOne({n:'A'})` both succeed on MangoDB (count 2) where `mongod` 8.2.4 rejects the second with E11000 (count 1). Appendix A.6. A smaller form of the same drift: `hidden: true` is honoured by the planner (`src/query-analyzer.ts:238`) but `find({}).hint('h_1')` on a hidden index succeeds on MangoDB and is code 2 on `mongod`.

The registers say the opposite: `docs/COMPATIBILITY.md:546` gives `collation` as the example of an option that is "Honoured" by throwing `UnsupportedOptionError`, and `:362-364` lists it among options that "change a result" and throw; neither mentions `createIndex`. My own scope audit called the options register clean because the administrative methods "take none" — wrong for `createIndex`, which takes the largest option bag in the API; the row is corrected below.

*Cost:* a case-insensitive unique index is the usual way to make emails or usernames unique; a test that passes on MangoDB proves nothing about production, and the data it accepts is a duplicate the server would refuse. *Direction:* put `createIndex` options under the MAN-74 rule: refuse `collation` (code 72, the existing `UnsupportedOptionError`) unless MangoDB enforces it, and refuse a `hint` naming a hidden index with the server's code 2. Register the accepted `createIndex` options in `HONOURED_OPTIONS` (or a sibling map) so the compatibility test pins them. Open neighbours, none a duplicate: `finding-86f19d93` (options on the collection methods, since fixed), `finding-95ea4ea6` (key-spec forms), `finding-122008a2` (batch atomicity).

### 3. `PipelineStage` types 14 of the 29 stages the engine runs — Medium

*Area:* unmapped (`src/types.ts`, `src/aggregation/cursor.ts`). *Trend:* extends `finding-0b0c2b5f` (which names `$merge` only).

`src/types.ts:749` unions 14 stage types: `$match`, `$project`, `$sort`, `$limit`, `$skip`, `$count`, `$unwind`, `$group`, `$lookup`, `$addFields`, `$set`, `$replaceRoot`, `$out`, `$geoNear`. `KNOWN_STAGES` (`src/aggregation/cursor.ts:81`) has 29, and `docs/COMPATIBILITY.md` "Aggregation Stages" lists every one as supported. **Missing from the type (15):** `$replaceWith`, `$unset`, `$redact`, `$graphLookup`, `$densify`, `$fill`, `$setWindowFields`, `$merge`, `$sortByCount`, `$sample`, `$facet`, `$bucket`, `$bucketAuto`, `$unionWith`, `$documents`. Probe (Appendix A.5): ten literal pipelines passed to `collection.aggregate(...)` under `--strict`; only `$match` compiles, the other nine fail with TS2353 ("Object literal may only specify known properties"). `test/types/` has no case that would notice.

*Cost:* a TypeScript user of a documented feature must cast the pipeline; the parse-time contract (MAN-88..MAN-97) validates the stage's arguments at runtime, but the compiler rejects the call before it can. *Direction:* add the 15 stage types (or one `Record<string, unknown>`-shaped fallback if exact typing is not wanted), and one tsd case per stage in `test/types/`; the check that the union covers `KNOWN_STAGES` can be a compile-time `satisfies` so the next stage cannot be added without it.

### 4. One import edge holds an 11-module cycle together — Medium, larger tidy (size of move)

*Area:* unmapped (`src/utils.ts`, `src/query-matcher.ts`, `src/aggregation/`, `src/schema/`, `src/geo/`). *Trend:* extends `finding-ddbeaffb` (Code Quality finding 6); count unchanged, shape corrected.

Code Quality reported "one strongly connected component of 15 modules". Its own script (Appendix B in that report), run unchanged at HEAD, reports **two**: 11 modules (`aggregation/cursor`, `densify`, `index`, `partition`, `geo/index`, `geo/operators`, `geo/shapes`, `query-matcher`, `schema/index`, `schema/validator`, `utils`) and 4 (`aggregation/accumulators`, `aggregation/expression`, `aggregation/operators/accumulators`, `aggregation/operators/index`). The total is still 15, now 22% of 67 files rather than 31% of 48; the membership changed (`geo/errors.ts` and `operators/type-conversion.ts` left; `densify.ts` and `operators/accumulators.ts` joined). The 4-module cycle is new since the window began (MAN-77, MAN-94). Layering from the ticket: exactly one upward value import, `src/utils.ts:15 → ./query-matcher.ts` (`applyElemMatchProjection` needs `matchesFilter`, `prepareElemMatchBody`), and one upward type-only import, `src/types.ts → schema/types.ts`.

*Experiment:* deleting only the `utils.ts → query-matcher.ts` edge from the graph leaves cycles of 4 and **5** modules (`aggregation/cursor`, `aggregation/index`, `query-matcher`, `schema/index`, `schema/validator`): 15 becomes 9. *Cost:* the one the Code Quality report named (a top-level `const` initialised during load is order-sensitive in a cycle; the `operators`/`parsers` registries are exactly that and now sit in a cycle of their own). I found no load-order failure; every test imports through `src/index.ts`. *Direction:* move the projection code (`applyProjection` and its helpers, about 200 lines) out of `utils.ts`; this is also where finding 1 lands, so the two are one move. The size of move is one file, no behaviour change.

### 5. 70% of `src/` and 65% of the window's changes are in no area — Medium

*Area:* unmapped (`docs/areas/areas.json`). *Trend:* extends `finding-80771525` (revised with these numbers).

| | Lines | Share |
|---|---|---|
| `src/` in an area (storage 6 570, indexes 1 739, errors 1 064) | 9 373 | 30% |
| `src/` in **no** area | 21 732 | **70%** |
| `src/` file changes since `e91ba4e` in no area | 153 of 237 | **65%** |

The largest unmapped files: `aggregation/cursor.ts` 3 680, `query-matcher.ts` 1 825, `operators/array.ts` 1 591, `update-operators.ts` 1 112, `operators/date.ts` 956, `types.ts` 855. The parse-at-the-command contract itself (`aggregation/parse.ts`, `operators/*`, `parse-tripwire.ts`; MAN-86..MAN-97) has no area, so no `docs/areas/<slug>.md` lesson reaches the next builder through the registry. The same decision (which area owns the query, update and aggregation engines?) is open in at least five records that each name one file: `finding-80771525`, `finding-a7dde9d3`, `finding-f70d3c89`, `finding-0a68464c`, `finding-b25f411f`. *Cost:* every one of those five asks a person to decide the same thing; a builder in `query-matcher.ts` gets no lessons. *Direction:* one decision (add an `aggregation` and a `query-update` area, or fold them into `storage`), then end the other four as handed-on to it. That is a registry edit, not a code move.

## Items judged coherent (clean results, stated so the next run can hold them)

- **Parse-at-the-command holds for filters, expressions and pipelines** at every entry point probed, including cursors and sub-pipelines (Appendix A.1). The tripwire is on in every test script and is a constant test in production.
- **Options of the collection methods act as the server acts** (Appendix A.2); `includeResultMetadata` is refused by design. (`createIndex` options: finding 2.)
- **`hint` validation does not depend on collection state** (Appendix A.3).
- **The one BSON classifier holds**: zero `instanceof ObjectId` or `_bsontype` outside `src/bson-types.ts`.
- **Storage side is consistent**: no sync `fs`, one reader/writer of the data file, atomic temp-then-rename for the index file, every write path under `withLocks`.
- **Registers pinned by tests agree with code**: `HONOURED_OPTIONS`/`NO_EFFECT_OPTIONS` vs `COMPATIBILITY.md` (`compatibility-options`), the driver's method surface vs the "Not implemented" and "MangoDB-only" lists (`compatibility-surface`).

## Trend ledger

One row per finding; fixed column order for a script to diff. Delta is against the previous run (none: baseline).

| name | severity | area | evidence | delta |
|---|---|---|---|---|
| find-projection-literal-1-0-only | high (safety) | unmapped (src/utils.ts) + storage | src/utils.ts:342-361,363-440; src/types.ts:308 | new |
| create-index-collation-and-hidden-not-honoured | high | indexes | src/index-manager.ts:724,247,258; src/query-analyzer.ts:238 | new (found by second-read) |
| pipeline-stage-type-covers-14-of-29 | medium | unmapped (src/types.ts) | src/types.ts:749; src/aggregation/cursor.ts:81 | new (extends finding-0b0c2b5f) |
| import-cycles-two-sccs-15-modules | medium (larger tidy) | unmapped (src/utils.ts) | src/utils.ts:15 | new measurement (extends finding-ddbeaffb; count unchanged at 15 of 67 files, was 15 of 48) |
| areas-registry-covers-30-percent-of-src | medium | unmapped (docs/areas/areas.json) | areas.json | new (extends finding-80771525) |
| import-cycle-count | n/a (measure) | — | 2 SCCs: 11 + 4 | baseline: 2 |
| src-lines-unmapped | n/a (measure) | — | 21 732 of 31 105 | baseline: 69.9% |
| src-changes-unmapped-since-e91ba4e | n/a (measure) | — | 153 of 237 | baseline: 64.6% |
| bare-throw-new-error-in-src | n/a (measure) | — | 13 sites | baseline: 13 (Code Quality: 9) |
| as-unknown-as-in-src | n/a (measure) | — | 19 sites | baseline: 19 |
| lint-escapes-in-src | n/a (measure) | — | 0 | baseline: 0 (Code Quality: 1) |
| instanceof-or-bsontype-outside-classifier | n/a (measure) | — | 0 | baseline: 0 |
| format-check-failing-files | n/a (measure) | — | 12, all test/ | baseline: 12 (Code Quality: 13) |
| dead-exports-no-user-anywhere | n/a (measure) | — | normalizeTimeUnit, mergeVars | baseline: 2 (finding-f8244b1c) |
| parse-at-command-probes-diverging | n/a (measure) | — | 0 of 40 | baseline: 0 |

## Records filed

All filed `to: project`, source "Drift & Coherence Review, 2026-12-22". No task was minted. Nothing is for the person's own systems; no live secret was found.

| Finding | Record | Action |
|---|---|---|
| 1. `find` projection honours only literal `1`/`0` (touches safety) | `finding-09f43215` | filed (new) |
| 2. `createIndex` accepts `collation` and never applies it | `finding-7a60bfa8` | filed (new) |
| 3. `PipelineStage` types 14 of 29 stages | `finding-0b0c2b5f` | revised (v2) |
| 4. Import cycles: two SCCs, one edge holds 11 | `finding-ddbeaffb` | revised (v3) |
| 5. 70% of `src/` in no area | `finding-80771525` | revised (v2) |

No record was ended: none of the existing ones was settled by the window. Larger tidy: finding 4 (one file move; it is the same move as finding 1's home). Not for the project: none.

## Adversarial Second-Read

- **Tier:** 2, a fresh-context sub-agent that carried no memory of the report-writing turn. It was given the repo, the report path and the window `e91ba4e..9062587`, and told not to modify anything. (Tier 1, a wholly separate session, was not available at no cost to this run.)
- **Question (asked cold):** *"What is the largest item in this window that this report missed or misfiled?"*
- **outcome:** `disagree`
- **differed:** `yes` (the reader's own answer was not the report's top-ranked finding)
- **disposition:** `fixed in place` (the report now carries it as finding 2, with a record, `finding-7a60bfa8`)

**The reader's answer, in full (verbatim apart from line-wrapping):**

> The largest miss is that `createIndex` accepts `collation` and never applies it. A unique, case-insensitive index therefore enforces nothing. `createIndex({n:1},{unique:true,collation:{locale:'en',strength:2}})` succeeds. A following `insertOne({n:'a'})` and `insertOne({n:'A'})` both succeed on MangoDB. `mongod` 8.2.4 rejects the second with E11000. In `src/index-manager.ts` the option is only validated and stored: lines 724-750 check it, line 949-950 saves it, and lines 247 and 258 render and compare it. `grep collation src/*.ts` finds no use in key comparison. The window's registers say the opposite. `docs/COMPATIBILITY.md:297` [the reader wrote 296; corrected] says "Each method honours the options listed below and no others". Line 546 gives "An option MangoDB does not implement, e.g. `collation`" as honoured by throwing `UnsupportedOptionError`. Line 261 of the same page lists the single-field index options as `unique`, `sparse`, `name`, `hidden`, with no collation caveat. `src/types.ts:531` types `collation`. The pinning tests (`test/integration/indexes/advanced.test.ts:1069`) assert only that it is stored. So the MAN-74 "honoured or refused" decision lives in `src/options.ts` for the collection methods; `createIndex` is outside it and keeps the old accept-and-ignore behaviour. The same gap shows in smaller form for `hidden`: `find().hint('n_1')` on a hidden index succeeds on MangoDB and `mongod` refuses it with code 2. This is not on the backlog: all 220 open records were checked for "collation", `createIndex` options and `hidden`.
>
> It differs from the report's top finding (the find-projection value forms). I partly disagree with the ranking: I re-ran the projection probe and it is true on all rows, and I would still put it first because it is the more common call. But the report files it as an isolated item when it is the same "honoured or refused" drift as the `createIndex` collation gap, and its scope audit called `HONOURED_OPTIONS` clean and said the administrative methods "take none", so it never looked at `createIndex` options. I would rank the silent no-op unique constraint above `PipelineStage` and the areas item. Smaller notes: the report's "Clean" verdict on options and the doc is overstated; `CLAUDE.md` says the size warning is called through `noteSize`, which is only the private wrapper at `src/collection.ts:417` (exported name `noteCollectionSize`), minor. Finding 1's table and the 14-of-29 count match source.

**What I did with it.** I re-ran the reader's probe on both targets (Appendix A.6) and it reproduces: `mongod` count 1 with E11000, MangoDB count 2; the hidden-index hint is code 2 on `mongod` and accepted on MangoDB. I added it as finding 2, filed `finding-7a60bfa8`, and corrected the two scope-audit rows and the "judged coherent" bullet that its evidence falsified (options for `createIndex` were never audited; the "Clean" verdict now says collection methods only). On ranking I kept finding 1 first: it touches safety (a field the caller asked to hide is returned) and is hit by the commonest read in the API; finding 2 is second. I did not act on the `CLAUDE.md` `noteSize` remark: the line says `MangoCollection` "only reports counts to it (`noteSize`)", which is true of the wrapper that does the reporting, so it is a naming nit and not drift. The reader's two "agreement" checks (finding 1's table, the 14-of-29 count) match source.


## Appendix A: probes (all scratchpad scripts, not committed)

Each probe opens a `MongoClient` on `mongodb://127.0.0.1:27999` (`mongod` 8.2.4, throwaway `--dbpath`) and a `MangoClient` on a fresh temp directory, runs the same call on both, and prints the outcome (`name/code: message` or the JSON result). `MANGODB_PARSE_TRIPWIRE=1` for MangoDB, run with `node --experimental-strip-types`.

1. **Parse-at-the-command sweep (40 cases).** The calls: `find`/`findOne`/`countDocuments`/`deleteOne`/`deleteMany`/`updateOne`/`updateMany`/`replaceOne`/`findOneAndUpdate`/`findOneAndDelete`/`findOneAndReplace`/`distinct`/`bulkWrite` with filter `{a:{$bogus:1}}` and `{$expr:{$subtract:[1]}}`; an update pipeline `[{$set:{a:{$subtract:[1]}}}]`; `aggregate` with `$match`, `$project`, `$group`, `$setWindowFields` expressions and bad sub-pipelines in `$lookup`, `$unionWith`, `$facet`, `$graphLookup.restrictSearchWithMatch`; cursor `hasNext`, `next`, `forEach`, `for await`, `explain`; `createIndex` with a bad `partialFilterExpression`. Empty collection. Result: **no divergence on any filter, expression, pipeline or sub-pipeline**. Divergences (all owned or finding 1): update operators (`$bogus`, `$set`+`$inc` on one path), `find().sort({a:'x'})` and `{a:2}`, find `projection` with an unknown expression operator, `bulkWrite([])`, `createIndex({a:'bogus'})`, `partialFilterExpression`, `aggregate([{$out:'$bad'}])`.
2. **Honoured options (14 cases).** `insertMany`/`bulkWrite` with `ordered:false` and `true` over a duplicate in the middle (documents kept and `MongoBulkWriteError` shape: code, `insertedCount`, `writeErrors[].index` equal), `findOne` `sort`+`skip`, `countDocuments` `skip`/`limit`, `findOneAndUpdate` `sort`+`returnDocument`+`projection`, `updateMany` `arrayFilters`, `distinct` `hint`, a missing-index `hint`, and `find` `sort`+`skip`+`limit`+`projection`. All equal; `findOneAndUpdate({includeResultMetadata:true})` throws `UnsupportedOptionError` (designed).
3. **`hint: 'nope_1'` on 15 methods × {never-created, created-empty, one document}.** 45 cells, equal on both targets: never-created returns normally, the other two throw code 2 (`MongoBulkWriteError` for `bulkWrite`).
4. **Find projection value forms.** Documents `[{_id:1,a:2,s:'q'}]`; `find({}, {projection: P})` for the `P` in finding 1, plus `findOne` and `findOneAndUpdate` with `{x:{$add:['$a',1]}}`, plus the same expression in `aggregate([{$project:…}])` (returns `x:3`).
5. **`PipelineStage` compile probe.** A file importing `MangoClient` from `src/index.ts` and calling `col.aggregate([...])` with one literal stage each for `$match`, `$facet`, `$unionWith`, `$sample`, `$bucket`, `$setWindowFields`, `$unset`, `$replaceWith`, `$sortByCount`, `$merge`; `tsc --noEmit --strict --target es2022 --module nodenext --moduleResolution nodenext --allowImportingTsExtensions --skipLibCheck`. Result: nine TS2353, `$match` clean.

6. **`createIndex` collation and hidden.** `createIndex({n:1},{unique:true,collation:{locale:'en',strength:2}})`, then `insertOne({n:'a'})`, `insertOne({n:'A'})`. `mongod`: index created, second insert E11000, count 1. MangoDB: both inserts succeed, count 2. And `createIndex({h:1},{hidden:true,name:'h_1'})`, `find({}).hint('h_1')`: `mongod` code 2, MangoDB returns normally.

## Appendix B: repeatable searches and scripts

```sh
# BSON classification outside the classifier (expect no lines)
grep -rn "instanceof ObjectId\|instanceof Decimal128\|instanceof Long\|instanceof Binary\|instanceof Timestamp" src | grep -v "^src/bson-types.ts"
grep -rn "_bsontype" src | grep -v "^src/bson-types.ts"
# bare Error, escapes, sync fs
grep -rn "throw new Error(" src | wc -l            # 13
grep -rn "as unknown as" src | wc -l                # 19
grep -rn "eslint-disable\|@ts-\|TODO\|FIXME\|HACK" src | wc -l   # 0
grep -rn "readFileSync\|writeFileSync\|existsSync\|mkdirSync\|renameSync\|readdirSync\|statSync\|unlinkSync\|rmSync" src | wc -l   # 0
# area coverage: for each file under src/, first matching entry of docs/areas/areas.json (prefix match), sum lines
# stage registry vs type: KNOWN_STAGES (src/aggregation/cursor.ts) vs the PipelineStage union (src/types.ts)
```

Import graph (`graph.mjs`, scratchpad): reads every `src/**/*.ts`, resolves `./` and `../` imports (`.js` → `.ts`, a directory → its `index.ts`), counts an `import type` or an all-`type` specifier list as a type edge, runs Tarjan's SCC on the value-edge graph and on all edges, and lists value edges from a lower layer to a higher one (layers: driver-shaped API `client, db, collection, cursor, gridfs, index` = 3; engines `query-matcher, update-operators, update-pipeline, index-manager, query-analyzer, index-keys, aggregation/, geo/, schema/` = 2; the rest = 1). Run at `cf22633` and `e91ba4e` (48 files: one SCC of 15) and at HEAD (67 files: SCCs of 11 and 4). The prior report's `cycles.mjs` run unchanged at HEAD gives the same two SCCs.

Exports with no importer (`dead.mjs`, scratchpad): each `export function|const|class|type|interface|enum` in `src/` (not `index.ts`) with no occurrence of its name in another `src/` file. 2 have no user anywhere (`normalizeTimeUnit`, `mergeVars`), 19 are used by tests only (`pipelineWalkCount`, `filterWalkCount`, `generateDateSequence`, `isGap`, `getFirstNonNull`, `getLastNonNull`, `DATE_PART_OPERATORS`, `fileReadCounters`, `setWriteFaultHook`, `setAppendFaultHook`, `resetCleanFiles`, `isKnownClean`, `keyStateCount`, `keyStateKeyCount`, `keyStateCounters`, `setKeyStateCap`, `resetKeyState`, `lockCount`, `readJsonArray`), 12 are used by their own file and tests, 81 by their own file only.
