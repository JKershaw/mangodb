# Seams & Tangles Review — 2026-12-22

Task: MAN-99. Review only: no code, config or secrets changed. No version bump, no publish. No follow-up task minted. (The operator note says "fix what this finds"; the task scopes this run to the report and project findings, so the fixing happens downstream from the findings, through the backlog, review and merge.)

**This is the baseline run.** There is no earlier Seams & Tangles report, so nothing is compared and every row of the trend ledger is `new`. The numbers below are what the next run diffs against; the scripts that produce them are in Appendix A, verbatim, so the next run reproduces them exactly. The Code Quality and Drift & Coherence reports each measured an import cycle; their numbers are set beside mine as the closest thing to a prior reading (informational, not a delta in this series).

## Summary

The layering is **mostly sound, and the direction is the one `CLAUDE.md` draws**. No engine (`query-matcher`, `update-*`, `aggregation/*`, `geo/*`, `schema/*`, `index-manager`, `query-analyzer`) imports a driver-shaped class by value; `src/index.ts` is imported by nothing in `src/` and reaches all 67 files; the test harness imports only `src/index.ts`; the planner (`query-analyzer.ts`) imports no engine. What is tangled is **one region**: the matcher, the aggregation engine, the schema validator, `geo/` and `utils.ts` form one 11-module import cycle, and four aggregation modules form a second one. Everything else the brief asked about (the three error homes, `options.ts`, `parse-tripwire.ts`, `gridfs.ts` ↔ `collection-file.ts`, planner ↔ matcher) is either clean or already owned by an open finding.

| # | Severity | Area | Finding | Trend |
|---|---|---|---|---|
| 1 | Medium, larger tidy | unmapped (`src/utils.ts`, `src/query-matcher.ts`, `src/schema/validator.ts`, `src/aggregation/index.ts`, `src/aggregation/cursor.ts`) | The 11-module cycle is held by **three seams, not one edge**: `utils.ts` → `query-matcher.ts` (projection), `schema/validator.ts` → `query-matcher.ts` (four type-table symbols), and `query-matcher.ts` → the `aggregation/index.ts` barrel (one function, `evaluateExpression`, through a barrel that also loads the 3,680-line `cursor.ts`). Cutting one edge leaves a cycle of 5 to 10 modules; the three seams together leave none. It blocks splitting `aggregation/cursor.ts` by stage family, which `finding-ddbeaffb` proposes | new (extends `finding-ddbeaffb`, `finding-09f43215`, revised) |
| 2 | Medium (latent: no shipped path or test reaches it today) | unmapped (`src/aggregation/operators/accumulators.ts`, `src/aggregation/accumulators.ts`, `src/aggregation/expression.ts`, `src/aggregation/operators/index.ts`) | The 4-module aggregation cycle has a **load-order failure, reproduced**: `import('src/aggregation/operators/accumulators.ts')` as the first module of a fresh process throws `ReferenceError: Cannot access 'evalSum' before initialization`, in source and in the compiled `dist` layout. Any unit test or refactor that makes that file its entry fails. The Code Quality report found "no load-order failure"; it tested the entries the package uses. It came in with MAN-77 (`dffb290`) | new |
| 3 | Low | unmapped (`docs/areas/areas.json`) | Guide A leaves 51 of 67 `src/` files (21,783 of 31,104 lines) in no area, and names the driver-shaped API `storage`, so an area-to-area reading under the committed guide sees 4 areas and 10 links. Guide B (below) is the same code in 11 areas | extends `finding-80771525` (revised) |
| — | none (report only) | test-harness / all | 21 test files import only `src/` internals and 7 more import both internals and `src/index.ts`; 29 distinct internal files, 10 under `aggregation/`. A rebuild of `aggregation/` or `collection-file.ts` behind a seam breaks those tests first. It breaks nothing today and blocks no task, so it is not filed | new |
| — | none (owned elsewhere) | test-harness (`.github/workflows/ci.yml`) | No CI job runs `npm run lint`, although `CLAUDE.md` tells contributors to. Owned by `finding-c45c58ff` | linked, not refiled |
| — | none | — | Clean results and items owned elsewhere (see Scope audit, and "Items judged sound") | — |

Nothing here breaks a build or touches safety, and no live secret was found. Finding 1 blocks planned work; finding 2 is a reproduced failure with no current caller.

## Measured commits and commands

| Item | Value |
|---|---|
| HEAD measured | `c80bcf6f550a0a7f947952d380f275d04c4c0d01` (`main`, MAN-98, #120; `git fetch` at the start showed `origin/main` unchanged), clean tree, branch `MAN-99-seams-tangles-report` |
| Window for "where work landed" | `e91ba4e..HEAD` (the Drift window; 44 commits touch `src/`, 237 `src/` file changes, 62 distinct files) and `e99d277..HEAD` as the superset (46 commits, 247 file changes, 62 files). HEAD is `9062587` plus one report-only commit, so `9062587..HEAD` touches no `src/` file |
| Sibling reports measured at | `e99d277` (Code Quality's first cycle reading), `e91ba4e`, `9062587`; Drift measured at `9062587` |
| Node | v25.9.0 locally (CI uses 22; `engines` says `>=22`). The load-order probe ran under `node --experimental-strip-types`, as the test script does |
| Install | `npm ci --ignore-scripts` first: the checkout's `node_modules` was stale against `package.json` (the `bson6`/`bson7` aliases from MAN-70 were missing, so `typecheck` failed with TS2307), as `docs/areas/test-harness.md` warns |
| `npm run typecheck` | exit 0 |
| `npm run lint` | exit 0 |
| `FUZZ_RUNS=25 npm test` | exit 0, run to completion (547 s, Node 25.9.0, MangoDB mode, no `MONGODB_URI`): 21,008 tests in 880 suites, 20,981 pass, **0 fail**, 27 skipped (the dual-target fuzz comparisons, "MONGODB_URI is not set, so nothing is compared with MongoDB"; CI's `test-mongodb` and `fuzz-tests` jobs have a server). Local, one environment; CI is the full proof |
| Measuring tool | **None is committed.** Searched `package.json` scripts, `scripts/`, `tools/`, `test/`, `.github/`, `docs/` and `git log --all --diff-filter=A`: no import-graph, SCC, area-link or change-coupling tool exists (the `generate-*` files under `test/` build test fixtures). The measurement is throwaway scripts in the scratchpad, never committed, no new dependency (they borrow the repo's own `typescript`). Their text is Appendix A. `finding-b8b90d41` (the Drift report's scripts are not committed either) is the same gap |
| Guides | **A** = the committed `docs/areas/areas.json` (first match wins; unedited). **B** = a proposed finer guide, the table under "Guide B", labelled as a proposal. Every table below says which guide it uses |
| Import graph | TypeScript compiler API over `src/**/*.ts`: value, type-only and dynamic `import()` edges kept apart; `export … from` counts as an import; type-only = `import type`, `export type`, or every named specifier `type`. 67 files, 321 edges (253 value, 68 type-only, 0 dynamic), **0 files unparsed, 0 specifiers unresolved** |
| Change coupling | `git log --no-merges --name-only` over all history (326 commits since 2025-12-20, 286 non-merge); see "Change coupling" for the skip rule and what could not be placed |

Commands are in Appendix A (A.3). The scan ran at the HEAD above; a next run records its own hash and uses the same two guides, window rule and skip rule.

## Scope audit

What the brief named, and what this run added. A clean result is stated as clean.

| Surface | Named in brief? | Result |
|---|---|---|
| `src/` import graph, SCCs, area links, entry files | named | measured; see below |
| Engine ↔ driver-shaped API (`query-matcher`, `aggregation/` reaching `collection.ts`/`db.ts`) | named | **clean**: zero value edges from any engine, `errors`, `storage`, `indexes` or `geo` into `collection.ts`, `db.ts`, `client.ts`, `cursor.ts` or `options.ts`; outside the driver-shaped group (`collection`, `db`, `client`, `cursor`, `options`, `size-warning`, `gridfs`) the only importers of those files are `src/index.ts` and, type-only, `gridfs.ts` (`q.mjs`) |
| Shared primitives that import an engine (`utils.ts`, `document-utils.ts`, `types.ts`) | named | `utils.ts` does (finding 1); `document-utils.ts` does not (imports `bson-types.ts` and the type `types.ts`); `types.ts` has one type-only edge up into `schema/types.ts` |
| `aggregation/` ↔ `query-matcher.ts` (`$expr`, `$lookup`, `$match`, `parse-tripwire.ts`) | named | mutual, inside the 11-module cycle (finding 1); `parse-tripwire.ts` is a leaf (imports only `bson-types.ts`) with 7 importers, 4 of them outside its own Guide-B area |
| `index-manager.ts` / `query-analyzer.ts` ↔ `query-matcher.ts` ↔ `collection.ts` | named | `query-analyzer.ts` imports no engine (the type `types.ts` and `bson-types.ts` only), so `docs/areas/indexes.md` "the index only narrows candidates; the matcher decides" holds in the import graph for the planner. `index-manager.ts` imports `matchesFilter` (`index-manager.ts:19`, called at `:1156`) to apply the whole filter to candidates, which is that lesson's design, not a leak. No cycle |
| `schema/validator.ts` ↔ `query-matcher.ts` | named | mutual (finding 1) |
| `gridfs.ts` ↔ `collection.ts` ↔ `collection-file.ts` | named | `gridfs.ts` imports `collection.ts`, `cursor.ts`, `db.ts` as **types only** (`gridfs.ts:21-23`), and `lock-registry.ts`, `storage-paths.ts`, `document-utils.ts` by value; it never touches `collection-file.ts`. `collection.ts` imports `collection-file.ts`; the reverse edge does not exist. **Clean** |
| Three error homes (`errors.ts`, `aggregation/stage-errors.ts`, `geo/errors.ts`) | named | `errors.ts` is a leaf hub (33 importers, imports only `bson-format.ts` and a type). `geo/errors.ts` imports `errors.ts` only. `stage-errors.ts` imports `aggregation/helpers.ts` (`stage-errors.ts:5`), one file edge from an `errors`-area file into `aggregation`; the file graph stays acyclic, but under Guide B that edge puts `errors` and `aggregation` in a cycle with each other (see "Wrong-way dependencies", item 4). Duplicated *decisions* across the three are the Drift report's (`finding-5effa04b`, `finding-fac942d2`) |
| `options.ts` (`HONOURED_OPTIONS`) as a hub | named | not an import hub: 2 importers (`collection.ts`, `cursor.ts`), imports `errors.ts` and `utils.ts` (`formatServerNumber`, `options.ts:15`). It is a data hub (`docs/COMPATIBILITY.md` and two tests read it), which no import graph shows. Owned by `finding-1c1be6b0` |
| `src/index.ts` as the way in | named | see "Ways in" |
| Tests' reach into `src/` vs `test/test-harness.ts` | named | measured below; the harness imports only `src/index.ts` |
| `dist/` and `package.json` `exports` / `files` against `src/index.ts` | added | `exports` is `"."` only (`types`/`import`/`default` → `dist/index.*`), `main`/`types` agree, `files` is `["dist", "CHANGELOG.md"]`; `tsconfig.build.json` includes `src/**/*` and excludes `test`. So no consumer can import `dist/aggregation/operators/accumulators.js` (the file finding 2 fails on). **Clean**: the way in is one file |
| `docs/areas/` as a guide | added | Guide A has 6 areas; 3 own `src/` paths (`errors`, `indexes`, `storage`); `docs/`, `packaging` and `test-harness` own none of `src/`; `docs/reports/` is in none. Finding 3 |
| `.github/workflows/ci.yml` — which jobs gate which | added | six jobs: `test-mangodb` (bson 6, coverage gate), `test-bson7` (typecheck, build, tests, `tsd`), `test-mongodb` (real server), `typecheck`, `type-tests`, `fuzz-tests`. **No job runs `npm run lint`**, although `CLAUDE.md` line 46 says to run it and `package.json` has the script. Verified by reading the file; owned by `finding-c45c58ff` (which also covers `format:check`), linked not refiled. Nothing in CI checks the import direction either; this review does not propose a check (the brief forbids adding one) |
| Inline markers `TODO|FIXME|HACK|eslint-disable|@ts-(ignore|expect-error|nocheck)` | added | **0 in `src/`, 0 in `test/`.** Clean |
| Dynamic `import()` | added | 0 in `src/`. The graph is complete as far as static analysis can say; production data and non-literal paths do not apply to a structural review |
| `eslint.config.js` | named | not read for rules; `lint` exits 0 |
| Open project findings (223 at start) | named | searched by text (`cycle`, `circular`, `load-order`, `utils.ts`, `unmapped`, `areas.json`, `lint`, `ci.yml`, `query-matcher`, `seam`, `types.ts`, `stage-errors`); no record names the load-order failure; the cycle, the unmapped areas and the lint gap are owned, see "Records filed" |

## Changes since the previous report

None: this is the baseline. What the window changed in the graph, as context for the next run:

| Commit | `src/` files | Value edges | SCCs (modules) | In a cycle | Note |
|---|---|---|---|---|---|
| `e99d277` MAN-13 (Code Quality's first reading) | 48 | 130 | [15] | 15 | one cycle |
| `e91ba4e` MAN-54 | 48 | 131 | [15] | 15 | |
| `dffb290~1` MAN-76 | 55 | 175 | [12] | 12 | |
| `dffb290` MAN-77, one accumulator engine | 56 | 177 | [4, 11] | 15 | **the 4-module cycle appears** |
| `cd58621` MAN-94 | 64 | 233 | [4, 11] | 15 | |
| `9062587` MAN-45 | 67 | 253 | [4, 11] | 15 | |
| `c80bcf6` (HEAD) | 67 | 253 | [4, 11] | 15 | |

(`hist.mjs`, value edges only, `export … from` counted.) The cycle has held at 15 modules while the graph grew by 19 files and 123 value edges, so the share of the code in a cycle fell from 31% (15 of 48) to 22% (15 of 67). The window's work landed mostly in `aggregation/`:

| `src/` file changes in `e91ba4e..HEAD` (237) | Guide A | Guide B |
|---|---|---|
| unmapped | 153 (65%) | n/a |
| storage | 50 | 9 (`collection-file`, `key-state`, `storage-paths`, `lock-registry`, `stream-json`) |
| errors | 23 | 24 |
| indexes | 11 | 12 |
| aggregation | in unmapped | 94 (40%) |
| api | in storage | 44 |
| primitives | in unmapped (`utils`, `bson-types`) and storage (`document-utils`) | 14 |
| update / query / geo / schema / gridfs | in unmapped / storage | 11 / 10 / 9 / 5 / 5 |

The parse-at-the-command contract (MAN-86..MAN-97: `aggregation/parse.ts`, `operators/*`, `parse-tripwire.ts`) is the newest and least settled code. Its graph shape is sound but it is not a leaf region: `parse-tripwire.ts` imports only `bson-types.ts` and is a leaf; `aggregation/parse.ts` imports `bson-types.ts`, `parse-tripwire.ts`, `operand.ts`, `stage-errors.ts` and `operators/index.ts` (`parse.ts:19-23`), so it sits **downstream of K2** (a K2 member imports it nowhere, so it is in no cycle), and it is imported by `aggregation/cursor.ts`, `aggregation/stage-specs.ts` and `query-matcher.ts:27`. That makes a second value route from the matcher into the whole operator table (`query-matcher` → `parse` → `operators/index`), besides the `aggregation/index.ts` barrel. It creates no cycle, so the cuts in finding 1 are unaffected, but it means the matcher cannot be loaded or tested without the operator table whichever import it uses. (Corrected after the second read, which caught an earlier statement that `parse.ts` imports only the tripwire and type files.) The one cycle the window created is the 4-module one, and that came with MAN-77's accumulator engine rather than the parse work.

## Import links and knots

### Cycles, file level (all edge kinds; the two are identical with value edges only)

| SCC | Modules (`src/`) |
|---|---|
| **K1, 11 modules** | `aggregation/cursor.ts`, `aggregation/densify.ts`, `aggregation/index.ts`, `aggregation/partition.ts`, `geo/index.ts`, `geo/operators.ts`, `geo/shapes.ts`, `query-matcher.ts`, `schema/index.ts`, `schema/validator.ts`, `utils.ts` |
| **K2, 4 modules** | `aggregation/accumulators.ts`, `aggregation/expression.ts`, `aggregation/operators/accumulators.ts`, `aggregation/operators/index.ts` |

All 68 type-only edges are acyclic: every cycle edge is a value edge. Other measurements, beside mine:

| Source | Reading |
|---|---|
| This run, HEAD `c80bcf6` | two cycles, 11 + 4 = 15 of 67 files |
| Drift & Coherence (`9062587`) | two cycles, 11 + 4; "one edge, `utils.ts` → `query-matcher.ts`, holds the 11 together" |
| Code Quality (`cf22633`) | one cycle of 15 modules (before MAN-77 split it; at `e99d277`/`e91ba4e` I also get one cycle of 15) |

Same shape as Drift's. What differs is the claim about the edge. Removing edges from K1 one at a time (`scc-edges.mjs`), the SCC that remains:

| Edge removed | K1 becomes |
|---|---|
| `utils.ts` → `query-matcher.ts` | **5** (`aggregation/cursor`, `aggregation/index`, `query-matcher`, `schema/index`, `schema/validator`) |
| `query-matcher.ts` → `aggregation/index.ts` | 7 (`geo/*`, `query-matcher`, `schema/*`, `utils`) |
| `geo/shapes.ts` → `utils.ts` | 8 |
| `query-matcher.ts` → `schema/index.ts`, `schema/index.ts` → `schema/validator.ts`, `aggregation/index.ts` → `aggregation/cursor.ts` | 9 / 9 / 7 |
| `aggregation/cursor.ts` → `aggregation/densify.ts`, `aggregation/partition.ts` → `utils.ts`, `geo/index.ts` → `geo/operators.ts`, `geo/operators.ts` → `geo/shapes.ts` | 10 each |

So the edge Drift names removes six modules but not the cycle. Sets of edges (`rem2.mjs`):

| Edges removed | Cycles left (modules) |
|---|---|
| none | 4, 11 |
| `utils` → `query-matcher` | 4, 5 |
| `utils` → `query-matcher` and `schema/validator` → `query-matcher` | 4, 3 (`aggregation/cursor`, `aggregation/index`, `query-matcher`) |
| `utils` → `query-matcher` and `query-matcher` → `aggregation/index` | 4, 3 (`query-matcher`, `schema/index`, `schema/validator`) |
| all three of `utils` → `query-matcher`, `schema/validator` → `query-matcher`, `query-matcher` → `aggregation/index` | **4 only** (K1 gone) |
| `query-matcher` imports `aggregation/expression.ts` directly instead of the `aggregation/index.ts` barrel, nothing else changed | 4, 7 |

The last row is the cheapest single change in the table, and it is a one-line import: `query-matcher.ts:26` imports only `evaluateExpression`, but the barrel `aggregation/index.ts` also exports `AggregationCursor` (`aggregation/index.ts:7`), so the matcher's `$expr` loads the 3,680-line `cursor.ts`, which imports the matcher back (`aggregation/cursor.ts:4`). (`query-matcher.ts:27` also imports `aggregation/parse.ts`, which is in no cycle but imports `operators/index.ts` (K2), so the matcher still reaches the operator table by that route; see "Changes since the previous report".)

### Area links, Guide A (committed guide; value and type-only edges)

| from -> to | edges | value | type-only | example |
|---|---|---|---|---|
| unmapped -> errors | 47 | 47 | 0 | `aggregation/accumulators.ts->aggregation/stage-errors.ts`, `aggregation/cursor.ts->errors.ts` |
| storage -> unmapped | 28 | 22 | 6 | `collection.ts->bson-types.ts`, `collection.ts->aggregation/index.ts` |
| unmapped -> storage | 24 | 21 | 3 | `aggregation/accumulators.ts->document-utils.ts`, `aggregation/cursor.ts->document-utils.ts` |
| storage -> errors | 7 | 7 | 0 | `collection-file.ts->errors.ts`, `collection.ts->bson-format.ts` |
| indexes -> unmapped | 7 | 5 | 2 | `index-manager.ts->types.ts(t)`, `index-manager.ts->bson-types.ts` |
| errors -> unmapped | 4 | 3 | 1 | `aggregation/stage-errors.ts->aggregation/helpers.ts`, `aggregation/stage-errors.ts->bson-types.ts` |
| storage -> indexes | 2 | 2 | 0 | `collection.ts->index-manager.ts`, `collection.ts->query-analyzer.ts` |
| indexes -> storage | 2 | 1 | 1 | `index-manager.ts->document-utils.ts`, `index-manager.ts->key-state.ts(t)` |
| indexes -> errors | 2 | 2 | 0 | `index-manager.ts->errors.ts`, `index-manager.ts->bson-format.ts` |
| errors -> storage | 1 | 1 | 0 | `aggregation/stage-errors.ts->document-utils.ts` |

Areas under Guide A: `unmapped` 51 files / 21,783 lines, `storage` 10 / 6,580, `indexes` 2 / 1,741, `errors` 4 / 1,068. Mutual pairs (links both ways): `errors` ↔ `unmapped`, `errors` ↔ `storage`, `storage` ↔ `unmapped`, `indexes` ↔ `storage`. All four areas are in one area-level cycle. With 51 of 67 files in one bucket, **this reading says little**: it counts `unmapped` ↔ anything as the only structure.

### Area links, Guide B (proposed guide; value and type-only edges)

| from -> to | edges | value | type-only | example |
|---|---|---|---|---|
| aggregation -> errors | 29 | 29 | 0 | `aggregation/accumulators.ts->aggregation/stage-errors.ts`, `aggregation/cursor.ts->errors.ts` |
| aggregation -> primitives | 28 | 28 | 0 | `aggregation/accumulators.ts->bson-types.ts`, `aggregation/accumulators.ts->document-utils.ts` |
| aggregation -> api | 18 | 0 | 18 | `aggregation/accumulators.ts->types.ts(t)`, `aggregation/cursor.ts->types.ts(t)` |
| api -> storage | 8 | 8 | 0 | `collection.ts->collection-file.ts`, `collection.ts->storage-paths.ts` |
| api -> errors | 8 | 8 | 0 | `collection.ts->bson-format.ts`, `collection.ts->aggregation/stage-errors.ts` |
| api -> primitives | 5 | 5 | 0 | `collection.ts->bson-types.ts`, `collection.ts->utils.ts` |
| indexes -> primitives | 5 | 5 | 0 | `index-keys.ts->document-utils.ts`, `index-keys.ts->bson-types.ts` |
| aggregation -> query | 4 | 4 | 0 | `aggregation/cursor.ts->query-matcher.ts`, `aggregation/cursor.ts->parse-tripwire.ts` |
| api -> aggregation | 4 | 3 | 1 | `collection.ts->aggregation/index.ts`, `collection.ts->aggregation/types.ts(t)` |
| geo -> errors | 4 | 4 | 0 | `geo/index.ts->geo/errors.ts`, `geo/operators.ts->errors.ts` |
| gridfs -> api | 4 | 0 | 4 | `gridfs.ts->collection.ts(t)`, `gridfs.ts->cursor.ts(t)` |
| query -> primitives | 4 | 4 | 0 | `parse-tripwire.ts->bson-types.ts`, `query-matcher.ts->bson-types.ts` |
| update -> errors | 4 | 4 | 0 | `update-operators.ts->errors.ts`, `update-operators.ts->bson-format.ts` |
| errors -> primitives | 3 | 3 | 0 | `aggregation/stage-errors.ts->document-utils.ts`, `aggregation/stage-errors.ts->bson-types.ts` |
| api -> query | 3 | 3 | 0 | `collection.ts->query-matcher.ts`, `collection.ts->parse-tripwire.ts` |
| indexes -> errors | 3 | 3 | 0 | `index-keys.ts->errors.ts`, `index-manager.ts->errors.ts` |
| query -> errors | 3 | 3 | 0 | `query-matcher.ts->errors.ts`, `query-matcher.ts->regex-guard.ts` |
| update -> primitives | 3 | 3 | 0 | `update-operators.ts->document-utils.ts`, `update-operators.ts->bson-types.ts` |
| update -> aggregation | 3 | 2 | 1 | `update-pipeline.ts->aggregation/index.ts`, `update-pipeline.ts->aggregation/cursor.ts` |
| storage -> errors | 2 | 2 | 0 | `collection-file.ts->errors.ts`, `storage-paths.ts->errors.ts` |
| api -> update | 2 | 2 | 0 | `collection.ts->update-pipeline.ts`, `collection.ts->update-operators.ts` |
| api -> indexes | 2 | 2 | 0 | `collection.ts->index-manager.ts`, `collection.ts->query-analyzer.ts` |
| primitives -> api | 2 | 0 | 2 | `document-utils.ts->types.ts(t)`, `utils.ts->types.ts(t)` |
| gridfs -> primitives | 2 | 2 | 0 | `gridfs.ts->document-utils.ts`, `gridfs.ts->bson-types.ts` |
| gridfs -> storage | 2 | 2 | 0 | `gridfs.ts->lock-registry.ts`, `gridfs.ts->storage-paths.ts` |
| indexes -> api | 2 | 0 | 2 | `index-manager.ts->types.ts(t)`, `query-analyzer.ts->types.ts(t)` |
| indexes -> query | 2 | 2 | 0 | `index-manager.ts->query-matcher.ts`, `index-manager.ts->parse-tripwire.ts` |
| api -> gridfs | 2 | 1 | 1 | `index.ts->gridfs.ts`, `index.ts->gridfs.ts(t)` |
| query -> aggregation | 2 | 2 | 0 | `query-matcher.ts->aggregation/index.ts`, `query-matcher.ts->aggregation/parse.ts` |
| query -> schema | 2 | 1 | 1 | `query-matcher.ts->schema/index.ts`, `query-matcher.ts->schema/types.ts(t)` |
| schema -> primitives | 2 | 2 | 0 | `schema/validator.ts->document-utils.ts`, `schema/validator.ts->utils.ts` |
| schema -> errors | 2 | 2 | 0 | `schema/validator.ts->errors.ts`, `schema/validator.ts->regex-guard.ts` |
| update -> api | 2 | 0 | 2 | `update-operators.ts->types.ts(t)`, `update-pipeline.ts->types.ts(t)` |
| update -> query | 2 | 2 | 0 | `update-operators.ts->query-matcher.ts`, `update-operators.ts->parse-tripwire.ts` |
| aggregation -> geo | 1 | 1 | 0 | `aggregation/cursor.ts->geo/index.ts` |
| aggregation -> storage | 1 | 1 | 0 | `aggregation/cursor.ts->storage-paths.ts` |
| errors -> aggregation | 1 | 1 | 0 | `aggregation/stage-errors.ts->aggregation/helpers.ts` |
| api -> geo | 1 | 1 | 0 | `collection.ts->geo/index.ts` |
| errors -> api | 1 | 0 | 1 | `errors.ts->types.ts(t)` |
| geo -> primitives | 1 | 1 | 0 | `geo/shapes.ts->utils.ts` |
| gridfs -> errors | 1 | 1 | 0 | `gridfs.ts->errors.ts` |
| indexes -> storage | 1 | 0 | 1 | `index-manager.ts->key-state.ts(t)` |
| query -> api | 1 | 0 | 1 | `query-matcher.ts->types.ts(t)` |
| query -> geo | 1 | 1 | 0 | `query-matcher.ts->geo/index.ts` |
| schema -> query | 1 | 1 | 0 | `schema/validator.ts->query-matcher.ts` |
| api -> schema | 1 | 0 | 1 | `types.ts->schema/types.ts(t)` |
| primitives -> query | 1 | 1 | 0 | `utils.ts->query-matcher.ts` |
| primitives -> errors | 1 | 1 | 0 | `utils.ts->errors.ts` |

Members and lines: `aggregation` 28 / 13,189, `api` 8 / 5,348, `geo` 6 / 1,992, `indexes` 3 / 1,914, `query` 2 / 1,909, `primitives` 3 / 1,732, `update` 2 / 1,353, `storage` 6 / 1,371, `errors` 5 / 1,101, `schema` 3 / 659, `gridfs` 1 / 604.

**Knots under Guide B** (pairs of areas that import each other, any edge kind): `aggregation` ↔ `api`, `aggregation` ↔ `errors`, `aggregation` ↔ `query`, `errors` ↔ `primitives`, `api` ↔ `primitives`, `api` ↔ `errors`, `api` ↔ `update`, `api` ↔ `query`, `api` ↔ `indexes`, `api` ↔ `gridfs`, `query` ↔ `schema`, `primitives` ↔ `query`. All 11 areas are in one area-level cycle.

That reading is dominated by one artifact: `src/types.ts` (the shared type vocabulary, 31 importers) sits in `api` under Guide B, and every edge into it is `import type`. **Counting value edges only**, the `api` links and the mutual pairs with `api` vanish: zero value edges point into `api` from any lower area (the 8 listed `…→api` rows are all type-only; `gridfs` → `collection.ts`/`cursor.ts` are type imports). The value-only area cycle is `aggregation`, `errors`, `geo`, `primitives`, `query`, `schema`, `storage`, with mutual pairs `aggregation` ↔ `errors`, `aggregation` ↔ `query`, `errors` ↔ `primitives`, `query` ↔ `schema`, `primitives` ↔ `query`. Three of those are K1 (`aggregation` ↔ `query`, `query` ↔ `schema`, `primitives` ↔ `query`). `errors` ↔ `aggregation` is one file edge (`stage-errors.ts` → `aggregation/helpers.ts`); `errors` ↔ `primitives` is guide-induced (`bson-format.ts` and `stage-errors.ts`, placed in `errors`, import `bson-types.ts` and `document-utils.ts`; `utils.ts` imports `errors.ts`; the files themselves have no cycle there); and `storage` is pulled in only because `aggregation/cursor.ts` imports `storage-paths.ts`: see "Wrong-way dependencies".

### Entry files (files with importers from outside their area), Guide B

The number is how many *areas* import it from outside.

| Area | Entry files (importing areas) |
|---|---|
| api | `types.ts` (7), `collection.ts` (1: `gridfs` type-only), `cursor.ts` (1), `db.ts` (1) — `src/index.ts` has no importer |
| primitives | `bson-types.ts` (7), `document-utils.ts` (8), `utils.ts` (5) |
| errors | `errors.ts` (10), `bson-format.ts` (6), `regex-guard.ts` (3), `aggregation/stage-errors.ts` (2), `geo/errors.ts` (2) |
| query | `query-matcher.ts` (6), `parse-tripwire.ts` (4) |
| aggregation | `aggregation/index.ts` (3), `aggregation/types.ts` (2), `aggregation/helpers.ts` (1), `aggregation/parse.ts` (1), `aggregation/cursor.ts` (1) |
| update | `update-pipeline.ts` (1), `update-operators.ts` (1) |
| indexes | `index-manager.ts` (1), `query-analyzer.ts` (1) |
| geo | `geo/index.ts` (3) |
| schema | `schema/index.ts` (1), `schema/types.ts` (2) |
| storage | `storage-paths.ts` (3), `lock-registry.ts` (2), `key-state.ts` (2), `collection-file.ts` (1) |
| gridfs | `gridfs.ts` (1: `api`, i.e. `src/index.ts`) |

Guide A entry files are in `analyse.json`'s `A.entries` (Appendix A.3); with 51 files unmapped they add nothing the table above does not.

## Change coupling beside the import coupling

**Window and rule.** All 286 non-merge commits (of 326 since 2025-12-20; the 40 merge commits are excluded), `src/` files only, same guide for every figure. One commit was skipped for touching more than 60 files; 102 touched no `src/` file; **183 commits are used**. Guide B placed 559 file-instances and could not place 28: all are the deleted file `src/aggregation.ts` (the pre-split aggregation module, which no pattern in either guide names). Guide A placed 226 and could not place 361 of 587, which is why the committed guide cannot read change coupling: its `unmapped` bucket pairs with every area. A commit is counted once per pair of areas it touches. Baseline: nothing to compare.

Top pairs, Guide B (the first 11 rows of the 55 pairs; the full list is `coupling.mjs B` output):

| Co-changed commits | Pair | Import link between them? |
|---|---|---|
| 24 | api + indexes | yes (`collection.ts` → `index-manager.ts`, `query-analyzer.ts`) |
| 20 | api + errors | yes |
| 16 | aggregation + api | yes |
| 16 | api + query | yes |
| 16 | errors + indexes | yes |
| 16 | api + primitives | yes |
| 15 | api + update | yes |
| 12 | aggregation + errors | yes |
| 12 | query + update | yes |
| 10 | aggregation + query | yes (K1) |
| 10 | errors + query, indexes + query, primitives + query | yes |

The `api` area co-changes with everything because `collection.ts` is the one module that calls every engine (23 out-edges, the widest file); that is the shape of a facade, and each of those pairs has an import link.

**Candidate seams: pairs that co-change in 3 or more commits with no import link in either direction** (Guide B, any edge kind). Prose, no score, nothing enforced:

| Co-changed commits | Pair | What the commits are |
|---|---|---|
| 7 | aggregation + indexes | MAN-97 (parse tripwire, 10 `src/` files), MAN-68 (BSON value types, 20), MAN-60 (own-property keys, 18), MAN-13 (error names, 33), and older bulk commits |
| 7 | indexes + update | MAN-97, MAN-64 (matcher semantics), MAN-69 (one BSON order), MAN-60, MAN-13 |
| 4 | schema + update | MAN-87 (parse a filter once at the command), MAN-64, MAN-60, MAN-13 |
| 4 | indexes + schema | the same contract commits |
| 3 | geo + update, aggregation + schema | the same |
| 3 | aggregation + gridfs, gridfs + indexes | MAN-68, MAN-61 (one write lock per file), MAN-59 (one name-to-file rule) |

Every one is a **contract commit**: a rule that lives in a shared primitive (`bson-types.ts`, `document-utils.ts`, `regex-guard.ts`, `errors.ts`, `parse-tripwire.ts`, `storage-paths.ts`, `lock-registry.ts`) and so is felt in each area that calls the primitive, without those areas importing each other. They are coupling the imports do not show, and the likely reason two concurrent PRs on such a rule conflict in six to ten files at once. They are not missing imports, and nothing here argues for adding one. The repo already knows it: `docs/areas/storage.md` ("A new value type needs every value path, not just the serializer") lists the paths, and `finding-b25f411f` owns the tripwire's fan-out. No new record is warranted: no pair here shows something those do not.

## Wrong-way dependencies

Imports should flow downwards: API → engines → primitives. That is the layering `CLAUDE.md`'s Architecture section describes and the one the code draws, with these exceptions, ranked by what they cost:

1. **`utils.ts` → `query-matcher.ts`** (`utils.ts:15`; used at `:310` and `:330`, the `$elemMatch` projection). A shared primitive importing an engine. It is the edge that pulls `utils.ts` into K1, and through `geo/shapes.ts`, `aggregation/densify.ts` and `aggregation/partition.ts` (which import `utils.ts`) pulls those in too. Finding 1.
2. **`schema/validator.ts` → `query-matcher.ts`** (`schema/validator.ts:8-13`: `BSON_TYPE_ALIASES`, `NUMBER_TYPE_CODES`, `getBSONTypeCode`, `matchesBSONType`), against `query-matcher.ts` → `schema/index.ts` (`:36`). Four BSON type-table symbols live in the matcher and are used by the validator; the matcher in turn calls the validator for `$jsonSchema`. Finding 1.
3. **`query-matcher.ts` → `aggregation/index.ts`** (`:26`, `evaluateExpression` only) against `aggregation/cursor.ts` → `query-matcher.ts` (`:4`). `$expr` and `$match` each need the other's engine. Through the barrel, the matcher loads the cursor. Finding 1.
4. **`aggregation/stage-errors.ts` (an `errors`-area file) → `aggregation/helpers.ts`** (`stage-errors.ts:5`, `getBSONTypeName`). File-level acyclic, so nothing fails; under Guide B it closes an `errors` → `aggregation` → `storage` → `errors` area loop (`aggregation/cursor.ts:64` imports `storage-paths.ts`, which imports `errors.ts`). The error classifier a file in the error area needs is a type-name helper that lives with aggregation; `bson-format.ts` (`errors` area) already has a `bsonTypeName`, which is the duplicated decision in `finding-5effa04b` (several owners of BSON type naming that disagree). Report only: filing it would restate that.
5. **`types.ts` → `schema/types.ts`** (`types.ts:5`, type-only): the shared type file depends on one area's type file. The Drift report called this "one upward type-only edge"; I find the same single one in `types.ts`. `gridfs.ts` → `collection.ts`/`cursor.ts`/`db.ts` (type-only) is also "up", by design, since a bucket is a client of the driver-shaped API. No runtime effect. Report only.
6. **`update-pipeline.ts` → `aggregation/cursor.ts`** (`update-pipeline.ts:11`, `checkStageShapes`) and `aggregation/index.ts` (`:10`). Direction is fine (update uses aggregation), but it imports the 3,680-line cursor module by value for one validator, so a split of `cursor.ts` has a caller outside `aggregation/` to move too. Report only.

**Not found** (checked): an engine importing a driver-shaped class by value; a primitive other than `utils.ts` importing an engine (`bson-types.ts` imports nothing in `src/`, `document-utils.ts` and `errors.ts` import only `bson-types.ts`, `bson-format.ts` and types); `src/index.ts` imported by anything in `src/`; a `src/` file unreachable from `src/index.ts` (0 of 67).

## Hubs

Fan-in / fan-out are distinct files (all edge kinds), `scc-edges.mjs`:

| Module | In | Out | Reading |
|---|---|---|---|
| `errors.ts` | 33 | 2 | leaf hub (imports `bson-format.ts` and a type) |
| `types.ts` | 31 | 1 | type-only hub: every importer uses `import type` |
| `bson-types.ts` | 26 | 0 | leaf hub |
| `document-utils.ts` | 20 | 2 | leaf hub |
| `aggregation/types.ts` | 19 | 1 | leaf within `aggregation` |
| `aggregation/stage-errors.ts` | 15 | 4 | leaf-ish; see wrong-way item 4 |
| `aggregation/operand.ts`, `aggregation/helpers.ts` | 10, 9 | 3, 1 | |
| `utils.ts` | 9 | 5 | **in K1**; three jobs (sort-key ordering, projection, server-style formatting) |
| `query-matcher.ts` | 7 | 13 | **in K1**; the widest engine |
| `collection.ts` | 3 | 23 | facade; the widest module overall |
| `aggregation/cursor.ts` | 2 | 22 | **in K1**; 3,680 lines |
| `aggregation/operators/index.ts`, `aggregation/expression.ts` | 3, 4 | 10, 9 | **in K2** |

A hub that many import and that imports little (`errors.ts`, `types.ts`, `bson-types.ts`, `document-utils.ts`) is a healthy foundation: a change to it is wide but flows one way. The hubs that are both imported and importing (`utils.ts`, `query-matcher.ts`, `aggregation/cursor.ts`) are exactly K1. `options.ts` is not an import hub (2 importers). `document-utils.ts` is not a tangle either: `docs/areas/storage.md` already warns that a change to value types needs every value path; that is a decision spread across modules, which the Drift report owns.

## Ways in

| Area (Guide B) | Is there one way in? | Do callers use it or reach past? |
|---|---|---|
| package | `src/index.ts`; `package.json` `exports` is `"."` only | tests: the harness imports only `src/index.ts`; 38 test files import `src/` and 28 of those reach past it (below) |
| api | `src/index.ts` is the only importer of `client.ts`/`db.ts`/`collection.ts`/`cursor.ts` outside the group | uses it |
| aggregation | `aggregation/index.ts` exports `evaluateExpression`, `AggregationCursor` and two types | **reached past**: `query-matcher.ts` → `parse.ts`; `update-pipeline.ts` → `cursor.ts`; `collection.ts` → `stage-errors.ts`/`types.ts`; test files reach 10 distinct aggregation internals (`operators/index.ts`, `operators/date.ts`, `expression.ts`, `parse.ts`, `cursor.ts`, `date-utils.ts`, `operand.ts`, `gap-fill.ts`, `partition.ts`, `traverse.ts`). Five files are imported from outside the area, and the barrel `index.ts` is only one of them |
| query | `query-matcher.ts` (6 importing areas), `parse-tripwire.ts` (4) | uses them; 2 test files import `query-matcher.ts`, 2 `parse-tripwire.ts` |
| update | `update-operators.ts`, `update-pipeline.ts`, both imported by `collection.ts` only | clean |
| indexes | `index-manager.ts`, `query-analyzer.ts`, both imported by `collection.ts` only (and a type import) | clean; 1 test reaches `index-manager.ts` |
| geo | `geo/index.ts` (3 importing areas) | clean; 4 test files reach `geo/geometry.ts`, `geo/distance.ts`, `geo/errors.ts` |
| schema | `schema/index.ts` | clean, but it reaches back (`validator.ts` → matcher) |
| storage | `storage-paths.ts`, `lock-registry.ts`, `key-state.ts`, `collection-file.ts` | callers use the four files; 5 test files import `collection-file.ts`, 3 `key-state.ts`, 3 `storage-paths.ts`, 2 `lock-registry.ts` |
| gridfs | `gridfs.ts` | clean; 1 test reaches it |
| errors / primitives | many small files, all leaves | fine; `utils.ts` is the exception |

## Tests' reach into `src/` internals

155 test files; 38 import `src/` (72 edges); `test/test-harness.ts` imports only `src/index.ts`. **10** test files import only `src/index.ts`, **21** only internals, **7** both. They reach 29 distinct internal files, 10 of them under `aggregation/`: `test/unit/aggregation/*` (11 distinct internal files between them: the operator, parse and expression units), `test/integration/crud` and `indexes` (storage internals: `collection-file`, `key-state`, `lock-registry`, `storage-paths`, `size-warning`, `index-manager`), `test/integration/errors` (matcher, cursor, operators). That is how the unit tests are written and is not a defect; it is the cost a rebuild of `aggregation/` or `collection-file.ts` behind a seam would meet first, so it is recorded here, not filed.

## Rebuild readiness per area (Guide B names)

What stops each area being refactored or rebuilt behind its entry files. Cost-framed, no score.

| Area | Could it be rebuilt behind a seam? | What stops it |
|---|---|---|
| api (`collection.ts`, `db.ts`, `client.ts`, `cursor.ts`, `options.ts`, `types.ts`, `size-warning.ts`, `index.ts`) | **Yes from outside**: one importer (`index.ts`), harness imports only `index.ts` | inside, `collection.ts` (2,968 lines, 23 out-edges) calls every engine; that is size, not a tangle. `types.ts` is a type hub of 31 importers: a shape change ripples through type-checking only |
| aggregation | **Not yet** | in K1 (cursor, index, densify, partition) and K2 (accumulators, expression, operators); `query-matcher` and `update-pipeline` reach in; 10 internal files are pinned by tests; `cursor.ts` (3,680 lines) cannot be split by stage family without first leaving K1 |
| query (`query-matcher.ts`, `parse-tripwire.ts`) | Not yet | `query-matcher.ts` is in K1 (7 importers, 13 out-edges), used by 6 areas |
| update | **Yes** | two entry files, one importer; imports the matcher and the aggregation cursor, no cycle |
| indexes | **Yes** | planner imports no engine; `index-manager.ts` imports the matcher (`:19`) for the candidate filter, by design |
| geo | Once `utils.ts` leaves K1 | `geo/shapes.ts` imports `utils.ts` formatters (`geo/shapes.ts:8-14`), which is why `geo/*` is in K1; single entry `geo/index.ts` |
| schema | Not yet | mutual with the matcher through four type-table symbols (finding 1) |
| storage | **Yes** | four entry files, importers are `collection.ts`, `db.ts`, `gridfs.ts` and (by value) `aggregation/cursor.ts` for the database-name classifier, plus `index-manager.ts` (type). The import graph does not show process-global mutable state in this area: `collection-file.ts` (`appending` `:259`, `knownClean` `:502`, test hooks `faultHook` `:404`, `appendHook` `:598`), `key-state.ts` (`states` `:39`) and `lock-registry.ts` (`entries` `:31`), so a second implementation behind the same entry files would have to honour that shared state |
| gridfs | **Yes** | one file, one importer; type-only reach into the driver classes |
| errors | **Yes** (leaves), one edge out | `stage-errors.ts` → `aggregation/helpers.ts` |
| primitives | `bson-types.ts`, `document-utils.ts`: yes; **`utils.ts`: no** | it imports the matcher and is the K1 hinge; its three jobs (sort-key order, projection, server-style formatting) are consumed by different areas |

## Guide A against the graph, and proposed guide edits

These are proposals, recorded **separately from code movement**. This run edits no `areas.json`, adds no test, check or count that enforces a guide.

**What differs.** Guide A has six areas, of which three own `src/` paths, and:
- 51 of 67 `src/` files (76% of files, 21,783 of 31,104 lines, 70%) are in no area, including everything in `query-matcher.ts`, `update-*`, `aggregation/` (except `stage-errors.ts`), `geo/`, `schema/`, `utils.ts`, `types.ts`, `options.ts`, `bson-types.ts`, `index-keys.ts`, `lock-registry.ts`, `mutex.ts`, `storage-paths.ts`, `parse-tripwire.ts`. 65% of the window's `src/` file changes are in no area (Drift measured the same figures independently).
- `storage` holds both the on-disk files (`collection-file.ts`, `stream-json.ts`, `key-state.ts`) **and** the whole driver-shaped API (`collection.ts`, `db.ts`, `client.ts`, `cursor.ts`, `size-warning.ts`) **and** the shared value primitive `document-utils.ts`. The graph says those are three layers, not one area: the API is imported only by `index.ts`, the files by the API, the primitive by nearly everything.
- `docs/areas/storage.md`, `errors.md` and `indexes.md` are the only lessons files that reach a builder through the registry; the parse-at-the-command contract has no area, so no lesson file reaches it.

**Guide B** (the one this report measures with; first match wins; paths are `src/` prefixes; the same list is in `analyse.mjs`, Appendix A):

| Area | Paths |
|---|---|
| errors | `src/errors.ts`, `src/bson-format.ts`, `src/aggregation/stage-errors.ts`, `src/geo/errors.ts`, `src/regex-guard.ts` |
| indexes | `src/index-manager.ts`, `src/query-analyzer.ts`, `src/index-keys.ts` |
| api | `src/index.ts`, `src/client.ts`, `src/db.ts`, `src/collection.ts`, `src/cursor.ts`, `src/options.ts`, `src/types.ts`, `src/size-warning.ts` |
| gridfs | `src/gridfs.ts` |
| storage | `src/collection-file.ts`, `src/stream-json.ts`, `src/key-state.ts`, `src/storage-paths.ts`, `src/lock-registry.ts`, `src/mutex.ts` |
| query | `src/query-matcher.ts`, `src/parse-tripwire.ts` |
| update | `src/update-operators.ts`, `src/update-pipeline.ts` |
| aggregation | `src/aggregation/` (after `stage-errors.ts` matched `errors`) |
| geo | `src/geo/` (after `geo/errors.ts` matched `errors`) |
| schema | `src/schema/` |
| primitives | `src/utils.ts`, `src/document-utils.ts`, `src/bson-types.ts` |

**Proposed edits to `docs/areas/areas.json`** (a registry change, not a code move; the existing decision is `finding-80771525`, with four siblings that one answer settles):
1. Add `query`, `update`, `aggregation`, `geo` and `schema` areas, as Guide B, so the engines that hold the window's work (40% of file changes in `aggregation/` alone) have an owner and a lessons file. Of these, `aggregation` (with `parse-tripwire.ts`) is the one a builder is most likely to need next.
2. Move `src/document-utils.ts` out of `storage` into a `primitives` area with `utils.ts` and `bson-types.ts`: it is imported by 20 files across every area, not a storage concern. (Items 1 and 3 alone are the minimal form of this proposal.)
3. Add `src/index-keys.ts` to `indexes`, `src/storage-paths.ts`, `src/lock-registry.ts` and `src/mutex.ts` to `storage` (`finding-a7dde9d3`, `finding-f70d3c89`, `finding-0a68464c`), `src/geo/errors.ts` to `errors`.
4. Split the driver-shaped API from `storage`: either an `api` area (`client`, `db`, `collection`, `cursor`, `options`, `types`, `size-warning`, `index`) keeping its lessons in a new file, or leave the driver-shaped files in `storage` and say so in `docs/areas/storage.md`.
5. Map `docs/reports/` (in no area; `finding-1554ed71`, `finding-5afed00c`).

Each new area is a new lessons file to keep true, which is a cost; item 1 is the one with a reader waiting. The guide is a guide, not a rule: none of this is a check.

## Findings

### 1. The 11-module cycle is three seams, not one edge — Medium, larger tidy (size of move)

**Area:** unmapped (`src/utils.ts`, `src/query-matcher.ts`, `src/schema/validator.ts`, `src/aggregation/index.ts`, `src/aggregation/cursor.ts`, `src/geo/*`); crosses `aggregation` ↔ `query` ↔ `schema` ↔ `primitives` under Guide B. **Blocks work, breaks nothing.**

**Evidence.** K1 is in the table above. Three imports make the cycle:
- `src/utils.ts:15` `import { matchesFilter, prepareElemMatchBody } from './query-matcher.ts'`, used at `:310` and `:330` (projection of `$elemMatch`).
- `src/schema/validator.ts:8-13` imports `BSON_TYPE_ALIASES`, `NUMBER_TYPE_CODES`, `getBSONTypeCode`, `matchesBSONType` from `../query-matcher.ts`; `src/query-matcher.ts:36` imports `./schema/index.ts` (`validateDocument`, `checkJsonSchema`).
- `src/query-matcher.ts:26` `import { evaluateExpression } from './aggregation/index.ts'`; `src/aggregation/index.ts:7` also exports `AggregationCursor`; `src/aggregation/cursor.ts:4` imports the matcher back.

Removing the first alone leaves a 5-module cycle; removing the first two leaves 3; the barrel-to-direct-import change alone leaves 7; all three leave none (table in "Cycles"). Both earlier statements are partly right: the Code Quality report's "moving projection out of `utils.ts` is the cheapest cut" and the Drift report's "one edge holds the 11 together" are true for six of the eleven modules and not for the cycle.

**Cost.** (a) `finding-ddbeaffb` proposes splitting `aggregation/cursor.ts` (3,680 lines, 27 `exec*` handlers) by stage family; `cursor.ts` is in K1, so every new file inherits the cycle until the three seams are cut. (b) The fix for the projection finding `finding-09f43215` (move projection out of `utils.ts`) will not by itself lower the count of cyclic modules below 9. (c) Any attempt to unit-test the matcher, the validator or `geo/shapes.ts` pulls the aggregation cursor and its 20-odd imports into the module graph.

**Direction (size of move, not a change to take on in passing).** Three small moves, in this order: move the projection code (`utils.ts:300-452`, `prepareProjection`, `projectionMode`, `applyProjection`) beside the cursor/collection code that calls it, or give it its own file; move the four BSON type-table symbols from `query-matcher.ts` to `bson-types.ts` (which already holds "the one classifier for BSON values" per `CLAUDE.md`); have the matcher import `./aggregation/expression.ts` instead of the barrel. After those three, K1 is gone and K2 (finding 2) is what is left. No rename or reformat is proposed.

### 2. A load-order failure in the 4-module aggregation cycle — Medium (latent)

**Area:** unmapped (`src/aggregation/operators/accumulators.ts`, `accumulators.ts`, `expression.ts`, `operators/index.ts`). **Breaks something when reached; nothing reaches it today.**

**Evidence (probe, `probe-entry.mjs`: one fresh process per module, `node --experimental-strip-types`):**

```
src/aggregation/accumulators.ts            ok
src/aggregation/expression.ts              ok
src/aggregation/operators/index.ts         ok
src/aggregation/operators/accumulators.ts  FAIL ReferenceError Cannot access 'evalSum' before initialization
src/aggregation/cursor.ts                  ok
src/aggregation/densify.ts                 ok
src/aggregation/index.ts                   ok
src/aggregation/partition.ts                ok
src/geo/index.ts                           ok
src/geo/operators.ts                       ok
src/geo/shapes.ts                          ok
src/query-matcher.ts                       ok
src/schema/index.ts                        ok
src/schema/validator.ts                    ok
src/utils.ts                               ok
src/update-pipeline.ts                     ok
src/document-utils.ts                      ok
src/index.ts                               ok
```

The same failure in the compiled layout (`tsc -p tsconfig.build.json --outDir <scratch>`, then `import('<scratch>/aggregation/operators/accumulators.js')` as the only import: `FAIL ReferenceError Cannot access 'evalSum' before initialization`; the sibling `operators/index.js` loads).

**Why.** `operators/accumulators.ts:17` imports `../accumulators.ts`, which imports `./expression.ts` (`accumulators.ts:17`), which imports `./operators/index.ts` (`expression.ts:9`), which imports `./accumulators.ts` (`operators/index.ts:64`, the module still evaluating) and builds its table at module scope: `operators/index.ts:205` `$sum: accumulators.evalSum`. `evalSum` is `export const … = handler('$sum')` (`operators/accumulators.ts:47`), still in its temporal dead zone. Entering the cycle at any other member works, because then `operators/index.ts` evaluates after its dependencies.

**Cost.** Any unit test, script or refactor whose first import in a process is `operators/accumulators.ts` fails; a contributor who writes a focused accumulator test (the natural test for a 4-module engine) meets the error with no hint it is the import order. Today no shipped path hits it: `package.json` `exports` exposes `"."` only, `src/index.ts` loads, and no test file imports `operators/accumulators.ts` first (test files import 10 distinct aggregation internals, 4 of them import `operators/index.ts`; none imports `operators/accumulators.ts`). It dates from MAN-77 (`dffb290`), where the 4-cycle appeared in the history table. The Code Quality report's "no load-order failure" was measured on the entries the package and tests use.

**Direction.** The robust fix is to remove the cycle (K2 has four edges; `operators/accumulators.ts` → `accumulators.ts` and `accumulators.ts` → `expression.ts` are the two that carry the engine to the expression evaluator, and `expression.ts` → `operators/index.ts` carries it back). A cheaper one is to make the table in `operators/index.ts` lazy; either is a design choice for the builder. A regression test that imports each aggregation module first, in its own process, would witness it.

### 3. Guide A leaves most of `src/` unowned and names the API `storage` — Low

**Area:** unmapped (`docs/areas/areas.json`). **Blocks nothing today; makes an area-to-area review blind.**

Measured above: 51 of 67 files, 21,783 of 31,104 lines, 65% of the window's changes in no area; the driver-shaped API, the file format and a shared primitive in one `storage` area. For *this* review, that is why the area graph under Guide A shows four areas and 10 links, and why change coupling under Guide A cannot place 361 of 587 file-instances. The proposals are under "Guide A against the graph". The decision is already open (`finding-80771525`, revised by Drift; its siblings `finding-a7dde9d3`, `finding-f70d3c89`, `finding-0a68464c`, `finding-b25f411f`); this run revises `finding-80771525` with Guide B as a worked proposal and does not file again.

## Items judged sound (clean results, stated so the next run can hold them)

- **Direction.** Zero value edges from an engine, `errors`, `storage`, `indexes` or `geo` into a driver-shaped class; `src/index.ts` is imported by nothing in `src/`; every `src/` file is reachable from it (0 of 67 unreachable).
- **One way in for the package.** `exports` is `"."`; `main`/`types` agree; `files` is `dist` and `CHANGELOG.md`; no shipped file is reachable from outside except through `dist/index.js`.
- **Planner decoupled from the matcher.** `query-analyzer.ts` imports no engine (`types.ts` type-only and `bson-types.ts`); `index-manager.ts` imports the matcher once, by design.
- **`gridfs.ts` ↔ `collection.ts` ↔ `collection-file.ts`.** No cycle; `gridfs.ts` takes the driver classes as types only.
- **`parse-tripwire.ts` and the parse-at-the-command files.** `parse-tripwire.ts` is a leaf; `aggregation/parse.ts` is downstream of K2 and in no cycle.
- **Type-only edges.** 68, none in a cycle; one points up (`types.ts` → `schema/types.ts`).
- **Dynamic imports, inline markers.** 0 and 0.
- **Typecheck and lint.** Both exit 0 at HEAD.

## Trend ledger

Stable, descriptive names. Severity as in the table above; delta against the previous run is `new` for every row (baseline). The "measured" column is what the next run diffs against, under the guide and rule named.

| Name | Severity | Measured at `c80bcf6` | Delta |
|---|---|---|---|
| `knot K1: matcher / aggregation cursor / schema / geo / utils` | Medium | 11 modules; 3 seams (utils → matcher, validator → matcher, matcher → `aggregation/index.ts`); one edge removed leaves 5 | new |
| `knot K2: aggregation accumulators / expression / operators` | Medium (latent) | 4 modules; load-order failure at `operators/accumulators.ts` reproduced | new |
| `load-order failure, first-import operators/accumulators.ts` | Medium (latent) | `ReferenceError: Cannot access 'evalSum' before initialization` in source and compiled | new |
| `area guide A coverage` | Low | 51 of 67 files / 21,783 of 31,104 lines unmapped; 6 areas, 3 with `src/` paths | new |
| `engine → driver-shaped value imports` | clean | 0 | new |
| `primitive → engine imports` | Low | 1 (`utils.ts` → `query-matcher.ts`) | new |
| `type-only edge pointing up` | clean | 1 (`types.ts` → `schema/types.ts`) | new |
| `tests importing src/ internals` | observation | 28 of 38 importing files (21 internals-only, 7 both); 29 internal files, 10 under `aggregation/` | new |
| `co-change without import link (Guide B, ≥3)` | observation | 8 pairs, all contract commits (MAN-97, 87, 69, 68, 64, 61, 60, 59, 13) | new |
| `CI job running lint` | owned (`finding-c45c58ff`) | 0 of 6 jobs | new |
| `graph size` | info | 67 files, 321 edges (253 value, 68 type, 0 dynamic), 0 unparsed, 0 unresolved | new |

## Records filed

Searched before filing (`GET /api/proxy/records?to=project&state=open&text=…`, and a full read of the 223 open records at the start): `evalSum`, `before initialization`, `load order`, `first import` returned nothing; `operators/accumulators` returned `finding-796ad810` and `finding-a94221d1` (the add/getResult engine versus the evaluate layer: adjacent, neither names the load-order failure); `cycle` returned `finding-ddbeaffb`, `finding-09f43215` was found through `utils.ts`; `areas.json` and `unmapped` returned the five registry findings; `lint` / `ci.yml` returned `finding-c45c58ff`.

| Finding in this report | Record | Action |
|---|---|---|
| 1. The 11-module cycle is three seams | `finding-ddbeaffb` | **revised** (v4): independent measurement, the three seams, the edge-removal table |
| 1. (consequence for the projection fix) | `finding-09f43215` | **revised** (v2): moving projection out of `utils.ts` leaves a 5-module cycle; do not close the cycle finding on it |
| 2. Load-order failure in the 4-module cycle | `finding-97edf7dd` | **new** (v2 after a count correction), `to: project`, `in: MAN-99` |
| 3. Guide A leaves most of `src/` unowned | `finding-80771525` | **revised** (v3): Guide B as a worked proposal, measured effect on an area-to-area review |
| Tests pin internals | — | not filed: breaks nothing, blocks no task |
| Co-change without an import link | — | not filed: contract commits, owned by `finding-b25f411f` and the storage lesson |
| CI runs no lint | `finding-c45c58ff` | linked in the Scope audit, not refiled |
| Commit the measuring scripts or stop calling the ledger diffable | `finding-b8b90d41` | linked ("Measured commits and commands"), not refiled |
| `stage-errors.ts` → `aggregation/helpers.ts`, `types.ts` → `schema/types.ts`, `update-pipeline.ts` → `aggregation/cursor.ts` | — | observations in "Wrong-way dependencies"; none breaks anything; `finding-5effa04b` owns the BSON type-naming duplication behind the first |

Nothing is `to` the person: no finding concerns their own systems and nothing is urgent. No larger tidy beyond finding 1 (a size-of-move record, already on the backlog as `finding-ddbeaffb`). `finding-ddbeaffb`, `finding-09f43215` and `finding-80771525` stay open; no record was ended.

## Adversarial Second-Read

**Tier 2** (a fresh-context sub-agent with no memory of the report-writing turn; given only the repo, the report path and the question). Tier 1 (a separate session) was not available inside this run.

**Question:** "What is the largest item in this window that this report missed or misfiled?"

**Reader's answer, in full:** the report misfiles the parse-at-the-command contract (MAN-86..97), the window's biggest and least-settled change, by calling it a leaf. `src/aggregation/parse.ts:19-30` imports `../bson-types.ts`, `../parse-tripwire.ts`, `./operators/index.ts` (a K2 member), `./operand.ts` and `./stage-errors.ts`, so it sits downstream of K2. `stage-specs.ts` imports `checkFieldName` from `./parse.ts`, and `cursor.ts` imports both. `query-matcher.ts:27` imports `parse.ts` by value, so the matcher has a second value route into the whole operator table (`query-matcher` → `parse.ts` → `operators/index.ts` → K2) that the "cheapest single change" (matcher imports `expression.ts` instead of the barrel) does not cut. The "not in a cycle" half holds (its own SCC pass found exactly the 11 and the 4, 67 files); the mistake is the "leaf" description and the "sound" verdict. The same contract also puts a test-only tripwire into 7 production importers across 5 areas, which the report leaves to `finding-b25f411f`. Spot-checks all held: the SCCs and their members, the three edge-cut results (5, 7, and 4 only), the history table (`dffb290~1` 55 files / 12-cycle, `dffb290` 56 / [4, 11], `e91ba4e` 48 / 15), the load-order failure (it probed all 67 modules, one process each: only `operators/accumulators.ts` fails), the window counts (44 and 46 commits; 237 and 247 file changes; 94 of 237 = 40% in `aggregation/`), and every file:line claim it tried. It also noted that the 18-module probe in the report was narrower than 67 (nothing else fails), that `collection-file.ts`, `key-state.ts` and `lock-registry.ts` hold process-global mutable state the import graph cannot show, and that the change-coupling counts cover all history, not the window (the report says so).

**Probe of the answer against source:** `src/aggregation/parse.ts:19-30` read at HEAD, and the graph re-run for `parse.ts`, `stage-specs.ts` and `parse-tripwire.ts`: `parse.ts` out-edges are `bson-types`, `parse-tripwire`, `aggregation/operators/index`, `aggregation/operand`, `aggregation/stage-errors`; in-edges are `aggregation/cursor`, `aggregation/stage-specs`, `query-matcher`. The reader is right: the report's sentence "`parse.ts` imports only `parse-tripwire.ts` and the type files" was wrong, and "Leaves; not in a cycle" overstated `parse.ts`. The globals are at `collection-file.ts:259,404,502,598`, `key-state.ts:39`, `lock-registry.ts:31`.

**Fixed in place:** "Changes since the previous report", the Finding-1 cycle paragraph, "Items judged sound" and the storage row of "Rebuild readiness" now say that `parse.ts` is downstream of K2 (no cycle, a second matcher-to-operator-table route) and that storage's shared mutable state is outside the import graph. No finding changes: nothing here breaks or blocks anything beyond what finding 1 already says.

- **outcome:** disagree
- **differed:** yes (the reader's answer, the parse region described as a leaf, differs from the report's own top finding, the 11-module cycle)
- **disposition:** fixed in place

## Appendix A: scripts and commands

All scripts are throwaway, kept in the scratchpad, **not committed**, and add no dependency (they use the repo's own `typescript`). Run them with `bash`, not zsh (zsh does not word-split and broke two loops in the research pass). They take the repo root as `argv[2]` (`graph.mjs`, `analyse.mjs`, `coupling.mjs`, `hist.mjs`, `probe-entry.mjs`, `who.mjs`, `window.mjs`) or run from the repo root (`scc-edges.mjs`, `rem.mjs`, `rem2.mjs`, `q.mjs`, `tests.mjs`, `tests2.mjs`; they import `graph.mjs` beside them). `graph.mjs` is imported by the others and must sit in the same directory.

### A.1 Commands (from the repo root; `S` is the directory the scripts live in)

```bash
npm ci --ignore-scripts
npm run typecheck; npm run lint; FUZZ_RUNS=25 npm test
node $S/graph.mjs .                       # files, edges, unresolved, unparsed
node $S/analyse.mjs "$PWD" > analyse.json         # A and B: links, SCCs, entry files, members, loc
node $S/analyse.mjs "$PWD" value > analyse-value.json   # same, value edges only
node $S/scc-edges.mjs .  ; node $S/rem.mjs . ; node $S/rem2.mjs .   # cycle edges, single-edge removal, edge sets
node $S/q.mjs .                           # wrong-way and entry questions
node $S/tests.mjs . ; node $S/tests2.mjs .     # test reach into src/
node $S/coupling.mjs "$PWD" 60 B src ; node $S/coupling.mjs "$PWD" 60 A src   # change coupling; window = all non-merge commits, skip > 60 files
node $S/hist.mjs "$PWD" c80bcf6 9062587 e99d277 e91ba4e dffb290~1 dffb290  # cycle history
node $S/window.mjs "$PWD" e91ba4e         # where work landed
node $S/who.mjs "$PWD" aggregation indexes   # commits touching both areas (Guide-B subset in the script)
node $S/probe-entry.mjs "$PWD" src/aggregation/operators/accumulators.ts ...   # one fresh process per module
```

### A.2 Probe of the compiled layout

```bash
npx tsc -p tsconfig.build.json --outDir "$S/dist-probe" --declaration false --declarationMap false --sourceMap false
ln -sfn "$PWD/node_modules" "$S/node_modules"
node -e "import('$S/dist-probe/aggregation/operators/accumulators.js').then(()=>console.log('ok')).catch(e=>console.log('FAIL',e.constructor.name,e.message))"
# FAIL ReferenceError Cannot access 'evalSum' before initialization
```

### A.3 Script text

#### `graph.mjs` — Import graph, SCC, shared by the others

```js
// Seams & Tangles import graph. Usage: node graph.mjs <repoRoot> [guide: A|B]
// Parses src/ (and optionally test/) with the repo's own typescript (already a devDependency).
import { createRequire } from 'node:module';
import fs from 'node:fs';
import path from 'node:path';
const root = path.resolve(process.argv[2] || '.');
const require = createRequire(path.join(root, 'package.json'));
const ts = require('typescript');

export function walk(dir, out = []) {
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, e.name);
    if (e.isDirectory()) walk(p, out);
    else if (/\.ts$/.test(e.name) && !/\.d\.ts$/.test(e.name)) out.push(p);
  }
  return out;
}
export function buildGraph(dirs) {
  const files = dirs.flatMap((d) => walk(path.join(root, d)));
  const rel = (f) => path.relative(root, f).split(path.sep).join('/');
  const fileSet = new Set(files.map(rel));
  const edges = []; // {from,to,kind:'value'|'type'|'dynamic', spec}
  const unresolved = []; const unparsed = [];
  const resolve = (from, spec) => {
    if (!spec.startsWith('.')) return null;
    const base = path.posix.normalize(path.posix.join(path.posix.dirname(from), spec));
    const cands = [base, base.replace(/\.js$/, '.ts'), base + '.ts', base + '/index.ts'];
    return cands.find((c) => fileSet.has(c)) || undefined;
  };
  for (const f of files) {
    const r = rel(f);
    let sf;
    try { sf = ts.createSourceFile(r, fs.readFileSync(f, 'utf8'), ts.ScriptTarget.Latest, true); }
    catch (e) { unparsed.push(r); continue; }
    const add = (spec, kind, node) => {
      if (spec == null) return;
      const t = resolve(r, spec);
      if (t === null) return; // bare package / node: builtin
      if (t === undefined) { unresolved.push({ from: r, spec }); return; }
      edges.push({ from: r, to: t, kind, spec });
    };
    const visit = (n) => {
      if (ts.isImportDeclaration(n) && ts.isStringLiteral(n.moduleSpecifier)) {
        const c = n.importClause;
        let type = false;
        if (c) {
          if (c.isTypeOnly) type = true;
          else if (!c.name && c.namedBindings && ts.isNamedImports(c.namedBindings) && c.namedBindings.elements.length && c.namedBindings.elements.every((e) => e.isTypeOnly)) type = true;
        }
        add(n.moduleSpecifier.text, type ? 'type' : 'value', n);
      } else if (ts.isExportDeclaration(n) && n.moduleSpecifier && ts.isStringLiteral(n.moduleSpecifier)) {
        let type = n.isTypeOnly;
        if (!type && n.exportClause && ts.isNamedExports(n.exportClause) && n.exportClause.elements.length && n.exportClause.elements.every((e) => e.isTypeOnly)) type = true;
        add(n.moduleSpecifier.text, type ? 'type' : 'value', n);
      } else if (ts.isCallExpression(n) && n.expression.kind === ts.SyntaxKind.ImportKeyword && n.arguments[0] && ts.isStringLiteralLike(n.arguments[0])) {
        add(n.arguments[0].text, 'dynamic', n);
      } else if (ts.isImportTypeNode(n) && ts.isLiteralTypeNode(n.argument) && ts.isStringLiteral(n.argument.literal)) {
        add(n.argument.literal.text, 'type', n); // import('x').T
      }
      ts.forEachChild(n, visit);
    };
    visit(sf);
  }
  return { root, files: files.map(rel), edges, unresolved, unparsed };
}
export function scc(nodes, adj) { // Tarjan
  let idx = 0; const st = []; const on = new Set(); const I = new Map(), L = new Map(); const out = [];
  const sc = (v) => { I.set(v, idx); L.set(v, idx); idx++; st.push(v); on.add(v);
    for (const w of adj.get(v) || []) { if (!I.has(w)) { sc(w); L.set(v, Math.min(L.get(v), L.get(w))); } else if (on.has(w)) L.set(v, Math.min(L.get(v), I.get(w))); }
    if (L.get(v) === I.get(v)) { const c = []; let w; do { w = st.pop(); on.delete(w); c.push(w); } while (w !== v); out.push(c); } };
  for (const v of nodes) if (!I.has(v)) sc(v);
  return out;
}
if (import.meta.url === `file://${process.argv[1]}`) {
  const g = buildGraph(['src']);
  console.log(JSON.stringify({ files: g.files.length, edges: g.edges.length, unresolved: g.unresolved, unparsed: g.unparsed }, null, 1));
}
```

#### `analyse.mjs` — Area links, SCCs, entry files; defines Guide A (reads areas.json) and Guide B

```js
import { buildGraph, scc } from './graph.mjs';
import fs from 'node:fs';
const root = process.argv[2];
const g = buildGraph(['src']);
const guideA = JSON.parse(fs.readFileSync(root + '/docs/areas/areas.json', 'utf8'));
const mapA = (f) => { for (const a of guideA) if (a.paths.some((p) => f === p || f.startsWith(p))) return a.area; return 'unmapped'; };
// Proposed guide B (first match wins)
const B = [
  ['errors', ['src/errors.ts','src/bson-format.ts','src/aggregation/stage-errors.ts','src/geo/errors.ts','src/regex-guard.ts']],
  ['indexes', ['src/index-manager.ts','src/query-analyzer.ts','src/index-keys.ts']],
  ['api', ['src/index.ts','src/client.ts','src/db.ts','src/collection.ts','src/cursor.ts','src/options.ts','src/types.ts','src/size-warning.ts']],
  ['gridfs', ['src/gridfs.ts']],
  ['storage', ['src/collection-file.ts','src/stream-json.ts','src/key-state.ts','src/storage-paths.ts','src/lock-registry.ts','src/mutex.ts']],
  ['query', ['src/query-matcher.ts','src/parse-tripwire.ts']],
  ['update', ['src/update-operators.ts','src/update-pipeline.ts']],
  ['aggregation', ['src/aggregation/']],
  ['geo', ['src/geo/']],
  ['schema', ['src/schema/']],
  ['primitives', ['src/utils.ts','src/document-utils.ts','src/bson-types.ts']],
];
const mapB = (f) => { for (const [a, ps] of B) if (ps.some((p) => f === p || f.startsWith(p))) return a; return 'unmapped'; };
const mode = process.argv[3] || 'value+type';
const E = g.edges.filter((e) => mode === 'value' ? e.kind !== 'type' : true);
const out = {};
function report(name, map) {
  const r = {};
  // file-level SCC
  const adj = new Map(g.files.map((f) => [f, []]));
  E.forEach((e) => adj.get(e.from).push(e.to));
  r.fileSCC = scc(g.files, adj).filter((c) => c.length > 1).map((c) => c.sort());
  // area links
  const links = {};
  E.forEach((e) => { const a = map(e.from), b = map(e.to); if (a === b) return; const k = a + ' -> ' + b; (links[k] ||= { n: 0, v: 0, t: 0, ex: [] }); links[k].n++; links[k][e.kind === 'type' ? 't' : 'v']++; if (links[k].ex.length < 4) links[k].ex.push(`${e.from.replace('src/','')}->${e.to.replace('src/','')}${e.kind==='type'?'(t)':''}`); });
  r.links = links;
  const areas = [...new Set(g.files.map(map))];
  const aadj = new Map(areas.map((a) => [a, new Set()]));
  Object.keys(links).forEach((k) => { const [a, b] = k.split(' -> '); aadj.get(a).add(b); });
  r.areaSCC = scc(areas, new Map([...aadj].map(([k, v]) => [k, [...v]]))).filter((c) => c.length > 1);
  r.mutual = Object.keys(links).filter((k) => { const [a, b] = k.split(' -> '); return a < b && links[b + ' -> ' + a]; });
  // entry files: files with importers from outside area
  const entries = {};
  E.forEach((e) => { const a = map(e.to), b = map(e.from); if (a === b) return; ((entries[a] ||= {})[e.to] ||= new Set()).add(b); });
  r.entries = Object.fromEntries(Object.entries(entries).map(([a, m]) => [a, Object.fromEntries(Object.entries(m).map(([f, s]) => [f, [...s]]))]));
  r.members = Object.fromEntries(areas.map((a) => [a, g.files.filter((f) => map(f) === a).length]));
  const loc = {}; g.files.forEach((f) => { const a = map(f); loc[a] = (loc[a] || 0) + fs.readFileSync(root + '/' + f, 'utf8').split('\n').length; }); r.loc = loc;
  return r;
}
out.mode = mode;
out.counts = { files: g.files.length, edges: E.length, value: E.filter((e) => e.kind === 'value').length, type: E.filter((e) => e.kind === 'type').length, dynamic: E.filter((e) => e.kind === 'dynamic').length };
out.A = report('A', mapA); out.B = report('B', mapB);
console.log(JSON.stringify(out, null, 1));
```

#### `scc-edges.mjs` — Edges inside each SCC, single-edge removal, fan-in/fan-out

```js
import { buildGraph, scc } from './graph.mjs';
const g = buildGraph(['src']);
const adj = new Map(g.files.map((f) => [f, []])); g.edges.forEach((e) => adj.get(e.from).push(e.to));
const comps = scc(g.files, adj).filter((c) => c.length > 1);
for (const c of comps) { const s = new Set(c); console.log('--- SCC', c.length);
  g.edges.filter((e) => s.has(e.from) && s.has(e.to)).forEach((e) => console.log(`  ${e.from.replace('src/','')} -> ${e.to.replace('src/','')} [${e.kind}]`)); 
  // bridge test: for each edge, remove and see if SCC still has >1 member containing both
}
// edge-removal test: which single edges, when removed, dissolve the 11-SCC to singletons/less
const big = comps.find((c) => c.length === 11); const S = new Set(big);
const inE = g.edges.filter((e) => S.has(e.from) && S.has(e.to));
for (const rem of inE) { const a2 = new Map(g.files.map((f) => [f, []])); g.edges.forEach((e) => { if (e !== rem) a2.get(e.from).push(e.to); });
  const cs = scc(big, new Map(big.map((f)=>[f,a2.get(f).filter((x)=>S.has(x))]))).filter((c)=>c.length>1).map((c)=>c.length);
  if (cs.join()!=='11') console.log('removing', rem.from.replace('src/',''),'->',rem.to.replace('src/',''),'gives SCCs',cs); }
// hubs
const fin = {}, fout = {}; g.edges.forEach((e) => { fout[e.from] = (fout[e.from]||new Set()).add?.(e.to) || fout[e.from]; });
const inn = new Map(), out = new Map(); g.files.forEach((f)=>{inn.set(f,new Set());out.set(f,new Set());});
g.edges.forEach((e)=>{inn.get(e.to).add(e.from); out.get(e.from).add(e.to);});
console.log('--- fan-in / fan-out (distinct files), top 22 by in');
[...g.files].sort((a,b)=>inn.get(b).size-inn.get(a).size).slice(0,22).forEach((f)=>console.log(f.replace('src/','').padEnd(36),'in',String(inn.get(f).size).padStart(3),'out',String(out.get(f).size).padStart(3)));
console.log('--- top by out'); [...g.files].sort((a,b)=>out.get(b).size-out.get(a).size).slice(0,10).forEach((f)=>console.log(f.replace('src/','').padEnd(36),'in',inn.get(f).size,'out',out.get(f).size));
```

#### `rem.mjs` — Edge-removal experiments

```js
import { buildGraph, scc } from './graph.mjs';
const g = buildGraph(['src']);
function sccs(skip){ const adj=new Map(g.files.map(f=>[f,[]])); g.edges.forEach(e=>{ if(!skip(e)) adj.get(e.from).push(e.to)}); return scc(g.files,adj).filter(c=>c.length>1).map(c=>c.map(x=>x.replace('src/','')).sort()); }
console.log('without utils->query-matcher:', JSON.stringify(sccs(e=>e.from==='src/utils.ts'&&e.to==='src/query-matcher.ts')));
console.log('without utils->qm AND query-matcher->aggregation/index:', JSON.stringify(sccs(e=>(e.from==='src/utils.ts'&&e.to==='src/query-matcher.ts')||(e.from==='src/query-matcher.ts'&&e.to==='src/aggregation/index.ts'))));
console.log('without qm->aggregation/index only:', JSON.stringify(sccs(e=>e.from==='src/query-matcher.ts'&&e.to==='src/aggregation/index.ts')));
console.log('without all 3 into qm from (utils, schema/validator, aggregation/cursor):', JSON.stringify(sccs(e=>e.to==='src/query-matcher.ts'&&['src/utils.ts','src/schema/validator.ts','src/aggregation/cursor.ts'].includes(e.from))));
console.log('without qm out edges to aggregation/index, schema/index:', JSON.stringify(sccs(e=>e.from==='src/query-matcher.ts'&&['src/aggregation/index.ts','src/schema/index.ts'].includes(e.to))));
// edges from query-matcher: what does it use from aggregation
```

#### `rem2.mjs` — Edge-set removal experiments

```js
// Which edge sets dissolve the 11-module knot. Usage: node rem2.mjs <repo>
import { buildGraph, scc } from './graph.mjs';
const g = buildGraph(['src']);
const sccs = (skip) => { const adj = new Map(g.files.map((f) => [f, []])); g.edges.forEach((e) => { if (!skip(e)) adj.get(e.from).push(e.to); }); return scc(g.files, adj).filter((c) => c.length > 1).map((c) => c.length); };
const E = (a, b) => (e) => e.from === 'src/' + a && e.to === 'src/' + b;
const any = (...fs) => (e) => fs.some((f) => f(e));
const show = (name, f) => console.log(name.padEnd(100), JSON.stringify(sccs(f)));
show('none removed', () => false);
show('utils->query-matcher', E('utils.ts', 'query-matcher.ts'));
show('utils->qm + schema/validator->qm', any(E('utils.ts', 'query-matcher.ts'), E('schema/validator.ts', 'query-matcher.ts')));
show('utils->qm + qm->aggregation/index', any(E('utils.ts', 'query-matcher.ts'), E('query-matcher.ts', 'aggregation/index.ts')));
show('utils->qm + qm->aggregation/index + schema/validator->qm', any(E('utils.ts', 'query-matcher.ts'), E('query-matcher.ts', 'aggregation/index.ts'), E('schema/validator.ts', 'query-matcher.ts')));
show('utils->qm + schema/validator->qm + aggregation/cursor->qm', any(E('utils.ts', 'query-matcher.ts'), E('schema/validator.ts', 'query-matcher.ts'), E('aggregation/cursor.ts', 'query-matcher.ts')));
// qm importing aggregation/expression.ts directly instead of the aggregation/index.ts barrel: replace edge
const g2 = { files: g.files, edges: g.edges.filter((e) => !E('query-matcher.ts', 'aggregation/index.ts')(e)).concat([{ from: 'src/query-matcher.ts', to: 'src/aggregation/expression.ts', kind: 'value' }]) };
const adj = new Map(g2.files.map((f) => [f, []])); g2.edges.forEach((e) => adj.get(e.from).push(e.to));
console.log('qm -> aggregation/expression.ts (instead of the barrel), nothing else changed'.padEnd(100), JSON.stringify(scc(g2.files, adj).filter((c) => c.length > 1).map((c) => c.length)));
console.log('query-matcher imports from aggregation/index.ts:', 'evaluateExpression only (line 26)');
```

#### `q.mjs` — Wrong-way and entry questions

```js
import { buildGraph } from './graph.mjs';
const g = buildGraph(['src']);
const show = (title, f) => { console.log('## '+title); g.edges.filter(f).forEach(e=>console.log(`  ${e.from.replace('src/','')} -> ${e.to.replace('src/','')} [${e.kind}]`)); };
const api = ['src/collection.ts','src/db.ts','src/client.ts','src/cursor.ts','src/gridfs.ts','src/options.ts','src/size-warning.ts'];
show('into driver-shaped files from anything except driver-shaped files', e=>api.includes(e.to)&&!api.includes(e.from));
show('into options.ts', e=>e.to==='src/options.ts');
show('into types.ts from non-type-only?', e=>e.to==='src/types.ts'&&e.kind!=='type');
show('out of types.ts', e=>e.from==='src/types.ts');
show('out of errors.ts, bson-format.ts, bson-types.ts, document-utils.ts, regex-guard.ts, stage-errors.ts, geo/errors.ts', e=>['src/errors.ts','src/bson-format.ts','src/bson-types.ts','src/document-utils.ts','src/regex-guard.ts','src/aggregation/stage-errors.ts','src/geo/errors.ts'].includes(e.from));
show('into parse-tripwire', e=>e.to==='src/parse-tripwire.ts');
show('into index-manager/query-analyzer/index-keys', e=>['src/index-manager.ts','src/query-analyzer.ts','src/index-keys.ts'].includes(e.to));
show('out of index-manager/query-analyzer/index-keys', e=>['src/index-manager.ts','src/query-analyzer.ts','src/index-keys.ts'].includes(e.from));
show('into gridfs / collection-file / key-state / lock-registry / storage-paths / size-warning / stream-json / mutex', e=>['src/gridfs.ts','src/collection-file.ts','src/key-state.ts','src/lock-registry.ts','src/storage-paths.ts','src/size-warning.ts','src/stream-json.ts','src/mutex.ts'].includes(e.to));
show('out of aggregation/* to outside aggregation', e=>e.from.startsWith('src/aggregation/')&&!e.to.startsWith('src/aggregation/')&&!['src/errors.ts','src/bson-types.ts','src/document-utils.ts','src/bson-format.ts'].includes(e.to));
show('into aggregation/* from outside', e=>e.to.startsWith('src/aggregation/')&&!e.from.startsWith('src/aggregation/'));
show('into update-*', e=>/update-(operators|pipeline)/.test(e.to));
show('out of update-*', e=>/update-(operators|pipeline)/.test(e.from)&&!['src/errors.ts','src/bson-types.ts','src/document-utils.ts','src/bson-format.ts'].includes(e.to));
show('into query-matcher', e=>e.to==='src/query-matcher.ts');
show('into utils', e=>e.to==='src/utils.ts');
show('out of utils', e=>e.from==='src/utils.ts');
// unreachable from index.ts?
const adj=new Map(g.files.map(f=>[f,[]])); g.edges.forEach(e=>adj.get(e.from).push(e.to));
const seen=new Set(['src/index.ts']); const st=['src/index.ts']; while(st.length){const v=st.pop(); for(const w of adj.get(v)) if(!seen.has(w)){seen.add(w);st.push(w);}}
console.log('## not reachable from src/index.ts:', g.files.filter(f=>!seen.has(f)));
```

#### `tests.mjs` — Test reach into src/ (by target)

```js
import { buildGraph } from './graph.mjs';
import path from 'node:path';
const g = buildGraph(['src','test']);
const T = g.edges.filter((e)=>e.from.startsWith('test/')&&e.to.startsWith('src/'));
const files = new Set(g.files.filter(f=>f.startsWith('test/')));
const importers = {}; T.forEach(e=>{(importers[e.to] ||= new Set()).add(e.from)});
console.log('test files', files.size, 'test->src edges', T.length, 'distinct test files importing src', new Set(T.map(e=>e.from)).size);
console.log('by src target (distinct test importers):');
Object.entries(importers).sort((a,b)=>b[1].size-a[1].size).forEach(([f,s])=>console.log('  ',String(s.size).padStart(3),f));
const idx = 'src/index.ts'; 
const viaIdx = new Set(T.filter(e=>e.to===idx).map(e=>e.from));
const harness = g.edges.filter(e=>e.from==='test/test-harness.ts'&&e.to.startsWith('src/')); console.log('harness imports', harness.map(e=>e.to));
// unresolved (e.g. test importing dist or bare)
console.log('unresolved sample', g.unresolved.slice(0,5), g.unresolved.length);
const internal = new Set(T.filter(e=>e.to!==idx).map(e=>e.from)); console.log('test files reaching past index.ts:', internal.size, 'via index.ts:', viaIdx.size);
// by test area dir
const byDir = {}; T.filter(e=>e.to!==idx).forEach(e=>{const d=e.from.split('/').slice(0,3).join('/'); (byDir[d] ||= new Set()).add(e.to)});
Object.entries(byDir).sort((a,b)=>b[1].size-a[1].size).slice(0,30).forEach(([d,s])=>console.log(d.padEnd(34), s.size, [...s].map(x=>x.replace('src/','')).slice(0,8).join(',')));
```

#### `tests2.mjs` — Test reach split: index-only, internals-only, both

```js
// Split of test files that import src/: index.ts only, internals only, both. Usage: node tests2.mjs <repo>
import { buildGraph } from './graph.mjs';
const g = buildGraph(['src', 'test']);
const T = g.edges.filter((e) => e.from.startsWith('test/') && e.to.startsWith('src/'));
const by = new Map(); T.forEach((e) => { const s = by.get(e.from) || { idx: false, internal: new Set() }; if (e.to === 'src/index.ts') s.idx = true; else s.internal.add(e.to); by.set(e.from, s); });
let only = 0, internalOnly = 0, both = 0; const internals = new Set();
for (const [, s] of by) { if (s.idx && !s.internal.size) only++; else if (!s.idx) internalOnly++; else both++; s.internal.forEach((x) => internals.add(x)); }
console.log(JSON.stringify({ testFilesTotal: g.files.filter((f) => f.startsWith('test/')).length, importSrc: by.size, indexOnly: only, internalsOnly: internalOnly, both, distinctInternalFiles: internals.size, internalUnderAggregation: [...internals].filter((x) => x.startsWith('src/aggregation/')).length, unresolved: g.unresolved.length, unparsed: g.unparsed.length }));
```

#### `coupling.mjs` — Change coupling by area pair; defines Guide B again for the git walk

```js
// Change coupling by area pair. Usage: node coupling.mjs <repo> [maxFiles=60] [guide A|B] [scope src|all]
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
const root = process.argv[2]; const MAX = +(process.argv[3] || 60); const guide = process.argv[4] || 'B'; const scope = process.argv[5] || 'src';
const A = JSON.parse(fs.readFileSync(root + '/docs/areas/areas.json', 'utf8'));
const mapA = (f) => { for (const a of A) if (a.paths.some((p) => f === p || f.startsWith(p))) return a.area; return 'unmapped'; };
const B = [
  ['errors', ['src/errors.ts','src/bson-format.ts','src/aggregation/stage-errors.ts','src/geo/errors.ts','src/regex-guard.ts']],
  ['indexes', ['src/index-manager.ts','src/query-analyzer.ts','src/index-keys.ts']],
  ['api', ['src/index.ts','src/client.ts','src/db.ts','src/collection.ts','src/cursor.ts','src/options.ts','src/types.ts','src/size-warning.ts']],
  ['gridfs', ['src/gridfs.ts']],
  ['storage', ['src/collection-file.ts','src/stream-json.ts','src/key-state.ts','src/storage-paths.ts','src/lock-registry.ts','src/mutex.ts']],
  ['query', ['src/query-matcher.ts','src/parse-tripwire.ts']],
  ['update', ['src/update-operators.ts','src/update-pipeline.ts']],
  ['aggregation', ['src/aggregation/']], ['geo', ['src/geo/']], ['schema', ['src/schema/']],
  ['primitives', ['src/utils.ts','src/document-utils.ts','src/bson-types.ts']],
];
const mapB = (f) => { for (const [a, ps] of B) if (ps.some((p) => f === p || f.startsWith(p))) return a; return 'unmapped'; };
const map = guide === 'A' ? mapA : mapB;
const out = execFileSync('git', ['-C', root, 'log', '--no-merges', '--name-only', '--format=@@%H'], { maxBuffer: 1 << 28 }).toString();
const commits = out.split('@@').slice(1).map((b) => { const [h, ...fs_] = b.split('\n'); return { h, files: fs_.filter(Boolean) }; });
let skipped = 0, used = 0, noSrc = 0; const pair = {}, single = {}; let unplaced = 0, placed = 0;
for (const c of commits) {
  if (c.files.length > MAX) { skipped++; continue; }
  const files = scope === 'src' ? c.files.filter((f) => f.startsWith('src/')) : c.files.filter((f) => f.startsWith('src/') || f.startsWith('test/') || f.startsWith('docs/') || !f.includes('/'));
  if (!files.length) { noSrc++; continue; }
  used++;
  const areas = new Set(files.map((f) => { const a = map(f); a === 'unmapped' ? unplaced++ : placed++; return a; }));
  for (const a of areas) single[a] = (single[a] || 0) + 1;
  const arr = [...areas].sort();
  for (let i = 0; i < arr.length; i++) for (let j = i + 1; j < arr.length; j++) { const k = arr[i] + ' + ' + arr[j]; pair[k] = (pair[k] || 0) + 1; }
}
console.log(JSON.stringify({ guide, scope, MAX, totalNonMerge: commits.length, used, skippedOverMax: skipped, noFilesInScope: noSrc, filesPlaced: placed, filesUnplaced: unplaced }));
console.log('area commit counts', JSON.stringify(Object.entries(single).sort((a,b)=>b[1]-a[1])));
Object.entries(pair).sort((a, b) => b[1] - a[1]).slice(0, 80).forEach(([k, v]) => console.log(String(v).padStart(4), k));
```

#### `hist.mjs` — Cycle history by commit

```js
// SCC trend: usage node hist.mjs <repo> <commit>...  (extracts src/ with git archive into a temp dir; borrows repo's typescript)
import { execFileSync } from 'node:child_process';
import fs from 'node:fs'; import path from 'node:path'; import os from 'node:os';
import { createRequire } from 'node:module';
const repo = process.argv[2]; const require = createRequire(path.join(repo, 'package.json')); const ts = require('typescript');
import { scc } from './graph.mjs';
for (const c of process.argv.slice(3)) {
  const files = execFileSync('git', ['-C', repo, 'ls-tree', '-r', '--name-only', c, 'src'], { encoding: 'utf8' }).split('\n').filter((f) => /\.ts$/.test(f));
  const set = new Set(files); const adj = new Map(files.map((f) => [f, []])); let edges = 0;
  for (const f of files) {
    const src = execFileSync('git', ['-C', repo, 'show', `${c}:${f}`], { encoding: 'utf8', maxBuffer: 1 << 26 });
    const sf = ts.createSourceFile(f, src, ts.ScriptTarget.Latest, true);
    sf.forEachChild(function v(n) {
      let spec, type = false;
      if (ts.isImportDeclaration(n) && ts.isStringLiteral(n.moduleSpecifier)) { spec = n.moduleSpecifier.text; const cl = n.importClause; type = !!cl && (cl.isTypeOnly || (!cl.name && cl.namedBindings && ts.isNamedImports(cl.namedBindings) && cl.namedBindings.elements.length > 0 && cl.namedBindings.elements.every((e) => e.isTypeOnly))); }
      else if (ts.isExportDeclaration(n) && n.moduleSpecifier && ts.isStringLiteral(n.moduleSpecifier)) { spec = n.moduleSpecifier.text; type = n.isTypeOnly; }
      if (spec && spec.startsWith('.') && !type) { const b = path.posix.normalize(path.posix.join(path.posix.dirname(f), spec)); const t = [b, b.replace(/\.js$/, '.ts'), b + '.ts', b + '/index.ts'].find((x) => set.has(x)); if (t) { adj.get(f).push(t); edges++; } }
      ts.forEachChild(n, v);
    });
  }
  const comps = scc(files, adj).filter((x) => x.length > 1);
  const date = execFileSync('git', ['-C', repo, 'log', '-1', '--format=%cs %s', c], { encoding: 'utf8' }).trim().slice(0, 70);
  console.log(c.slice(0, 7), date.padEnd(72), `files=${files.length} valueEdges=${edges} SCCs=[${comps.map((x) => x.length).join(',')}] inCycle=${comps.reduce((a, x) => a + x.length, 0)}`);
}
```

#### `window.mjs` — Where work landed since a commit

```js
// Where work landed since a commit. Usage: node window.mjs <repo> <sinceCommit> ; counts src file-changes per area (guide A and B) from non-merge commits, plus files changed (distinct).
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
const root = process.argv[2]; const since = process.argv[3];
const A = JSON.parse(fs.readFileSync(root + '/docs/areas/areas.json', 'utf8'));
const mapA = (f) => { for (const a of A) if (a.paths.some((p) => f === p || f.startsWith(p))) return a.area; return 'unmapped'; };
const B = [
  ['errors', ['src/errors.ts','src/bson-format.ts','src/aggregation/stage-errors.ts','src/geo/errors.ts','src/regex-guard.ts']],
  ['indexes', ['src/index-manager.ts','src/query-analyzer.ts','src/index-keys.ts']],
  ['api', ['src/index.ts','src/client.ts','src/db.ts','src/collection.ts','src/cursor.ts','src/options.ts','src/types.ts','src/size-warning.ts']],
  ['gridfs', ['src/gridfs.ts']],
  ['storage', ['src/collection-file.ts','src/stream-json.ts','src/key-state.ts','src/storage-paths.ts','src/lock-registry.ts','src/mutex.ts']],
  ['query', ['src/query-matcher.ts','src/parse-tripwire.ts']],
  ['update', ['src/update-operators.ts','src/update-pipeline.ts']],
  ['aggregation', ['src/aggregation/']], ['geo', ['src/geo/']], ['schema', ['src/schema/']],
  ['primitives', ['src/utils.ts','src/document-utils.ts','src/bson-types.ts']],
];
const mapB = (f) => { for (const [a, ps] of B) if (ps.some((p) => f === p || f.startsWith(p))) return a; return 'unmapped'; };
const out = execFileSync('git', ['-C', root, 'log', '--no-merges', '--name-only', '--format=@@%h', `${since}..HEAD`, '--', 'src'], { maxBuffer: 1 << 28 }).toString();
const commits = out.split('@@').slice(1).map((b) => b.split('\n').slice(1).filter((f) => f.startsWith('src/')));
const cA = {}, cB = {}; let n = 0; const distinct = new Set();
for (const fl of commits) for (const f of fl) { n++; distinct.add(f); cA[mapA(f)] = (cA[mapA(f)] || 0) + 1; cB[mapB(f)] = (cB[mapB(f)] || 0) + 1; }
console.log(JSON.stringify({ since, commitsTouchingSrc: commits.length, srcFileChanges: n, distinctFiles: distinct.size }));
console.log('A', JSON.stringify(cA)); console.log('B', JSON.stringify(cB));
```

#### `who.mjs` — Commits touching a set of areas

```js
import { execFileSync } from 'node:child_process';
const root=process.argv[2]; const want=process.argv.slice(3);
const B=(f)=>{ if(f.startsWith('src/aggregation/')) return 'aggregation'; if(['src/index-manager.ts','src/query-analyzer.ts','src/index-keys.ts'].includes(f)) return 'indexes'; if(/^src\/update-/.test(f)) return 'update'; if(f.startsWith('src/schema/')) return 'schema'; if(f.startsWith('src/geo/')) return 'geo'; if(f==='src/gridfs.ts') return 'gridfs'; return null; };
const out=execFileSync('git',['-C',root,'log','--no-merges','--name-only','--format=@@%h %s'],{maxBuffer:1<<28}).toString();
for(const b of out.split('@@').slice(1)){ const [h,...fl]=b.split('\n'); const files=fl.filter(f=>f.startsWith('src/')); if(files.length>60) continue; const as=new Set(files.map(B).filter(Boolean)); if(want.every(w=>as.has(w))) console.log(h.slice(0,90), `[${files.length} src files]`); }
```

#### `probe-entry.mjs` — Load-order probe: one fresh process per module

```js
import { spawnSync } from 'node:child_process';
const root = process.argv[2];
const members = process.argv.slice(3);
for (const m of members) {
  const r = spawnSync('node', ['--experimental-strip-types', '--no-warnings', '-e', `import('${root}/${m}').then(()=>console.log('ok')).catch(e=>{console.log('FAIL', e.constructor.name, String(e.message).slice(0,160))})`], { encoding: 'utf8' });
  console.log(m.padEnd(42), (r.stdout + r.stderr).trim().split('\n').slice(-1)[0]);
}
```
