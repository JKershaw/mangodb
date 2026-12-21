# Code Quality Review — 2026-12-21

Task: MAN-55. Review only: no code, config or secrets changed. No version bump, no publish. No follow-up task minted. (The operator note says "fix what this finds"; the recorded decision `decision-f3eaa52b` scopes this task to the report and project findings, so the fixing happens downstream from the findings, not here.)

## Summary

The code is in better shape than its size suggests: `typecheck`, `lint` and the whole suite pass in both modes; `src/` has one lint escape, no `any`, nine bare `throw new Error` sites and a handful of `as unknown as` casts. The small, new, well-factored modules (`stream-json.ts`, `mutex.ts`, `aggregation/operators/*.ts`, `query-analyzer.ts`) are what the rest should look like.

The maintainability cost is concentrated in one pattern: **the same decision implemented twice, where the two copies have already drifted and users can see it.** Four of the findings below were proven against a real `mongod` 8.2.4: two copies of the update path, one helper with query semantics reused for aggregation, two copies of the accumulator semantics, and two copies of the collection-name/file-name mapping. Each is a live wrong answer today, and each exists because a second implementation was written instead of calling the first. The most serious instance is the fifth below, the same pattern at the lock level: GridFS shares one mutex per directory and the collection copy keys it per handle, which loses writes. The rest is size (one 3.2 k-line class, one 535-line method, one ~330-line `createIndex`) and one gate gap.

| # | Severity | Area | Finding |
|---|---|---|---|
| 5 | High, breaks today, data integrity | storage (`src/collection.ts`, `src/db.ts`, `src/gridfs.ts`) | A collection's mutex belongs to the handle, not the file; three code paths build a second handle. Structural cause of open `finding-ce0ac1d6`: revised, not re-filed |
| 1 | High, breaks today | storage (`src/collection.ts`) | `findOneAndUpdate` is a second copy of the update path: it drops `arrayFilters` and the positional `$` operator that `updateOne` honours |
| 2 | High, breaks today | unmapped (`src/aggregation/expression.ts`, `src/document-utils.ts`) | Aggregation field paths through arrays (`$a.b`) use the query-side "first non-undefined" helper, so they return a scalar where MongoDB returns an array |
| 3 | Medium, breaks today | unmapped (`src/aggregation/cursor.ts`) | `$setWindowFields` re-implements the `$group` accumulators in a 535-line method and has already diverged (`$max`/`$min` across types) |
| 4 | Medium, breaks today | storage (`src/db.ts`, `src/collection.ts`) | The collection-name to file-name rule is written in five places; names containing `.json` are listed wrongly and names ending `.indexes` vanish |
| 6 | Medium, larger tidy | unmapped (`src/aggregation/cursor.ts`) / storage (`src/collection.ts`) | Size of move: one 3.2 k-line class, a 535-line method, `Collection` verbs implemented 2–3 times each, and one import cycle holding half of `src/` |
| 7 | Low, gate gap | test-harness (`.github/workflows/ci.yml`) | CI and the pre-commit hook run neither ESLint nor Prettier; `format:check` already fails on 13 test files |
| 8 | Low | unmapped / storage | Dead code and small leaks (list below); nothing breaks |

The numbers are stable identifiers (the project records cite them); the table is in rank order, so finding 5 is listed first. The second-read below moved it there: it was first ranked Medium.

Records: findings 1, 2, 3, 4, 6 and 7 filed `to: project`; finding 5 revises `finding-ce0ac1d6`; the dead `_getBSONTypeOrder` table revises `finding-4802bfc0`, and `finding-27b56e0a` is revised with the full owner list. Finding 8 is report-only (breaks nothing).

## Measured commit and commands

- **Commit measured:** `e91ba4e6f8e8cdc7913690a650c010bea6d931ac` (`main`, "MAN-54: index lookups return a superset; the matcher decides (#62)"), clean tree, Node v25.9.0 locally (CI uses Node 22). Line numbers below are at this commit.
- **Window:** `e99d277..HEAD`, the MAN-53 measurement point: 22 files, +2 435 / −471 (MAN-21 streaming cursors, MAN-54 index lookups, the MAN-53 report). Mapped to `docs/areas/areas.json`: `src/collection.ts`, `src/cursor.ts`, `src/document-utils.ts`, `src/stream-json.ts`, `src/gridfs.ts` → storage; `src/index-manager.ts`, `src/query-analyzer.ts` → indexes; `src/errors.ts` → errors; `test/test-harness.ts` → test-harness. Tests, docs and `src/index.ts` carry the rest.

| Command | Result |
|---|---|
| `npm run typecheck` | exit 0 |
| `npm run lint` | exit 0 (ESLint, `src/` and `test/`) |
| `npm test` (MangoDB mode) | 2 556 tests, 2 555 pass, 0 fail, 1 skipped, ~22 s |
| `MONGODB_URI=mongodb://127.0.0.1:27098 CI=true npm test` (throwaway local `mongod` 8.2.4, the CI pin) | 2 520 tests, 2 520 pass, 0 fail, 0 skipped, ~103 s |
| `npm run format:check` | **fails**: 13 files, all under `test/` (finding 7) |
| `npx tsc --noEmit --noUnusedLocals --noUnusedParameters` (to stdout only, no config change) | 2 hits in `src/`: `client.ts:19`, `document-utils.ts:444` (finding 8) |
| function length / nesting scan, `node fnlen.mjs $(git ls-files 'src/**/*.ts')` (appendix A) | see "Complexity" |
| import-cycle scan, `node cycles.mjs` (appendix B) | one cycle of 15 modules (finding 6) |
| `grep -rnE 'eslint-disable\|@ts-\|TODO\|FIXME\|HACK' src/` | 1 hit: `types.ts:686` |
| `grep -rnE 'as any\|: any\|<any>' src/` | 0 code hits (4 hits are the English word "any" in comments) |
| `grep -rnE 'as unknown as' src/` | 11 sites (see "Convention drift") |
| `grep -rnE 'throw new Error\(' src/` | 9 sites |
| `git check-ignore dist` | `dist` (ignored; built by `prepare`, per `docs/areas/packaging.md`) |
| Differential probes (scripts quoted in each finding) | same operation on MangoDB (`src/index.ts`) and on the throwaway `mongod` 8.2.4 |

Real-MongoDB mode was reachable: `/opt/homebrew/bin/mongod` v8.2.4 (the version CI pins), started on port 27098 with a scratch `--dbpath`. The user's own `mongod` on the default port was not touched.

## Scope audit (what I added to the ticket's list, including the clean results)

| Surface / class | Search | Result |
|---|---|---|
| Complexity, function length and nesting | `fnlen.mjs` (appendix A), plus method-boundary counts in `collection.ts` and `aggregation/cursor.ts` | Longest: `AggregationCursor.applyWindowOperator` 535 lines (`cursor.ts:1853`, 9 parameters, 24 cases); `execBucket` ~180, `execDensify` ~170, `execLookup` ~150, `runStage` 146 (a flat dispatch switch, fine), `execGraphLookup` ~145, `execBucketAuto` ~140, `execFill` ~130, `execMerge` ~130, `execUnwind` 121. `Collection`: `findOneAndUpdate` 153, `findOneAndReplace` 133, `performUpdate` 132, `performReplace` 127, `insertMany` 105, `matchesTextSearch` 100. Deepest nesting: `validateObjectConstraints` / `validateArrayConstraints` (schema, 6), `traverseDocument` (5), `evalSwitch` (5). **Only `applyWindowOperator` and the four `Collection` update/replace verbs are findings** (3, 1, 6). The operator files (`aggregation/operators/*.ts`) are long by count of small functions, not by function: left alone. |
| `IndexManager` (1 322 lines), `QueryMatcher` (1 074), `update-operators.ts` (1 014) | read the largest functions | `query-analyzer.ts` has no function over 60 lines and is the repo's best factored recent code. **`IndexManager.createIndex` is ~330 lines** (`index-manager.ts:627-955`; my length scan missed it because of the generic multi-line signature; found by the second-read): spec validation, collation parsing, geo/text/unique options, build and persist in one method (finding 6). `query-matcher.ts` and `update-operators.ts` are long files of many small functions. Left alone. |
| Duplication, BSON compare / type order | grep owners of `compareValues`, `compareScalarValues`, `compareKeyValues`, `getTypeOrder`, `keyTypeRank`, `_getBSONTypeOrder` | Three live owners (`document-utils.ts:478`, `utils.ts:108/158/302`, `index-manager.ts:68/83`) and one **dead** fourth (`document-utils.ts:444`). Covered by open `27b56e0a`, `4802bfc0`, `34502c3a`, `4e57bcd4`; revised, not re-filed (see "Records"). |
| Duplication, dotted-path traversal | `grep -rn "split('.')" src` (15 sites in 8 files), helper definitions | Five helpers in `document-utils.ts` (`getValuesByPath` :256, `getValueByPath` :312, `setValueByPath` :333, `deleteValueByPath` :368, `getValueAtPath` :402) plus `arrayAlongPath` (`index-manager.ts:256`), `resolvePositionalPaths` (`update-operators.ts:141`) and inline splits in `aggregation/cursor.ts`. Query-side and update-side traversal **should** differ (update must not expand arrays): left alone. The real defect is a reuse, not a copy: finding 2. |
| Duplication, array-vs-scalar matching | read `query-matcher.ts` ↔ `query-analyzer.ts` ↔ `index-manager.ts` | Planner and matcher are now decoupled on purpose (index returns a superset, the matcher decides; `docs/areas/indexes.md` "change the planner and the key order together"). Not accidental: not a finding. Open `42f548a4`/`adf738c7` cover the two "can an index serve this" owners. |
| Duplication, `_id` handling | `idsEqual` (`collection.ts:181`), `(x as unknown as { _id: ObjectId })._id` at `collection.ts:950, 1007, 1665, 1848`, `assertIdUnchangedByUpdate` | One equality helper, four unsafe casts that all say "this has an `_id` now". Same shape as finding 1's upsert block. Part of finding 6; not separately filed. |
| Duplication, clone / serialize | `grep -rnE "cloneValue\(\|cloneDocument\(\|structuredClone"` | One owner (`document-utils.ts:636/668`), 23 call sites, no second implementation. **Clean.** |
| Duplication, ObjectId detection | `instanceof ObjectId` (13), `_bsontype` / `isObjectIdLike` / `isValid` (17) | Open `3662e016` already owns this. Unchanged. |
| Duplication, error construction | `new MongoServerError(` (293 sites), bare literals vs `MONGO_ERROR_CODES` | Open `d2e8ac59`, `5effa04b`. Unchanged. Geo orphan classes checked at HEAD (errors lesson): `GeoIndexRequiredError` has 6 uses outside `geo/errors.ts`, `GeoNearIndexRequiredError` has 3. **Not orphaned**; the lesson's leftover is cleared. |
| Duplication, option parsing across `find`/`findOne`/`distinct`/`count` | read `collection.ts:1085-1250`, `1947-2250` | `findOne` re-implements sort/skip/projection (`collection.ts:1085-1141`) instead of delegating to the cursor, and the three `findOneAnd*` verbs each repeat sort/projection (`:1960`, `:2064`, `:2206`). Concrete drift: `findOne({}, {skip: -1})` returns a document where `find` and the server throw code 2. Part of finding 6. |
| Convention drift, escapes | `eslint-disable\|@ts-\|TODO\|FIXME\|HACK` | One: `types.ts:686` `no-empty-object-type`. **Clean otherwise.** |
| Convention drift, unsafe casts | `as unknown as` | 11 sites: four `_id` casts (above), `index-manager.ts:689` (collation), `aggregation/cursor.ts:255,276` (pipeline stage → record), `db.ts:310`, and three symbol-keyed flags in `stage-errors.ts:73,97,159`. Each is small and local. Left alone; the `_id` ones go away if the verbs share one upsert builder (finding 6). |
| Convention drift, bare `Error` vs typed MongoDB errors | `throw new Error(` | 9 sites. Three are internal ("requires database context": `cursor.ts:1016,1205,2441,2488,3058`) and unreachable through `MangoDb`. Two are user-reachable but only with an invalid `Date` value (`date.ts:49,229`); the server's 16006 for a *string* argument is produced correctly (probed: both servers throw `MongoServerError` 16006). One is user-reachable and wrong: `$merge` into another database throws a bare `Error` (`cursor.ts:2497`; open `be1d06f0` covers cross-database `$out`/`$merge`). One, `collection.ts:1968` "Cannot delete document without _id", is an internal guard. Report only. |
| Mutex and write paths | read every `writeDocuments` caller against `runExclusive`; grep `new MangoCollection` | Every `Collection` write verb takes the mutex (16 `runExclusive` sites cover all 12 `writeDocuments` callers and the index-file writers). **The mutex is per handle** and three sites make a second handle: finding 5. `writeDocuments` and `IndexManager.persist` use temp-file-plus-rename; reads take no lock by design (`collection.ts:318-324`, documented). `db.dropDatabase` (`db.ts:108`) removes the directory without taking any collection mutex: low, part of finding 5. |
| Sync vs async fs | `grep` of `fs` calls | All `node:fs/promises`; no `*Sync` call in `src/`. **Clean.** |
| Atomic-write usage | `collection.ts:401-440`, `index-manager.ts:568-580`, `gridfs.ts:300-312` | Three implementations of "write a temp file, rename over the target, unlink the temp on failure". Each differs in what it streams, so a shared helper would take a callback; with three callers and no divergence yet, CLAUDE.md's "no premature abstractions" argues against it. Left alone, noted so a fourth copy is the trigger. |
| Dead code and unused exports | `tsc --noUnusedLocals`; for each `export` in `src/`, `grep -rw` across `src/` and `test/` | Finding 8 (9 symbols). |
| `src/index.ts` exports vs implementations | read `index.ts` | 17 error classes and the aggregation types are exported; `MangoDb`, `MangoClient`, cursors and GridFS are exported. `types.ts` declares 7 stage interfaces (`AddFieldsStage`, `GroupStage`, `LookupStage`, `OutStage`, `ReplaceRootStage`, `SetStage`, `GeoNearStage`) and 4 spec types that nothing in `src/` or `test/` refers to and `index.ts` does not export: type-only, no runtime cost. Report only. |
| `src/types.ts` (773 lines) vs implementations | spot check against `Collection` signatures | `FindOneAndUpdateOptions` (`types.ts:327-332`) has no `arrayFilters`, which matches the implementation but not the driver: part of finding 1. |
| Import cycles | `cycles.mjs` (appendix B) | One strongly connected component of 15 modules: finding 6. |
| `db.ts`, `client.ts` | read | `client.ts:19` `connected` is assigned (`:49`, `:63`) and never read. `db.ts` has the file-name rule (finding 4) and the `getCollection` that builds a second handle (finding 5). `listCollections` is otherwise small and clear. |
| `mutex.ts`, `stream-json.ts` | read | Reference quality, as the ticket said. `readJsonArray` (`stream-json.ts:186`) still has no caller in `src/` (open `314c976e`). |
| `src/schema/`, `src/geo/` | read the longest functions, error use | `validateObjectConstraints` / `validateArrayConstraints` nest 6 deep but are flat keyword checks; `geometriesIntersect` is 106 lines of per-geometry-type cases. No finding. `schema/validator.ts` imports `query-matcher.ts` and is imported by it (the cycle). |
| `aggregation/{partition,traverse,gap-fill,helpers,accumulators}.ts` | read | Small and clean. `accumulators.ts` is the owner finding 3 says the window code should call. |
| `test/test-harness.ts` (418 lines), `test/fuzz/` | read, grep | Harness code is clear; `fuzz-harness.ts` (564 lines) has its own comparator, covered by open `42432295`. Unformatted files in `test/`: finding 7. |
| `.github/workflows/ci.yml`, `.husky/`, `eslint.config.js`, `tsconfig*.json` | read | `ci.yml`: five jobs (test-mangodb with coverage gate, test-mongodb, typecheck, type-tests, fuzz). **No lint or format step.** `.husky/pre-commit` runs `npm run precommit` = `typecheck` only. `eslint.config.js` sets `no-explicit-any` to `warn`; `src/` has no `any`, so it could be `error` at no cost. `tsconfig.json` does not set `noUnusedLocals`; the underscore-prefix escape in ESLint (`varsIgnorePattern: '^_'`) is how `_getBSONTypeOrder` stayed. See finding 7. |
| `dist/` vs `src/` | `git check-ignore dist` | Ignored, built by `prepare`. Not a finding. |
| Inline markers | `TODO\|FIXME\|HACK` | None in `src/`. Clean. |
| Comment drift | read | `document-utils.ts:427-441`: the JSDoc for `compareValues` sits above `_getBSONTypeOrder`, so the public function at `:478` has no documentation and the private dead one has two. Cosmetic; folded into finding 8. |

Lessons from `docs/areas/*.md` that bear on this report: `storage.md` "one parser for collection files" (honoured: `readDocuments` now drains `streamDocuments`) and "older spots still use `instanceof ObjectId`" (open `3662e016`); `errors.md` "an orphan class reads as the owner of its message" (checked at HEAD, geo classes are used) and "several formatters … still need merging" (open `5effa04b`); `indexes.md` "change the planner and the key order together" (treated as deliberate, not reported); `test-harness.md` "CI's MongoDB image must be pinned" (honoured in `ci.yml`).

## Findings

Every probe ran on `e91ba4e` against `src/index.ts` and against `mongod` 8.2.4 on a scratch directory. Source lines are at that commit.

### 1. `findOneAndUpdate` is a second copy of the update path and has drifted — High, breaks today (area: storage)

**What breaks.** `updateOne`/`updateMany` go through `performUpdate` (`collection.ts:1593`), which validates with `options.arrayFilters` (`:1600`), builds a `PositionalContext` with the matched array index (`:1627-1632`) and threads it into `applyUpdateOperators`. `findOneAndUpdate` (`:2157`) re-implements the same read–match–apply–check-uniqueness–write sequence and calls `validateUpdateDocument(update)` (`:2162`) and `applyUpdateOperators(doc, update)` (`:2183`, `:2215`) with no context. `FindOneAndUpdateOptions` (`types.ts:327-332`) has no `arrayFilters`. Result, same three documents `a: [1, 5, 9]` on both servers:

| Call | MangoDB | MongoDB 8.2.4 |
|---|---|---|
| `findOneAndUpdate({_id:1}, {$set:{'a.$[x]':0}}, {arrayFilters:[{x:{$gt:4}}]})` | throws 2 "No array filter found for identifier 'x'" | `[1,0,0]` |
| `updateOne` with the same arguments | `[1,0,0]` | `[1,0,0]` |
| `findOneAndUpdate({_id:3, a:5}, {$set:{'a.$':0}})` | throws 2 "The positional operator did not find the match needed from the query" | `[1,0,9]` |

The first line is also the sharpest proof that the two copies diverged: the same update document works through one verb and fails through its sibling.

**Maintainability cost.** Any future change to update semantics (a new operator context, `$[]` handling, the pipeline-update gap in open `1d9d7d93`, `upsert` rules) has to be made in `performUpdate`, `findOneAndUpdate`, and the replace twins (`performReplace` `:1820`, `findOneAndReplace` `:2024`), each ~130 lines, and the copies already show the one that gets forgotten. The upsert block (`createDocumentFromFilter` + `$setOnInsert` loop + `applyUpdateOperators` + `_id` assignment) is word-for-word the same at `:1650-1666` and `:2172-2184`, and differs only by the missing context on one side.

**Suggested direction.** Not an abstraction for its own sake: extract the one decision the two share, "build the document an upsert inserts" (≈15 lines), and make `findOneAndUpdate` pass `arrayFilters` and the matched array index like `performUpdate` does. Then widen `FindOneAndUpdateOptions`. Dual-target test: the three rows above.

### 2. Aggregation field paths use the query-side flattening helper — High, breaks today (area: unmapped, `src/aggregation/expression.ts` / `src/document-utils.ts`)

**What breaks.** Every `"$a.b"` field path in an aggregation expression is resolved by `getValueByPath` (`expression.ts:31`, `:40`, imported from `utils.ts`, re-exported from `document-utils.ts:312`). That helper is the *query* resolver: it calls `getValuesByPath` and returns the first non-undefined value (`document-utils.ts:312-315`). In an aggregation expression, a path through an array of sub-documents returns the array of values. Same two documents on both servers (`{_id:1, a:[{b:1},{b:2}]}`, `{_id:2, a:[{b:5},{b:3}]}`):

| Stage | MangoDB | MongoDB 8.2.4 |
|---|---|---|
| `{ $project: { x: '$a.b' } }` | `x: 1`, `x: 5` | `x: [1,2]`, `x: [5,3]` |
| `{ $group: { _id: '$a.b' } }` (sorted) | `_id: 1`, `_id: 5` | `_id: [1,2]`, `_id: [5,3]` |

(Sorting by `a.b` agreed in this probe, but only because the first element happens to be the smaller one. `Collection.sortDocuments` and `partition.ts` use the same helper for sort and partition keys, where the server's rules differ; I did not build a counter-example.)

**Maintainability cost.** One helper serves three different semantics (query match, sort/partition key, expression value) and thirty call sites in `aggregation/cursor.ts` plus `collection.ts`, `cursor.ts`, `partition.ts`, `expression.ts`, `index-manager.ts`. Any behaviour change to it is a change to all of them, and the name does not say which one a caller gets. This is the "leaky abstraction" the review looks for: a helper written for `find` that gradually became the default.

**Suggested direction.** Do not unify the helpers; give expression evaluation its own resolver (array in, array out, `undefined` elements dropped as the server does) and leave `getValueByPath` for the sort/partition callers that really want one value. Keep `getValueAtPath` (update side). Dual-target test: the table above.

### 3. `$setWindowFields` forks the `$group` accumulators — Medium, breaks today (area: unmapped, `src/aggregation/cursor.ts`)

**What breaks.** `applyWindowOperator` (`cursor.ts:1853-2390`, 535 lines, 9 parameters, 24 `case` branches) re-implements `$sum`, `$avg`, `$min`, `$max`, `$push`, `$addToSet`, `$stdDevPop`, `$stdDevSamp` inline (`:2026`, `:2038`, `:2052`, `:2078`, `:2121`, `:2131`, `:2344`, `:2364`), while `$group` calls `createAccumulator` (`accumulators.ts:283`). The window `$min`/`$max` only compare values of the same JS `typeof` (`:2062`), so BSON ordering across types is lost. Three documents with `m: 1`, `m: 'x'`, `m: true` and a whole-collection window:

| | MangoDB | MongoDB 8.2.4 |
|---|---|---|
| `$group: {_id: null, r: {$max: '$m'}}` | `true` | `true` |
| `$setWindowFields … {$max: '$m'}` over `documents: ['unbounded','unbounded']` | `1` | `true` |

`$group` is right and the window copy is wrong.

**Maintainability cost.** The stage is the biggest single function in the repo and the one where a fix to `$group` accumulators (Decimal128, `Long`, null handling) will not reach the window operators. Windows also recompute each frame from scratch (`windowDocs` loop per document), which is the performance review's remit, not this one.

**Suggested direction.** For the eight accumulator-shaped operators, build an `Accumulator` per frame via `createAccumulator` and feed it the frame's values; keep `$rank`, `$denseRank`, `$shift`, `$derivative`, `$integral`, `$expMovingAvg`, `$covariance*`, `$locf`, `$linearFill` (the genuinely window-only operators) in their own small functions, one per operator, dispatched from a table. Dual-target test: the `$max`/`$min` mixed-type table, plus `$sum`/`$avg`/`$stdDev*` over a frame.

### 4. Collection name ↔ file name is written in five places — Medium, breaks today (area: storage)

**What breaks.** The mapping lives in `MangoCollection`'s constructor (`collection.ts:266-267`), `exists()` (`:285`, rebuilds the index path with a regex), `stats()` (`:2577`, `filePath.split('/').pop()?.replace('.json','')`), `rename()` (`:2632-2633`), and twice in `db.ts` (`listCollections` `:145-146`, `stats` `:197`, `:206`). The readers invert the rule with `endsWith('.json')`, `endsWith('.indexes.json')` and `replace('.json', '')`, which only works for names that do not contain either suffix. MongoDB allows both (`a.json.b`, `x.indexes` are valid names).

```js
const db = c.db('d');
for (const n of ['a.json.b', 'x.indexes', 'plain']) await db.collection(n).insertOne({ _id: 1 });
(await db.listCollections().toArray()).map((x) => x.name);   // ["a.b.json", "plain"]   expected a.json.b, plain, x.indexes
(await db.stats()).collections;                              // 2 (expected 3); x.indexes counted as an index file
```

**Maintainability cost.** A change to the on-disk layout (a different extension, a subdirectory per collection, escaping of unusual names) means five edits, and the readers are the ones that can silently lose data from view. `drop()` and `rename()` build their paths from the name (the forward rule), which I did not probe; the readers are the part shown wrong, which is the dangerous direction (a collection that exists but is invisible).

**Suggested direction.** One small module (two functions, `fileFor(name)` / `nameFor(file)`, the second returning `null` for index files) used by `collection.ts` and `db.ts`; the latter checks for the longer suffix first. Dual-target test: the snippet above.

### 5. The mutex belongs to the handle, not the file — High, breaks today, data integrity (area: storage) — revises open `finding-ce0ac1d6`

`Mutex` is a field of `MangoCollection` (`collection.ts:248`). `db.collection(name)` caches one handle per name (`db.ts:92`), but three code paths build another one for the same files: `db.aggregate`'s `getCollection` (`db.ts:270`), `Collection.aggregate`'s `getCollection` (`collection.ts:1348`), and `rename()`'s return value (`collection.ts:2673`). Open `finding-ce0ac1d6` has the visible consequence for `$merge`/`$out` (lost updates, 19 of 40 increments in its probe). This review adds the cause and the second and third site: `rename()` returns a new handle for the target file, and a later `db.collection(newName)` builds another, so the two can hold different mutexes over one file (I did not race them). GridFS already has the right shape: `bucketLocks` is a module-level `Map<dir, Mutex>` shared by every `GridFSBucket` instance (`gridfs.ts:80-90`).

**Reproduced by the second-read, wider than the open record says** (`$merge` of 30 documents racing 20 `insertOne` on the cached handle; plain inserts on one handle are fine): 37 of 50 documents kept on my re-run, 38 of 50 on the reader's. So the loss is not limited to `updateOne`. `$out` is `deleteMany({})` then `insertMany` on the second handle, two separate lock acquisitions (`cursor.ts:2444-2449`), so a reader can also see the collection empty mid-`$out` (not probed).

**Maintainability cost.** The invariant "every write to a file holds that file's lock" cannot be read off the code, because a new `new MangoCollection(...)` silently opts out of it. `db.dropDatabase` (`db.ts:108`) also removes the directory without taking any collection's lock.

**Suggested direction.** Key the mutex by the data-file path in a module-level map, as GridFS does, and let all three constructor sites keep calling `new MangoCollection`. That fixes the cause for any future constructor site too. The test is the one already specified in `ce0ac1d6`.

### 6. Larger tidy: size of move — Medium (areas: unmapped `src/aggregation/cursor.ts`, storage `src/collection.ts`)

Not breaking anything on its own; the four findings above are the proof that these two files are where the next bug lands.

- **`src/aggregation/cursor.ts` is one 3 167-line class** with 27 `exec*` stage handlers, a 146-line dispatch switch and the 535-line window method. 25 commits touched it. The sibling operator files show the house style that would fit (`aggregation/operators/*.ts`: one exported function per operator, a registry in `index.ts`). *A move of roughly one file per stage family* (window, bucket, lookup/graphLookup, merge/out, geo, densify/fill), mechanical, no behaviour change.
- **`Collection` implements each verb two or three times.** `performUpdate` / `findOneAndUpdate`, `performReplace` / `findOneAndReplace`, `deleteOne` / `findOneAndDelete`, and `find` / `findOne` (`:1085-1141`, which re-implements sort/skip/projection and so does not reject `skip: -1`: `findOne({}, {skip:-1})` returns a document where `find` and MongoDB throw code 2). Finding 1 is the update pair. *A move of one shared "match, apply, check uniqueness, write" core per verb family.* The four `as unknown as { _id: ObjectId }` casts (`:950, 1007, 1665, 1848`) disappear with it.
- **One import cycle holds 15 modules**, from `utils.ts` ↔ `query-matcher.ts` outward (`query-matcher` imports `aggregation/index` for `$expr`, `geo/index` and `schema/index`; `schema/validator` and `utils` import `query-matcher`; `aggregation/*` imports `utils`). ES modules tolerate this for function declarations, but a top-level `const` evaluated during load (for example the `operators` registry) is order-sensitive: which module is the entry decides whether it sees `undefined`. I found no load-order failure today; the cost is that the next top-level initializer added on a cycle member can break one entry point and not another. `utils.ts` is the hub (projection, sort comparators, server-format helpers, planner messages in 756 lines) and the cheapest cut: `applyElemMatchProjection` (`utils.ts:435`) is the only function in it that needs `matchesFilter`, so moving the projection code out removes the `utils` → `query-matcher` edge.

- **Also found by the second-read, and checked:** `IndexManager.createIndex` (above, the largest function in the window); `getDocIdString` is copied verbatim in `collection.ts:463` and `index-manager.ts:350` (both fall back to `String(id)`, so ids that stringify alike share a key; with MAN-54 the matcher decides, so this costs index precision, not correctness); `TEXT_SCORE_KEY` is declared separately in `cursor.ts:23` and `collection.ts:689`, tied together only by `Symbol.for('mangodb.textScore')`; and `MangoCursor` carries two implementations of skip/limit/projection, `materialize()` (`cursor.ts:383`) and the streaming path (`skipLeft`, `canStream`, `open`), kept deliberately with the first as the "always correct" fallback, so their agreement is a standing test obligation.

CLAUDE.md prefers simple over abstract; none of this is an abstraction proposal. Each item removes a *second copy*, which is the opposite.

### 7. CI and the pre-commit hook enforce neither ESLint nor Prettier — Low, gate gap (area: test-harness)

CLAUDE.md says "Prettier enforced". `.github/workflows/ci.yml` has no `lint` or `format:check` step, and `.husky/pre-commit` runs `npm run precommit`, which is `typecheck` only (`package.json`). `npm run format:check` fails today on 13 files, all in `test/` (the fuzz arbitraries and tests, `test-harness.ts`, `mutex.test.ts`, `basic.test.ts`, `return-structure.test.ts`, `utilization.test.ts`, `comparison.test.ts`, `jsonschema.test.ts`). `npm run lint` passes, so the ESLint rules are respected by habit, not by a gate.

**Maintainability cost.** A gate nobody runs does not stop the drift it describes: the 13 files are the evidence. Fixing it is also the cheapest item in this report.

**Suggested direction.** Add `lint` and `format:check` to the `typecheck` job (or one `quality` job), run `npm run format` once as a separate formatting-only commit so the diff is reviewable, and consider `noUnusedLocals` in `tsconfig.json` so finding 8's `_`-prefix escape stops hiding dead code. No mass reformatting of `src/` is needed: it is already clean.

### 8. Dead code and small leaks — Low, report only (nothing breaks)

| Where | What |
|---|---|
| `document-utils.ts:444` `_getBSONTypeOrder` | Unused, a third BSON type-order table with ranks that differ from the live ones. Its `_` prefix is what keeps ESLint quiet; `tsc --noUnusedLocals` flags it. Its JSDoc block is also the one that belongs to `compareValues` (`:427-441`), which has none |
| `client.ts:19` `connected` | Written at `:49` and `:63`, never read |
| `aggregation/date-utils.ts:137` `normalizeTimeUnit` | No reference anywhere |
| `aggregation/system-vars.ts:63` `mergeVars` | No reference anywhere |
| `stream-json.ts:186` `readJsonArray` | No caller in `src/`; one test uses it (open `314c976e`) |
| `types.ts` | 7 pipeline-stage interfaces (`AddFieldsStage`, `GroupStage`, `LookupStage`, `OutStage`, `ReplaceRootStage`, `SetStage`, `GeoNearStage`) and `FilterValue`, `GeoWithinSpec`, `GeoIntersectsSpec`, `GeoNearQuerySpec` referenced by nothing |
| `collection.ts:285` | Rebuilds `indexFilePath` with a regex although the field exists (`:267`) |
| `collection.ts:2577` | Collection name from `filePath.split('/').pop()` although `this.name` exists (also not portable to `\` paths) |
| `aggregation/operators/date.ts:49,229`, `cursor.ts:2497` | Bare `Error` where the rest of the file throws typed server errors (see scope audit) |

`finding-4802bfc0` says the type-order table in `document-utils.ts` "was taught `binData`" while the one in `utils.ts` was not. The table it names is `_getBSONTypeOrder`, which is **dead**: the live comparison there is `compareValues`. The real divergence is `utils.getTypeOrder` against `index-manager.keyTypeRank`, which `27b56e0a` already names. Both are revised.

## What is clean (so the next review does not re-derive it)

- The MAN-21 streaming code (`cursor.ts`, `stream-json.ts`, `Collection.streamDocuments`) and the MAN-54 rewrite (`query-analyzer.ts` 262 lines, `index-manager.ts`): no function over 60 lines, documented invariants ("a scan is always a correct answer"), one parser for collection files. The cost named in open `42f548a4`/`adf738c7`/`78dcff74` (two owners of "can an index serve this", staleness split over two areas) is real but small and already on the backlog.
- Mutex use on `Collection` write verbs: complete (finding 5 is about *which* mutex, not missing locks).
- No sync fs, no `any`, one lint escape, no TODO markers, a single clone/serialize owner.
- `dist/` is ignored and built.
- Error parity (MAN-13): the one structural leftover is the numeric-literal codes (`d2e8ac59`).

## Records filed and changed

Source for each: "Code Quality Review, 2026-12-21".

Filed as `finding`, `to: project`:

| Finding | Record | Kind |
|---|---|---|
| 1 `findOneAndUpdate` drops `arrayFilters` / positional `$` | `finding-5c4490e9` | breaks |
| 2 aggregation field paths through arrays | `finding-7430899f` | breaks |
| 3 window accumulators fork `$group` | `finding-259570fe` | breaks |
| 4 collection name ↔ file name | `finding-98daad2a` | breaks |
| 6 larger tidy (size of move) | `finding-ddbeaffb` | larger tidy |
| 7 CI/hook do not run lint or format | `finding-c45c58ff` | gate gap |

Revised (backlog-first; not re-filed):

- `finding-ce0ac1d6` (`$merge`/`$out` lost updates): added the structural cause (mutex per handle, three constructor sites, the GridFS shared-lock pattern) and the current line numbers. This is finding 5.
- `finding-4802bfc0` (binData in the type-order tables): the `document-utils.ts` table it names is dead code; the live divergence is `utils` versus `index-manager`.
- `finding-27b56e0a` (second BSON type-order table): added the full owner list and the window `$min`/`$max` rule.

Linked, as "the structure that makes this likely", and otherwise left as filed (all still true at `e91ba4e`): `finding-42f548a4`, `finding-adf738c7`, `finding-78dcff74` (the two owners of "can an index serve this" and the staleness split), `finding-3662e016` (ObjectId checks), `finding-5effa04b` (BSON formatters), `finding-d2e8ac59` (error-code spelling), `finding-9964603e` (GridFS `_commit` uniqueness), `finding-314c976e` (`readJsonArray`), `finding-be1d06f0` (cross-database `$out`/`$merge`; the bare `Error` at `cursor.ts:2497` is its symptom). The correctness bugs `01e4b1b2`, `10581eda`, `4213f1f3`, `4e57bcd4`, `dccad6b0`, `beb950ce`, `1d9d7d93`, `bd717f3e`, `96277419` belong to the test review. Not ended: none of the 38 open records was made untrue by the window.

Nothing is addressed to a person: no live secret, no finding about the person's own systems. Finding 8 and the "clean" results are report-only (they break nothing).

## Adversarial Second-Read

**Tier used: Tier 2.** A fresh-context sub-agent (no `fork`) with no memory of the report-writing turn. It was given the repo path, the window (`e99d277..HEAD`), CLAUDE.md as its convention source and a real `mongod` 8.2.4 to compare against, and was told not to read `docs/reports/` or `docs/areas/`. It answered cold; it was not shown the report or its ranking.

**Question:** "What is the largest item in this code window that a maintainability review would be most likely to have missed or misfiled?"

**Reader's full answer (condensed only where it quoted source):**

*Top answer: write serialization is scoped per `MangoCollection` instance, and several in-process paths create fresh instances, so the collection write lock is not a collection-level guarantee.* Evidence: `collection.ts:248` (`private readonly mutex = new Mutex()`), 13 `runExclusive` sites on it; fresh instances at `collection.ts:1348` (`$lookup`/`$merge`/`$out` `getCollection`), `db.ts:270` (database-level `aggregate`) and `collection.ts:2673` (`rename`'s return value); `MangoDb.collection()` caches its instance (`db.ts:91-93`), so a `$merge`/`$out` into `x` and `db.collection('x')` hold different locks; `$out` is `deleteMany({})` then `insertMany` (`cursor.ts:2444-2449`), `$merge` is `findOne` then `replaceOne`/`insertOne` (`:2502-2568`); `gridfs.ts:80-92` (`bucketLocks`, `lockFor(dir)`) is a process-wide per-path mutex for the same problem, so the decision is made two ways and the newer one is correct. Probe: 40 concurrent `insertOne` on one cached instance kept 40/40; a 30-doc `$merge` plus 20 concurrent `insertOne` on the cached collection kept 38/50 (12 lost silently); two `MangoClient`s on one directory kept 20/40 (the documented multi-process caveat). Suggested fix: a module-level `Map<filePath, Mutex>`, and ideally a shared `IndexManager`.

*Runners-up:* (1) two copies of "find" semantics in `cursor.ts` (`materialize()` against the streaming `pull`/`canStream`/`open`), `findOne`/`find`/`countDocuments` each repeating the `$text` check, index lookup and `filterWithTextSupport`, `sortDocuments` against the cursor's inline comparator, the scan-versus-index decision made twice (`streamIfScan`, `tryIndexLookup`), and `TEXT_SCORE_KEY` declared twice; (2) `getDocIdString` copied verbatim at `collection.ts:463` and `index-manager.ts:350` (`String(id)` fallback); (3) `IndexManager.createIndex` is about 300 lines (`index-manager.ts:627-935`), the largest function in the window, and the write verbs repeat a `readDocuments`/`filter`/`writeDocuments` skeleton six or more times.

*Judged clean by the reader:* `mutex.ts`; `fileStamp`/`storageStamp` and the stamp-before/after read; `writeDocuments` (temp file plus rename, cleanup in `finally`); `streamDocuments`; `MangoCursor` lifecycle; `gridfs.ts` locking.

**Outcome: disagree. Differed: yes.** The reader's top item, the per-handle mutex, was in the report but ranked fifth and rated Medium (as an addendum to an open record), while the report's own top-ranked finding was `findOneAndUpdate` (finding 1). **Disposition: fixed in place.**

What I did with it:

- Re-ran the reader's probe myself: 37 of 50 documents kept (38 for the reader), and two clients on one directory kept 21 of 40. Confirmed. The loss includes plain `insertOne`, wider than the open record says, so finding 5 is now rated **High** and listed first (numbers stay stable because the project records cite them). The `ce0ac1d6` record is revised again with the wider probe.
- Checked the three runners-up against source. `createIndex` is ~330 lines: my length scan had missed it (generic multi-line signature), and my scope-audit row claiming no long function in `index-manager.ts` was **wrong**; corrected. `getDocIdString` and `TEXT_SCORE_KEY` duplicates confirmed. `MangoCursor`'s two paths exist and are deliberate. All added to finding 6 and its record.
- Not adopted: nothing the reader said was rejected. I did not probe the "empty mid-`$out`" window or the `String(id)` key collision, and the report says so.


## Appendix A: function length scan

`fnlen.mjs` (not committed; run from outside the repo). It reads each file, tracks brace depth with strings and `//` comments stripped, opens a function at a declaration line (`function`, method, or arrow assigned to `const`/`let`) and closes it when depth returns to its opening depth. Methods with multi-line parameter lists are missed by the declaration regex, so `Collection` and `AggregationCursor` method lengths were taken from `grep -nE '^  (async |private )*…\(' file | awk` (distance between declarations), which includes the following JSDoc; read them as "up to".

## Appendix B: import-cycle scan

```js
import fs from 'node:fs'; import path from 'node:path'; import { execSync } from 'node:child_process';
const files = execSync("git ls-files 'src/*.ts' 'src/**/*.ts'").toString().trim().split('\n');
const g = new Map();
for (const f of files) {
  const src = fs.readFileSync(f, 'utf8');
  const deps = [...src.matchAll(/^(?:import|export)\s+(?!type\b)[^;]*?from\s+'(\.[^']+)'/gms)]
    .map((m) => path.normalize(path.join(path.dirname(f), m[1])));
  g.set(f, deps.filter((d) => files.includes(d)));
}
let idx = 0; const st = [], on = new Set(), ix = new Map(), low = new Map(), sccs = [];
const visit = (v) => { ix.set(v, idx); low.set(v, idx); idx++; st.push(v); on.add(v);
  for (const w of g.get(v) ?? []) { if (!ix.has(w)) { visit(w); low.set(v, Math.min(low.get(v), low.get(w))); }
    else if (on.has(w)) low.set(v, Math.min(low.get(v), ix.get(w))); }
  if (low.get(v) === ix.get(v)) { const c = []; let w; do { w = st.pop(); on.delete(w); c.push(w); } while (w !== v); if (c.length > 1) sccs.push(c); } };
for (const f of files) if (!ix.has(f)) visit(f);
console.log(sccs.map((c) => c.join(' <-> ')).join('\n') || 'no value-import cycles');
```
