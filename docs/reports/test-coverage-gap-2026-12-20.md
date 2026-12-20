# Test Coverage Gap Review (coverage + reliability) — 2026-12-20

Task: MAN-53. Review only: no code, config or secrets changed. No version bump, no publish.

**Location note.** The repo had no report convention (`docs/` held guides and `docs/areas/` only, no `docs/reports/`, no earlier Test Coverage Gap report in `docs/`, branches, PRs or project records). This review chose `docs/reports/test-coverage-gap-<date>.md` as the place. Later runs can build on it.

## Summary

The suite is large and mostly healthy: 2446 tests, 94.7 % lines, and it passes in both modes (MangoDB and real MongoDB 8.2.4). But the headline numbers hide two things, and both were found by running the same operation on MangoDB and on a real server rather than by reading percentages.

1. **Eight places where MangoDB silently returns the wrong answer and no test notices.** Four return wrong rows or lose data (index lookups, comparison operators on arrays, `$merge`/`$out` lost updates, `$densify` dropping documents) and one is a silent no-op (pipeline-style updates). Each is a defect the tests would catch if they asserted a real outcome against a case the current tests do not use (an ObjectId index, a mixed-type range, an array field, an off-grid document, a concurrent writer).
2. **The fuzz job, the suite's only random MangoDB-vs-MongoDB comparison, is weaker than it looks.** Its comparator ignores `_id` at every depth and key order, and in the coverage job (no `MONGODB_URI`) its 26 comparison tests pass without comparing anything.

Ranked findings (details below):

| # | Severity | Area | Finding |
|---|---|---|---|
| 1 | High, breaks today | indexes | Secondary-index lookups return wrong rows: equality on an ObjectId field finds nothing; a range on a mixed-type field returns other BSON types |
| 2 | High, breaks today | unmapped (`src/query-matcher.ts`) | `$gt`/`$gte`/`$lt`/`$lte` and ranges on an array field give wrong rows even on a plain scan; no test compares them on arrays |
| 3 | High, breaks today, data integrity | storage | `$merge`/`$out` write through a fresh collection handle with its own mutex: concurrent updates are lost |
| 4 | High, breaks today | unmapped (`src/aggregation`) | `$densify` drops every document that is not on the step grid |
| 5 | High, breaks today | storage | A pipeline-style update (`updateMany(filter, [ {$set…} ])`) silently does nothing; its only test is skipped in MangoDB mode |
| 6 | Medium, reliability | test-harness / unmapped (`test/fuzz`) | Fuzz comparator cannot see wrong `$group` keys or `_id`, and dual-target fuzz tests pass vacuously without `MONGODB_URI` |
| 7 | Medium, breaks today | unmapped (`src/aggregation/operators/date.ts`) | `$dateDiff` counts elapsed time, not unit boundaries; a literal `Date` is rejected as a `$dateAdd`/`$dateDiff` argument |
| 8 | Medium, breaks today | unmapped (`src/geo`) | `$near`/`$nearSphere` ignore stored LineString/Polygon documents |
| 9 | Low, breaks today | storage | Positional `$` update cannot match a `null` array element |
| 10 | Low, reliability | test-harness | CI never runs without a push, so server or driver drift (the mongo 8.3 incident) surfaces only on the next PR |

Ended as stale: `finding-c32e5560` (insertOne `_id` uniqueness; HEAD enforces it).

## Measured commit and commands

- **Commit measured:** `e99d2777ada85cde82f48796ebe2000697e185cc` (`main`, "MAN-13: match MongoDB error names, codes and messages exactly (#58)"), clean tree, Node v25.9.0 locally (CI uses Node 22).
- **Baseline for "what changed":** `7ac19e0` (0.2.0, the last tagged release). There is no earlier report, so the release is the last meaningful baseline I can name. Window `7ac19e0..e99d277`: 54 files, +11 504 / −2 531 lines (MAN-46 GridFS landed before the 0.2.0 tag; MAN-51 index staleness and MAN-13 error parity landed after it).

| Command | Result |
|---|---|
| `node --experimental-strip-types --test --experimental-test-coverage 'test/**/*.test.ts'` | 2446 tests, 2445 pass, 0 fail, 1 skipped, ~18 s. Lines 94.72 %, branches 90.42 %, functions 93.15 % |
| `MONGODB_URI=mongodb://127.0.0.1:27099 CI=true node --experimental-strip-types --test 'test/**/*.test.ts'` (local `mongod` 8.2.4, the version CI pins) | 2433 tests, 2433 pass, 0 fail, 0 skipped, ~200 s |
| `gh run list --limit 300 --json …`, `gh run view 49751751384 --log-failed` | 20 runs (all the repo has), see "CI history" |
| Differential probes (scripts quoted in each finding): same operation on MangoDB and on the local `mongod` 8.2.4 | the findings below |
| `tsc -p tsconfig.build.json --outDir <tmp>` then `import('./index.js')` | built ESM imports (25 exports) |

The 1 skipped test in MangoDB mode is `should support pipeline update with $cond` (`test/integration/composition/cross-category.test.ts:189`); see finding 5. Both runs pass, so the "diff failure names between modes" substitute is empty: no test fails in either mode on this commit.

## Reachability

- **Real-MongoDB mode: reachable locally.** `.env.mongodb` is absent (it is not committed), but `/opt/homebrew/bin/mongod` v8.2.4 is installed, which is exactly the CI pin (`mongo:8.2`). I started it on a throwaway port and ran the whole suite against it. Docker is not usable (permission denied).
- **CI history: reachable** (`gh` authenticated), but thin: the Actions history holds 20 runs, from 2026-07-27 to 2026-12-20. 19 succeeded, 1 failed.

## CI history (evidence about the suite's trustworthiness only)

- 20 runs; 2 have `attempt = 2`. One re-run failed again (run `49751751384`, `feat/man-46-gridfs-bucket`, 2026-12-16): job `Test MongoDB Mode` failed on `should throw for non-existent index` ("Missing expected rejection.") because the `mongo:8` tag had moved to 8.3, which no longer errors on `dropIndex` of a missing index. That is deterministic server drift, not a flaky spec: no code changed, and the other four jobs passed. It was fixed by pinning `mongo:8.2` (PR #57; open `finding-81075d20` tracks the decision). The other re-run (`49782717587`) passed.
- No spec in the 20 runs passed and failed on the same commit, so there is no evidence of a flaky spec. With only 20 runs that is weak evidence, not proof.
- `test-mangodb` and `test-mongodb` never disagreed except for that 8.3 incident.
- The fuzz job has never failed in CI. The only recorded fuzz failure (seed 1287086865, `finding-34502c3a`, UTF-16 versus UTF-8 string order) was found locally, not in CI.

## Scope audit (what I added to the ticket's list)

| Surface | Result |
|---|---|
| `src/` files absent from the coverage table | None. All 48 `src/**/*.ts` files appear; the lowest are below. Modules the unit run never loads (the `mongodb`-driver comparison, GridFS drivers) are reached through the integration run. |
| Lowest-covered files | `src/geo/calculations.ts` 59.3 / 51.3 / 43.3 (lines / branches / functions), `src/geo/geometry.ts` 66.3 / 53.9 / 50.0, `src/schema/validator.ts` 77.1 lines, `src/aggregation/date-utils.ts` 84.7 / 57.7 / 66.7, `src/aggregation/system-vars.ts` 88.7 / 40.0 / 50.0, `operators/string.ts` and `trigonometry.ts` branches 77–79 |
| CI coverage gate | `test:coverage:ci` thresholds 85 / 80 / 85 versus actual 94.7 / 90.4 / 93.2: about 10 points of slack on each. The gate is **global**, so a single module can fall to 40 % without failing it. It runs on the MangoDB-mode suite only, which is the right one (the MongoDB-mode job exercises the server, not `src/`). Its glob `test/**/*.test.ts` also includes the fuzz tests, so the measured coverage includes random-input runs and can move slightly between runs. |
| Mode-conditional tests (`isMongoDBMode()`) | Four: `admin.test.ts:254` (`collection.stats` runs on MangoDB only; no server parity for `stats`), `cross-category.test.ts:189` (pipeline update runs on MongoDB only; finding 5), `atomic-writes.test.ts:58` (the aggressive-concurrency test returns early on MongoDB; fine, it targets MangoDB's file writes), `gridfs/storage.test.ts:35` (on-disk layout; MangoDB only by nature). |
| `test/test-harness.ts` | Every db name and data dir uses `randomUUID`; no shared paths between concurrently running files (also true of the 2 other `mkdtemp`/`tmpdir` users). The harness cannot make a test vacuous by itself. The seam is in the fuzz harness, not here (finding 6). |
| `dist` / `prepare` / GitHub-install path | The build works at HEAD (built ESM imports with 25 exports). But nothing in the suite or CI **executes** the built package: `type-tests` runs `tsd` against the declarations of `@jkershaw/mangodb` only. A broken import specifier or export-map change would pass every job. Low; no defect found today, so not filed. |
| Wall-clock assertions | `$currentDate`/`$$NOW` tests allow `CLOCK_DRIFT_MS = 5000`. Two (`field-operators.test.ts:982-989` and `:1309-1314`) use bare `Date.now()` bounds or 1 s slack; they can only fail against a remote server with a skewed clock (the `test:mongodb` script targets Atlas). `gridfs.test.ts:182` sleeps 5 ms between uploads to order `uploadDate` (ms precision); safe. No flake risk on CI. |
| Fuzz seeds | `FUZZ_SEED` is unset by default, but `fast-check` prints the failing seed in its error, so a failure is reproducible from the log. Not a finding. |
| MAN-13 error parity | Covered by ~5 400 lines in `test/integration/errors/` plus `test/unit/errors.test.ts`, written against a real server's text. Clean. |
| MAN-38 atomic writes / mutex | `readDocumentsWithStamp` and the temp-file-plus-rename write are exercised (`atomic-writes`, `mutex`, `index-correctness`, `stream-json` at 100 %). No test injects a failure mid-write (stream error before rename) to assert that the original file survives and the `.tmp-*` file is removed. The code (`collection.ts:344-384`) handles it; it is just unpinned. Low; not filed. |
| Multi-process writes | Documented as unsupported (`docs/EDGE-CASES.md:385`, `docs/COMPATIBILITY.md:298`), so not counted as a gap. |
| Areas registry | 38 of the 54 files changed in the window are unmapped by `docs/areas/areas.json` (all of `src/aggregation/`, `src/geo/`, `src/query-matcher.ts`, `src/update-operators.ts`, `src/utils.ts`, `src/schema/`, `src/cursor.ts`). Findings 4, 6, 7 and 8 therefore name "unmapped" plus the path. Worth adding areas for aggregation, query and geo before the next review. |

Lessons from `docs/areas/*.md` that bear on this report: `indexes.md` "Test the index path against a scan" (the `$and` baseline; finding 1 extends it to a value-type matrix, and it is the thing `finding-e537507b` already warns about), `indexes.md` "Arrays on an indexed field are still keyed whole" (`finding-01e4b1b2`), `storage.md` "A new value type needs every value path" (finding 1's ObjectId case is that lesson's failure mode on the index path), `test-harness.md` "CI's MongoDB image must be pinned" (finding 10), and `errors.md` "Probe a real server; never write an error message from memory" (the method this review used).

## Findings

Every probe below was run on `e99d277` and, where the server column is shown, against `mongod` 8.2.4. The "proposed test" for each is **behavioural**: it asserts a returned document set, a stored value or a thrown code and message, and runs in both modes through the harness. None of them asserts "does not throw" or a coverage number.

### 1. Secondary-index lookups return wrong rows — High, breaks today (area: indexes)

**What breaks.** After `createIndex({ v: 1 })`:

- `find({ v: someObjectId })` returns `[]` although the document exists (a scan finds it).
- A range on a field holding more than one BSON type ignores type bracketing: `{ v: { $gt: 1 } }` also returns strings, dates, ObjectIds, booleans and objects; `{ v: { $lt: <Date> } }` and `{ v: { $lt: 'b' } }` return numbers (and, for the Date bound, every other type).

MongoDB returns the same rows through an index as through a scan; MangoDB does not. This is MAN-51's own stated goal ("indexed queries match a scan"). It is **not** a MAN-51 regression: the same output at `7ac19e0`.

**Probe** (indexed query versus the same filter wrapped in `$and`, which the analyzer never plans, so it scans):

```js
import { MangoClient } from './src/index.ts';
import { ObjectId } from 'mongodb';
const c = new MangoClient('/tmp/idx-probe'); await c.connect();
const col = c.db('d').collection('t');
const oid = new ObjectId();
await col.insertMany([{ _id: 1, v: oid }, { _id: 2, v: 'x' }]);
await col.createIndex({ v: 1 });
console.log((await col.find({ v: oid }).toArray()).length,              // MangoDB: 0   (scan: 1)
            (await col.find({ $and: [{ v: oid }] }).toArray()).length);  // 1
// range across types
const r = c.db('d').collection('r');
await r.insertMany([{ _id: 1, v: 1 }, { _id: 2, v: 5 }, { _id: 3, v: 'z' }]);
await r.createIndex({ v: 1 });
console.log((await r.find({ v: { $gt: 1 } }).toArray()).map((d) => d._id));              // MangoDB [2,3]
console.log((await r.find({ $and: [{ v: { $gt: 1 } }] }).toArray()).map((d) => d._id)); // scan [2]
```

On a 20-document mixed-type matrix (40 filters, `createIndex({v:1})`), MangoDB had 11 indexed-versus-scan mismatches and MongoDB had 0: `eq ObjectId`, `$gt 1`, `$gte 1`, `$gt "a"`, `$lt "b"`, `$lt "é"`, `$lt <Date>`, `$gt <ObjectId>`, `$gt false`, `$gt {a:0}`, `$gt Long(1)`. Every equality on numbers, strings, dates, booleans, null and Decimal128, and every `$in`/`$ne`/`$nin`/`$exists`/`$or`, matched.

**Why the tests miss it.** `test/integration/indexes/index-correctness.test.ts` (the MAN-51 file) has six tests: another client's insert/update/delete, own writes, and a regex. No test creates an index on an ObjectId field (`grep ObjectId test/integration/indexes/` finds nothing), and none queries a range on a field with more than one BSON type. The line coverage of `index-manager.ts` is 96.7 %, which is why the number gave no warning: the code runs; the answers are not compared.

**Why it is real, not theater.** The failing assertion is the one MongoDB itself guarantees: index result equals scan result.

**Proposed test.** In `index-correctness.test.ts`, one table-driven test: insert one document per BSON type (number, string, null, missing, Date, ObjectId, boolean, nested object, Binary, Long, Decimal128), `createIndex({ v: 1 })`, and for each of `$eq`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$ne` assert the returned `_id` set equals the expected set computed from BSON type bracketing (the same expectations on MongoDB, which is the oracle). Keep the baseline as `assertMatchesScan` but add a second baseline that does not depend on the analyzer (see `finding-e537507b`).

### 2. Comparison operators on array fields are wrong, even on a scan — High, breaks today (area: unmapped, `src/query-matcher.ts`)

*Added after the adversarial second-read (see that section); the first pass missed it.*

MongoDB applies `$gt`/`$gte`/`$lt`/`$lte` (and a two-sided range) to an array field if **any element** satisfies the comparison. MangoDB's matcher does not. Same ten documents on both servers, no index:

| Filter on `n` | MangoDB | MongoDB 8.2.4 |
|---|---|---|
| `{ $gt: 0 }` | `[3]` | `[1, 2, 3]` |
| `{ $gte: 5 }` | `[3]` | `[1, 3]` |
| `{ $lt: 5 }` | `[4, 5, 10]` (null and missing match, arrays skipped) | `[1, 2, 10]` |
| `{ $lte: 2 }` | `[4, 5, 10]` | `[1, 2, 10]` |
| `{ $gt: 0, $lt: 3 }` | `[]` | `[1, 2]` |

(documents: `1: [1,5]`, `2: [-3,2]`, `3: 5`, `4: null`, `5: missing`, `6: 's'`, `7: []`, `8: [[7]]`, `9: [{a:1}]`, `10: -1`.) Equality, `$ne`, `$gt: 'a'` and `$lte: null` agree. The defect is the same at `7ac19e0`; `query-matcher.ts` was heavily rewritten in the window and the new tests did not reach it.

**Why the tests miss it.** The only comparison operators applied to arrays in the suite sit under `$elemMatch` (`query/arrays.test.ts:224-318`), where each element is tested on its own. A bare `{ scores: { $gt: 80 } }` on an array field is never asserted.

**It also undermines finding 1's baseline.** The `$and` scan used as the oracle in `index-correctness.test.ts` shares this matcher, so on array fields the indexed result and the "scan" can both be wrong and still agree.

**Proposed test.** Dual-target, table-driven: the ten documents above against `$gt`, `$gte`, `$lt`, `$lte`, a two-sided range and `$in`, asserting the returned `_id` set; repeat on an indexed field once multikey (`finding-01e4b1b2`) is fixed.

### 3. `$merge`/`$out` bypass the collection mutex: lost updates — High, breaks today, data integrity (area: storage)

**What breaks.** Writes made by `$merge` and `$out` go through `dbContext.getCollection(name)`, which is `new MangoCollection(...)` (`src/db.ts:269`, `src/collection.ts:1283`). That handle has its own `Mutex` (`collection.ts:243`), separate from the cached handle `db.collection(name)` that ordinary writes use. A `$merge` that reads-modifies-writes the target file therefore races with `updateOne` on the same collection in the same process.

```js
const db = c.db('d');
const src = db.collection('src'); await src.insertMany(Array.from({ length: 30 }, (_, i) => ({ _id: i, v: 1 })));
const tgt = db.collection('tgt'); await tgt.insertMany(Array.from({ length: 30 }, (_, i) => ({ _id: i, n: 0 })));
const incs   = Array.from({ length: 40 }, () => tgt.updateOne({ _id: 0 }, { $inc: { n: 1 } }));
const merges = Array.from({ length: 5 },  () => src.aggregate([{ $merge: { into: 'tgt', on: '_id', whenMatched: 'merge', whenNotMatched: 'insert' } }]).toArray());
await Promise.all([...incs, ...merges]);
console.log((await tgt.findOne({ _id: 0 })).n);   // MangoDB: 21; MongoDB: 40
```

No error is raised; 19 of the 40 increments are gone. Multi-process access is documented as unsupported, but this is a single process, which the in-process mutex exists to protect.

**Why the tests miss it.** `concurrency/mutex.test.ts` and `atomic-writes.test.ts` race plain `insertOne`/`updateOne`/`findOne` on one handle. No test races a pipeline write stage against anything.

**Proposed test.** Dual-target: the snippet above, asserting `n === 40` and the document count. On MongoDB it passes today, so the test is a parity test, and it fails on MangoDB until the stage writes under the target's own mutex. Add the same for `$out` replacing a collection while `insertOne`s are in flight (final state must be one of the two serial outcomes, never a mix).

### 4. `$densify` drops documents that are not on the step grid — High, breaks today (area: unmapped, `src/aggregation/cursor.ts`)

**What breaks.** With documents `t = 0, 5, 9` and `{ $densify: { field: 't', range: { step: 2, bounds: 'full' } } }`:

| | Output `t` values |
|---|---|
| MangoDB | `0, 2, 4, 6, 8` (the documents with `t = 5` and `t = 9`, with their other fields, are gone) |
| MongoDB | `0, 2, 4, 5, 6, 8, 9` (originals kept, gaps filled) |

The same loss happens with an explicit `bounds: [0, 6]` (MongoDB keeps `5` and `9`, MangoDB returns `0, 2, 4`) and with Date fields (`unit: 'second'`). `$densify` is a read-only stage, but a query that silently loses rows is a data-loss bug for the caller.

**Why the tests miss it.** All six `$densify` tests (`stages-advanced.test.ts:699-860`) use values that sit exactly on the step grid (step 1 over integers, whole days). Line coverage of the stage is high; the case "an original document between two generated values" is never asserted.

**Proposed test.** Dual-target, three cases: `bounds: 'full'` with documents off the grid, explicit numeric `bounds` with documents beyond the upper bound, and Date `bounds` with a sub-step offset. Assert the full output array (including the preserved fields of the off-grid documents), ordered by the field.

### 5. Pipeline-style updates silently do nothing — High, breaks today (area: storage)

**What breaks.** `updateMany({}, [ { $set: { status: { $cond: [...] } } } ])` returns `{ acknowledged: true, matchedCount: 2, modifiedCount: 0 }` on MangoDB and changes nothing. MongoDB applies the pipeline (`modifiedCount: 2`). There is no error, so an application written for MongoDB loses writes without noticing. (Repro and both outputs: probe `pipeline update` in the review run.)

**Why the tests miss it.** The only test (`cross-category.test.ts:189`, "should support pipeline update with $cond") is `{ skip: !isMongoDBMode() }` with the comment "MongoDB-only". So the MangoDB run reports one skipped test and nothing pins what MangoDB does instead. Whether the right answer is to implement pipeline updates or to throw a clear error, today neither is asserted.

**Proposed test.** Remove the skip. Either the update applies (parity with MongoDB), or it throws a named `MongoServerError` / `MongoInvalidArgumentError` and the test asserts that code and message while MongoDB-mode asserts the real result (a mode-branched expectation is acceptable here because the divergence is deliberate and documented). Add a line to `docs/COMPATIBILITY.md` whichever way it goes.

### 6. The fuzz comparison is blind in two ways — Medium, reliability (area: test-harness seam; code in unmapped `test/fuzz/`)

The fuzz suite is the only randomised MangoDB-versus-MongoDB comparison, and the `fuzz-tests` job (25 runs, a fresh seed each run) is the only place it actually compares.

- **Vacuous pass without `MONGODB_URI`.** `runDualTargetFuzz` (`test/fuzz/fuzz-harness.ts:355-360`) logs "Skipping dual-target fuzz test" and **returns normally**, so `node:test` reports a pass. The glob `test/**/*.test.ts` includes `test/fuzz/tests/`, so the coverage job (`test-mangodb`) and a plain local `npm test` count 26 dual-target tests (query 9, aggregation 8, update 9) as green without comparing anything. Verified: `MONGODB_URI= FUZZ_RUNS=2 CI=true node --test test/fuzz/tests/query.fuzz.test.ts` prints a "Skipping" line per test and still shows them passing.
- **The comparator cannot see wrong keys.** `compareResults` strips `_id` at every depth (`normalizeResult`, `fuzz-harness.ts:229-251`) and compares object keys sorted. Verified with the harness's own function: `compareResults([{_id:'WRONG',total:3}], [{_id:'cat-a',total:3}])` is **equal**, as are two documents differing only in a nested `_id`, and two documents with different key order. The `$group` dual-target tests (`aggregation.fuzz.test.ts:267-307`) group by `_id` then sort by `_id`, so a MangoDB that returned wrong or missing group keys (with correct totals in the same order) would pass.
- **A weak oracle for the "without crashing" tests.** `testQuery`/`testUpdate`/`testAggregation` accept any thrown error with a truthy `.code` (`fuzz-harness.ts:480-545`). Node filesystem errors have a string `code` (`ENOENT`, `EISDIR`), so a MangoDB storage failure during a fuzz run is classified as "expected MongoDB error". `compareErrors` also treats two such errors as equal (verified).

**Proposed change** (for a follow-up task; this review changes nothing): make `runDualTargetFuzz` call `t.skip()` (so a skip is reported as a skip, not a pass) or fail loudly when `CI=true` and `MONGODB_URI` is unset; strip only the top-level `_id` of non-aggregation results, and keep `_id` for `$group` output; compare key order for `$project`/`$addFields`; and accept only errors whose `code` is a number. Witness test: a unit test of `compareResults` with the three cases above, which must report **not equal**.

### 7. `$dateDiff` counts elapsed time; literal `Date` arguments are rejected — Medium, breaks today (area: unmapped, `src/aggregation/operators/date.ts`)

- **Boundary counting.** MongoDB's `$dateDiff` returns the number of unit *boundaries* crossed between the two dates, so `2024-01-01T23:00Z` → `2024-01-02T01:00Z` in `day` is 1, and `10:59` → `11:01` in `hour` is 1. MangoDB returns `floor(elapsed / unit)` (`date.ts:520-532`), so both are 0. A 5-pair probe also differed for `week` (`2024-01-06T12:00Z` → `2024-01-08T12:00Z`: MangoDB 0, MongoDB 1), and a 9-unit probe on one pair differed for `day/hour/minute/second` (394 vs 395, 9456 vs 9457, 567360 vs 567361, 34041600 vs 34041601). `year`, `quarter`, `month` match.
- **Literal dates.** `{ $dateDiff: { startDate: new Date('2024-01-01'), endDate: '$b', unit: 'day' } }` throws code 5166307 ("requires 'startDate' to be a date, but got object") on MangoDB and returns 1 on MongoDB; `$dateAdd` with a literal `startDate` throws 5166403. A field path works, a Date constant does not.

**Why the tests miss it.** `date-operators.test.ts:478-` tests `$dateDiff` with whole-unit gaps read from field paths (`$start`, `$end`), so floor and boundary counting agree.

**Proposed test.** Dual-target table of (start, end, unit) pairs that straddle a boundary by less than one unit for every unit, plus a reversed pair (negative result), plus the same call with literal `Date` arguments in both positions; assert the numeric result.

### 8. `$near`/`$nearSphere` ignore non-Point documents — Medium, breaks today (area: unmapped, `src/geo/`)

With `createIndex({ g: '2dsphere' })` and documents of type Point, Polygon and LineString, `find({ g: { $near: { $geometry: <Point at 0,0> } } })` returns only the Point on MangoDB; MongoDB returns all three ordered by distance (`pt`, `poly`, `line`). `pointToSegmentDistance` and `pointToPolygonDistance` (`calculations.ts:135-200`, 0 % covered) are exactly the code that would compute those distances. The 20 tests in `geo.test.ts` use Points everywhere except one Polygon *query* shape.

For the other geo shapes I probed, MangoDB already agrees with MongoDB (a polygon with a hole under `$geoWithin`; LineString, MultiPolygon and Polygon documents under `$geoIntersects`), so those uncovered lines are a gap without a hidden defect today (see "Untested but correct").

**Proposed test.** Dual-target: documents of each stored type around a query point, `$near` with and without `$maxDistance`, asserting the ordered `_id` list.

### 9. Positional `$` cannot match a `null` element — Low, breaks today (area: storage)

`updateOne({ _id: 1, arr: null }, { $set: { 'arr.$': 'x' } })` on `arr: [{...}, 'a', null, 5]` leaves the array unchanged on MangoDB; MongoDB sets index 2. The deciding code, `valueMatchesCondition` in `collection.ts:1493-1496` (`condition === null || undefined` branch) is uncovered, as is the object-equality tail at `:1511-1522`. (Object equality with a different key order behaved like the server in the probe, so only the null branch is a defect.) **Proposed test:** dual-target positional update with `null`, a scalar and an embedded-document condition, asserting the stored array.

### 10. CI never runs without a push — Low, reliability (area: test-harness)

`ci.yml` triggers only on `push` and `pull_request`. The mongo 8.3 `dropIndex` change was found only because a PR happened to run after the `mongo:8` tag moved; with the pin to 8.2 the same drift (a new `mongo:8.2.x`, a `mongodb` driver minor, Node 22/24) can again reach the next contributor's PR instead of showing up on its own. **Proposed change:** add a weekly `schedule:` trigger to the `test-mongodb` and `fuzz-tests` jobs, and run the fuzz job with a printed seed so a scheduled failure can be replayed.

## Untested but currently correct (no finding filed)

These uncovered ranges hide no defect I could produce. They are listed so the next review does not re-derive them, and so a future change to the code has a test waiting to be written. Each was compared with the server where a probe was possible.

- `$jsonSchema` keywords `patternProperties`, `additionalProperties` as a schema, `dependencies`, tuple `items` with `additionalItems`, `multipleOf`, `minProperties`/`maxProperties` (`validator.ts` 262-336, 367-385, 427-429): probed, same as MongoDB.
- `$indexOfBytes` result path with multi-byte characters (`string.ts:628-648`; only the error cases are tested), `$ltrim`/`$rtrim` with `chars`: probed, same.
- Geo: polygon holes, MultiPolygon, LineString containment/intersection, `GeometryCollection`, bounding boxes (`calculations.ts`, `geometry.ts` 134-188, 289-329): the probed cases agree; `$near` is finding 8.
- Date helpers used by `$densify`/`$fill` (`date-utils.ts`: week/day/hour/minute/second/millisecond stepping, `quarter` difference): the units probed through `$densify` produced the right generated values; the defect there is finding 4.
- `dropIndexes(['a_1', 'b_1'])` (`collection.ts:828-832`): a MangoDB-only signature. The real driver's `dropIndexes` takes an options object and ignores an array, **dropping every index**. A test cannot run on both modes; the divergence itself is a drop-in hazard worth a line in `docs/COMPATIBILITY.md`.
- Sparse/partial exclusion in the index *build* (`index-manager.ts:392-398`): the analyzer never plans onto a sparse or partial index (`query-analyzer.ts:323-332`), so the exclusion is dead code until it does; `finding-e537507b` already covers that fragility.
- NaN/Infinity guards in the trigonometry operators and the repeated two-line uncovered pairs in `string.ts` (argument-type error branches duplicated per operator): same shape as the covered ones; low value to chase.

## Checked and found clean

- Atomic write, mutex and stream-read paths (`mutex.ts`, `stream-json.ts` at 100 %; temp-file plus rename; the `readDocumentsWithStamp` stamp), apart from the unpinned mid-write failure noted in the scope audit.
- Error code/name/message parity for the MAN-13 surface.
- Duplicate `_id` insert: `insertOne({_id:'a'})` twice throws 11000 on `e99d277` (enforced since MAN-13, #58). `finding-c32e5560` still claimed the opposite and was ended as stale.
- Unique-constraint checking, GridFS happy paths, upload abort and failure cleanup (`storage.test.ts`); a few GridFS abort-race lines (`gridfs.ts:366-369`, `392-394`, `514-518`) are uncovered but low cost.
- Test isolation (unique database names and data directories everywhere).
- Both server modes pass on this commit with no test failing in either.

## Records filed and changed

Filed as `finding`, `to: project`, source "Test Coverage Gap Review, 2026-12-20": findings 1–10 above. Ended as stale: `finding-c32e5560`. Existing open findings that this review re-read against HEAD and left as they were: `01e4b1b2` (multikey), `34502c3a` (UTF-16 order), `3662e016`, `4802bfc0`, `5540cb15`, `5effa04b`, `78dcff74`, `81075d20`, `96277419`, `9964603e`, `bd717f3e`, `be1d06f0`, `d2e8ac59`, `e537507b`; each is still true at `e99d277`, and none duplicates a finding here.

## Adversarial Second-Read

**Tier used: Tier 2.** A fresh-context sub-agent with no memory of the report-writing turn. It was given only the repo path, the window (`7ac19e0..HEAD`) and a real `mongod` to compare against, and was told not to read `docs/reports/`. It answered cold first, then was given the report and asked to judge it.

**Question:** "What is the largest item in this window that this report missed or misfiled?"

**Reader's cold answer (before seeing the report), summarised:** the largest problem is the index path and the matcher on arrays and null. `index-correctness.test.ts` uses only scalar fields; multikey is a known open finding with no test; on a 26-filter matrix the index differed from the scan in six cases on MangoDB and none on MongoDB (array element equality, `$gt` leaking across types, a compound index returning 1 row where a scan returns 3). Separately, the `$and` "scan" baseline is itself wrong: with no index, `{n:{$gt:0}}` on array fields and `{n:{$lt:5}}` on null/missing fields give different rows from MongoDB. Secondary items: loose global coverage gate with geo and the rewritten aggregation code poorly covered; many MAN-13 error branches unexecuted (lower severity).

**Reader's verdict on the report:** the report's other items (ObjectId index lookup, `$merge`/`$out`, `$densify`, the fuzz comparator and vacuous dual-target tests) look plausible. It missed the scan-level comparison-operator bug on arrays and null, which needs no index and also makes the `$and` scan an unreliable oracle; and it left multikey/compound-index divergence as a footnote to an old record instead of ranking it.

**Outcome: disagree. Differed: yes** (the reader's own top answer, the matcher and index path on arrays and null, was not the report's first-ranked finding). **Disposition: fixed in place.**

What I did with it:

- Re-ran the reader's claim myself against `mongod` 8.2.4 on a different ten-document set: confirmed (finding 2 above, with the table). It is a real defect, added as finding 2 and filed as a project record.
- Added to finding 1 and finding 2 that the `$and` scan oracle shares the matcher and is therefore unreliable on arrays and null.
- Multikey and the compound-index divergence are the existing open `finding-01e4b1b2` (index on an array field is keyed whole); the reader's compound-index case is the same cause. I did not file a duplicate; the new array-comparison finding links to it.
- The coverage-gate and MAN-13 unexecuted-branch points were already in the report (scope audit, "Untested but currently correct"); no change.

