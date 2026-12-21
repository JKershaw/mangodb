# API Quality Review — 2026-12-21

Task: MAN-81, the first API Quality Review. Review only: no code, config, secrets or other docs changed. No version bump, no publish. No follow-up task minted. (The operator note says "fix what this finds"; the review-only body governs this task, so every finding is on the project backlog as a `finding` record and fixing them is later work, the same reading the Security report took.)

## Summary

`@jkershaw/mangodb` has no HTTP surface, so "the API" is what `src/index.ts` exports and what `dist/*.d.ts` declares. The option contract the MAN-74 work built holds: of 680 option-by-method probes no honoured or accepted option is silently dropped (503 are refused with `UnsupportedOptionError`, the rest behave as mongod or differ only in 8.2-vs-8.3 wording). Result shapes of the CRUD verbs, duplicate-key and bulk errors, `rename`/`drop`, names and GridFS read/write behave as the driver. What does not hold is **argument validation**. The verbs check *options* and not *arguments*, so a wrong argument runs as a different operation instead of failing, and the one surface the driver's types describe more widely than MangoDB implements (`sort`, `createIndex` specs) is silently ignored or persisted as garbage.

- **A wrong argument runs as another operation.** `deleteMany([])` deleted all three documents (mongod: code 14, nothing deleted). `updateOne([], …)` updates the first document, `find([])` returns everything, `replaceOne(f, [1])` rewrites a document to `{0:1}`, `insertMany({a:1})` and `insertMany([])` succeed with 0 (F1).
- **An unknown or misspelt update operator is silently ignored.** `updateOne({_id:1}, {$incr:{a:1}})` reports `matchedCount 1, modifiedCount 0` and no error; `{$set:{z:1}, $bogus:1}` applies the `$set` to all documents and drops the rest (F2).
- **Only the plain-object `sort` is honoured.** `sort('a', -1)`, `sort([['a',-1]])`, a `Map`, and the array form in the `sort` option of `find`, `findOne` and `findOneAndUpdate` are ignored. `findOneAndUpdate({}, {$set}, {sort:[['a',-1]]})` **wrote to the wrong document** (F3). The README's switching cast makes the driver's types apply, so these compile.
- **A dotted path through an array of sub-documents resolves to its first value only** in find-side projection, `distinct` and `sort`; `findOneAndUpdate({}, …, {sort:{'a.b':-1}})` updates a different document from mongod's (F15, found by the second read).
- **`_id` and index specs are stored unchecked.** `{_id: undefined}` stores a document with no `_id`; `createIndex('a')` persists `key: "a"` named `0_a` (F4, F5).
- **The declared types promise more than the runtime and the driver do, and omit what callers need to name** (F6): `insertedId` is always `ObjectId`, `aggregate<R>()` does not compile, 22 public-signature types are not exported.

| # | Severity | Area | Finding | Breaks / blocks / safety | Record |
|---|---|---|---|---|---|
| F1 | **High** | storage | Wrong-shaped arguments (array/string/null filter, array document, non-array `docs`/`operations`, empty batch) are accepted and run as another operation; `deleteMany([])` wipes the collection; others are bare `TypeError`s | Breaks; safety (data loss) | `finding-8d5babf4` |
| F2 | **High** | unmapped (`update-operators.ts`) | Unknown/misspelt update operators, operator + plain field, non-object operator values, empty path, `$`-field, `_id` change on upsert are silently ignored or half-applied | Breaks (silent wrong write) | `finding-93eda4eb` (cross-ref `finding-06bb7491` revised) |
| F3 | **High** | storage | Every `sort` form but the plain object is silently ignored (also in `findOneAndUpdate`, which wrote to the wrong document); bad directions, `limit('x')`, `skip('x')`, non-object `projection` accepted | Breaks (silent wrong order / wrong write) | `finding-59833952` |
| F15 | **High** | storage (`document-utils.ts`, `utils.ts`, `collection.ts`, `cursor.ts`) | Dotted paths through an array of embedded documents resolve to the first value only: projection collapses the array, `distinct` drops values, `sort` orders by the wrong element and `findOneAndUpdate` writes the wrong document | Breaks (silent wrong result / wrong write) | `finding-e51884ff` (cross-ref `finding-3f476471` revised) |
| F4 | Medium-high | storage | `_id: undefined` stores no `_id`, `_id: null` stored, `_id` array/regex stored (server code 53) | Breaks (bad stored data) | `finding-d9695b9b` |
| F5 | Medium | indexes | `createIndex` string / array / `Map` / `{}` specs persisted as malformed indexes; `createIndex(null)` bare `TypeError` | Breaks (persisted bad index) | `finding-95ea4ea6` |
| F6 | Medium | unmapped (`types.ts`, `index.ts`) | Declared types diverge from the driver and runtime: `insertedId: ObjectId`, no `aggregate<R>`, `distinct` `unknown[]`, looser `Filter`/`UpdateFilter`, 22 public types not exported, no tsd case | Breaks (valid code does not compile) | `finding-86e18e3e` (cross-ref `finding-03757eba` revised) |
| F7 | Medium-low | errors / storage | `dropIndex`/`dropIndexes`/`dropDatabase` resolve `undefined`; bulk result lacks `ok`/`isOk()`; errors lack `hasErrorLabel()`; `writeErrors[i].err` missing; `listCollections`/`db.stats()` fields missing | Breaks (driver-shaped code throws) | `finding-ad0d0c68` |
| F8 | Low | storage | Values at the write boundary: circular → `RangeError`, `BigInt` → `TypeError`, invalid `Date` → `RangeError`, `Map`/`Set` stored as `{}`, `toJSON` honoured, a 17 MB document accepted | Report only | — |
| F9 | Medium-low | storage (`client.ts`, `db.ts`) | `client.db()` without a name throws; a `MangoClient` keeps working after `close()` | Breaks (switching) | `finding-e61b6276` |
| F10 | Medium-low | indexes | `indexes()`/`listIndexes()` on a missing collection return `[_id_]` (server: code 26); `dropIndexes()` returns `undefined` (driver `false`) | Breaks (wrong answer) | `finding-1ea5ef9e` |
| F11 | Low | packaging | `dist/*.d.ts` import `./x.ts`: TypeScript < 5.0 rejects them (TS2691) | Report only | — |
| F12 | Low | storage / unmapped | `_mergeOne`, `_replaceAll`, `_storagePath`, `_pathFor`, `_ensureIndexes`, `_commit` are public in the `.d.ts` (no `stripInternal`); 9 of 19 exported error classes are documented nowhere | Report only | — |
| F13 | Low | storage | Swallowed failures: `rename` ignores a failed index-file move; `db.stats()` reports 0 for an unparseable file | Report only | — |
| F16 | Low | storage / indexes | Smaller items from the second read: `distinct` returns first-seen order (mongod: sorted), `find().project()` is private in the types but callable and returns a document, `2d` `bits` and a wildcard index's extra `sparse:true` differ in `indexes()` | Report only | — |
| F14 | Low | storage | Cursor members absent or different: `toArray()` twice re-reads, aggregation/`listCollections`/`listIndexes`/GridFS cursors are partial | Report only (mostly documented) | — |

Severity is by blast radius to a caller (ids are stable record cross-references, so the rows are in rank order, not in id order): a silently wrong result or write (F1–F4, F15) ranks above a persisted bad value (F5), which ranks above declared-type and result-shape drift (F6–F10).

Records: F1–F7, F9, F10 and F15 filed `to: project` as the ids above (F15 after the second read). **Revised:** `finding-06bb7491` (plain update documents: re-verified, one clause settled, cross-referenced to F2), `finding-03757eba` (tsd gap: re-verified, cross-referenced to F6) and `finding-3f476471` (stage-argument paths over arrays of documents: still true, cross-referenced to F15). **Ended as settled or untrue:** `finding-8dd4d356` (bulkWrite unknown operation kind now throws the driver's `MongoInvalidArgumentError`), `finding-46514f17` (`hint` is validated by every update/delete/replace/findAndModify verb and by each bulkWrite operation), `finding-794b894b` (MAN-70 made the bad-hint text the bare 8.3 text, so there is no `Proj:` line to differ). The still-true named findings (`finding-1c1be6b0`, `finding-0b872a8a`, `finding-2128fff9`, `finding-819b963d`, `finding-9f13ea46`, `finding-8d0d96ae`) were re-probed and are not re-filed; see "Prior findings re-verified". No finding is about the person's own systems and none is a live secret.

## Measured commit and commands

- **Commit measured:** `dff242e` (`main`, "Merge pull request #99 from JKershaw/feat/man-70-settle-review-findings"), clean tree. Baseline measured from `v0.2.0` (`7ac19e0`): `git diff --stat v0.2.0..HEAD -- src` is 53 files, 10 937 insertions, 4 659 deletions. The ticket's repo grounding matched HEAD (`git log --since` the ticket's creation is empty for every named path).
- **Environment:** Node v25.9.0 locally (the project targets 22; both targets ran on the same Node, so a MangoDB-vs-driver difference is not a Node artefact), `mongod` 8.2.4 at `/opt/homebrew/bin/mongod` on `127.0.0.1:27999` with a `--dbpath` under the scratchpad (never the default instance; shut down at the end), `mongodb` driver 6.21.0, `bson` 6.10.4, `bson7` 7.4.0, TypeScript 5.9.3 (consumer checks also on 5.4.5 and 4.9.5). MangoDB tracks 8.3 and the local server is 8.2: every difference that is only 8.2-vs-8.3 wording is dropped as documented (`docs/COMPATIBILITY.md`, Errors), and the witness for those is the `test-mongodb` job on `mongo:8.3`.
- No earlier API report: `ls docs/reports` shows five reports, none API; `git log --all -- 'docs/reports/api*'` is empty. This is the baseline.

| Command | Result |
|---|---|
| `npm run typecheck` | exit 0 once the local install had the `bson6`/`bson7` devDependency aliases. This checkout's `node_modules` lacked them (`npm install --no-save --ignore-scripts bson6@npm:bson@^6.10.4 bson7@npm:bson@^7.4.0` fixed it, `package.json` and the lock untouched); before that, `tsc` reported TS2307 for `test/integration/bson/bson-copies.test.ts` only. Not the report's fault |
| `npm run lint` | exit 0 |
| `npm run build && npm run test:types` | exit 0 |
| `npm test` (MangoDB mode) | 10 460 tests, 10 433 pass, 0 fail, 27 skipped, ~35 s (the first run, before the `bson6`/`bson7` install, had 10 425 pass and 1 failure: `test/integration/bson/bson-copies.test.ts` could not import them) |
| Probe batches (appendix) | 973 cases across 7 batches, run on mongod 8.2.4 and MangoDB and diffed; 51 curated repros in Appendix B |

## Scope audit

The ticket's nine leads were run as written. What I added, and what each came back as:

| Added | Result |
|---|---|
| Prototype-level surface diff of `MangoClient`/`MangoDb`/`MangoCollection`/`MangoCursor`/`AggregationCursor`/`GridFSBucket` + streams against the driver's classes | Every missing driver method is listed in `docs/COMPATIBILITY.md` "Not implemented" (the table is machine-checked). Clean. Public `_`-prefixed internals: F12 |
| 680-case option matrix: 17 methods × 40 options (every option in the driver's types for those verbs, plus `session`, `let`, `collation`, `explain`, `raw`, …) | No silent drop (see Clean results) |
| Three-way export diff: `src/index.ts`, `dist/index.d.ts`, `docs/COMPATIBILITY.md` | 22 types used in public signatures are not exported: F6. Error classes: 9 of the 19 exported classes are named in no doc (F12); the `compatibility-surface` test covers methods only |
| Scratch consumer project: packed tarball, `exports`/`types` under `node16`, `nodenext`, `bundler` | Resolves on TS 5.4+ and 5.9; TS 4.9 fails on `.ts` imports in the `.d.ts`: F11 |
| Typed comparison, 20 expressions against the driver's `Collection<T>` | F6 |
| `ObjectId` and `Decimal128`/`Long` from the `bson` 7 copy across the API boundary | Clean: a bson7 `ObjectId` is stored, found by a bson6 or bson7 id, and read back as MangoDB's own `bson` instance (see Clean results) |
| `listCollections`, `listIndexes`, `db.stats()`, `db.aggregate` shapes | F7, F14; `db.aggregate([])` is accepted (server: code 73), `db.aggregate({})` is a bare `TypeError`: F1 |
| `createCollection`, views, capped collections, validators | **Not reached, because not present**: `MangoDb.createCollection` does not exist (listed under "Not implemented"); no collection options are accepted anywhere, so there is nothing to check |
| `watch`, `session`, transactions | `session` is accepted only as `undefined` (documented), any other value is `UnsupportedOptionError`; `watch`/`startSession`/`withSession` are absent and documented. Clean |
| Idempotency and retry: `createIndex` twice (same and conflicting spec), `drop`/`dropIndex`/`dropDatabase`/`rename` on a missing target, unordered `insertMany` with duplicates, an upsert racing itself, a retry after a duplicate-key error | Same class, code and message on both targets except the returns/missing-collection cases in F7 and F10 |
| Error text that leaks internals | `grep` of the 8 `throw new Error` and 20 `catch` sites, each classified; one corrupt-file case probed (below) |
| README / `docs/API.md` / `docs/MIGRATION.md` examples compiled against the declared types | **Not meaningfully reached**: the 42 TypeScript blocks are fragments (`...`, undeclared variables, mixed pseudo-code); extracted and wrapped, they produce syntax errors before type errors. Doc accuracy is the Documentation Review's remit (`documentation-2026-12-21.md`) |
| `bson` 7 `test-bson7` CI job | Not run locally (needs the `bson7` install; the cross-copy probe above ran against the installed `bson7`); the CI job is its witness |

## Findings

Each finding gives severity, area (from `docs/areas/areas.json`, or "unmapped"), what it breaks, evidence (file and line at `dff242e`, and the probe on both targets), and the smallest fix direction. Probe outputs are condensed from Appendix B; `mongod` is 8.2.4. Lessons that bound the work: `docs/areas/errors.md` "Probe a real server; never write an error message from memory" (every server text below is from a probe), "Write paths lose the codeName" (a missing `codeName` on a single-document write is correct, so not a finding), "`UnsupportedOptionError` is MangoDB's own" (no server twin, not a parity diff); `docs/areas/storage.md` "Pin driver behaviour against a real server" and "a dual-target test cannot use `deepStrictEqual` on bson values" (the diff compares normalised EJSON).

### F1. Wrong-shaped arguments run as another operation — High (storage; breaks, safety)

Record: `finding-8d5babf4`. The verbs validate their *options* first (`validateOptions`, `src/options.ts`) and then use the filter, document, update and pipeline as given. Nothing checks that a filter is a plain object, a document is a non-array object, `docs` and `operations` are non-empty arrays.

| Call | mongod 8.2.4 / driver | MangoDB at `dff242e` |
|---|---|---|
| `deleteMany([])` on 3 documents | `MongoServerError` 14 (`'delete.deletes.q' is the wrong type 'array'`), 3 remain | `{deletedCount:3}`, **0 remain** |
| `updateOne([], {$set:{b:1}})` | `MongoServerError` 14 | `matchedCount:1, modifiedCount:1` |
| `find([])`, `findOne([])` | `MongoInvalidArgumentError` "Query filter must be a plain object or ObjectId" | every document |
| `deleteMany('x')`, `updateOne('a', …)` | 14 / `MongoInvalidArgumentError` | silent no-op |
| `replaceOne({a:1}, [1])` | 14 | document becomes `{_id:1, 0:1}` |
| `insertOne([{a:1}])` | 14 | stores `{0:{a:1}, _id}` |
| `insertOne(null)` / `undefined` | `TypeError` from the driver | inserts an empty document |
| `insertMany({a:1})`, `insertMany([])`, `bulkWrite([])` | `MongoInvalidArgumentError` ("must be an array of documents", "Batch cannot be empty") | success, 0 inserted |
| `insertMany([{_id:1}, [1]])` | `MongoInvalidArgumentError` "Operation passed in cannot be an Array" | stores `{0:1}` |
| `updateOne(f, null)`, `replaceOne(f, null)`, `createIndex(null)`, `distinct(5)`, `distinct(null)`, `aggregate({})`, `aggregate()`, `bulkWrite({…})`, `bulkWrite([{deleteMany:{}}])`, `db.aggregate({})` | `MongoInvalidArgumentError` / server 14, 40414 | bare `TypeError` ("Cannot convert undefined or null to object", "pipeline is not iterable", "path.split is not a function"). `aggregate()` with no argument is *valid* on the driver (returns all documents) |
| `findOne('a')`, `find('a')`, `countDocuments('x')` | `MongoInvalidArgumentError` / 15959 | `TypeError: Cannot use 'in' operator to search for '$text' in a` |

`deleteMany(ids)` where `ids` is an empty array from an upstream bug is the realistic way to hit the first row. **Fix direction:** one shared argument check at the entry of each verb (before the lock and before any read), throwing the driver's `MongoInvalidArgumentError` texts and, where the server answers, its code 14; `validateOptions` already runs first and is the pattern. No new mechanism.

### F2. The update document is not validated — High (unmapped; breaks)

Record: `finding-93eda4eb`; related open `finding-06bb7491` (revised). `src/update-operators.ts` applies the operators it recognises and skips the rest.

| Update | mongod 8.2.4 | MangoDB |
|---|---|---|
| `updateOne({_id:1}, {$incr:{a:1}})` | `MongoServerError` 9 "Unknown modifier: $incr. Expected a valid update modifier or pipeline-style update specified as an array" | `matchedCount:1, modifiedCount:0`, no error |
| `updateMany({}, {$set:{z:1}, $bogus:1})` | 9, nothing written | `$set` applied to all 3 documents, `$bogus` dropped |
| `updateOne(f, {$set:{b:1}, c:2})` | 9 "Unknown modifier: c" | `b` set, `c` dropped |
| `bulkWrite([insert, {updateOne:{update:{$bogus:1}}}])` | `MongoBulkWriteError` 9, `insertedCount:1` | success; the bad update reports `matchedCount:1` |
| `{$set: 5}`, `{$unset: ['a']}` | 9 "Modifiers operate on fields but we found type int/array" | `modifiedCount:0`, no error |
| `{$set:{'':5}}` | 56 "An empty update path is not valid." | writes a `''` field |
| `{$set:{$x:1}}` | 52 | writes `$x` |
| `{$set:{'a.b':5, a:1}}` | 40 "Updating the path 'a' would create a conflict" | bare `TypeError: Cannot create property 'b' on number '1'` |
| upsert `{_id:99}` with `{$set:{_id:100}}` | 66 immutable `_id` | inserts `_id:100` |

This is the MAN-74 principle ("honoured or refused, never silently ignored") applied to the update document instead of the options. **Fix direction:** extend `validateUpdateDocument` (it already owns the arrayFilters identifier check, `finding-2128fff9`) with the server's checks in the server's order, probing each text; fix with the plain-document case of `finding-06bb7491`.

### F3. Only the plain-object `sort` is honoured — High (storage; breaks)

Record: `finding-59833952`. `MangoCursor.sort(spec)` (`src/cursor.ts:202`) and `sortDocuments` (`src/collection.ts`, used by the `sort` option of `find`, `findOne`, `findOneAndUpdate/Replace/Delete`) read `Object.entries(spec)`; any other form yields no sort keys.

| Form | mongod | MangoDB |
|---|---|---|
| `sort('a', -1)`, `sort('a', 'desc')` | descending | insertion order |
| `sort([['a', -1]])`, `sort(new Map([['a',-1]]))` | descending | insertion order |
| `find({}, {sort: [['a',-1]]})`, `findOne({}, {sort: …})` | descending / `_id 2` | insertion order / `_id 1` |
| `findOneAndUpdate({}, {$set:{z:1}}, {sort:[['a',-1]]})` | updates and returns `_id 2` | **updates and returns `_id 1`** |
| `sort({a:2})`, `{a:0}`, `{a:true}` | `MongoInvalidArgumentError` "Invalid sort direction" | sorts descending |
| `limit('x')` / `limit(null)` / `skip('x')` | `MongoInvalidArgumentError` `Operation "limit" requires an integer` | `[]` / all / ignored |
| `find({}, {projection:'a'})` | 14 | ignored |

None of these forms is in `docs/COMPATIBILITY.md`. The README's switching cast types the client as `MongoClient`, so the driver's `Sort` types apply and all of these compile. **Fix direction:** normalise the driver's accepted sort forms to the one spec at one point (cursor `sort` and `sortDocuments` share it) and refuse the rest with the driver's texts.

### F15. Dotted paths through an array of sub-documents resolve to the first value — High (storage; breaks)

Record: `finding-e51884ff`. Found by the second read, then reproduced by the author (probe `G1`, below). `getValueByPath` (`src/document-utils.ts:406`) returns the first defined value of `getValuesByPath`; the find-side verbs use it where the server walks every element: `applyProjection` (`src/utils.ts:377-391`), `distinct` (`src/collection.ts:2570`), `sortDocuments` (`src/collection.ts:601`) and the sort in `src/cursor.ts`. With `{_id:1, items:[{sku:'a',p:9},{sku:'b',p:8}], a:[{b:1},{b:5}]}`, `{_id:2, items:[{sku:'c',p:7}], a:[{b:3}]}`, `{_id:3, a:{b:4}}`:

| Call | mongod 8.2.4 | MangoDB |
|---|---|---|
| `find({}, {projection:{'items.sku':1}})` | `items:[{sku:'a'},{sku:'b'}]` | `items:{sku:'a'}` (an object; `b` lost) |
| `findOne({_id:1}, {projection:{'items.p':0}})` | `p` removed from every element | nothing removed |
| `distinct('items.sku')` | `['a','b','c']` | `['a','c']` |
| `sort({'a.b':-1})` | `_id` 1, 3, 2 (largest element) | 3, 2, 1 |
| `sort({'a.b':1})` | 1, 2, 3 (smallest element) | 1, 2, 3 (same by accident) |
| `findOneAndUpdate({}, {$set}, {sort:{'a.b':-1}})` | updates `_id 1` | updates `_id 3` |

`docs/areas/storage.md` says `getValueByPath` stays for these paths and `docs/COMPATIBILITY.md` lists no deviation. The aggregation expression-path form of this was fixed by MAN-76 (`finding-7430899f`); `finding-3f476471` holds the `$project`/`$unwind` stage-argument form (revised to point here). **Fix direction:** use the array-aware walker (`getValuesByPath` exists) in `applyProjection`, `distinct` and the sort-key function, probing each answer on mongod first.

### F4. `_id` is stored unchecked — Medium-high (storage; breaks)

Record: `finding-d9695b9b`. `{_id: undefined, k:1}` is stored as `{k:1}` with `insertedId: null` (driver and mongod: a generated `ObjectId`); `{_id: null}` is stored as `_id: null` (driver: generated); `{_id:[1]}` and `{_id:/a/}` are stored (mongod: code 53 "The '_id' value cannot be of type array/regex"). A document without `_id` is a state nothing else in the store can reach. **Fix direction:** the driver's rule in `withGeneratedId`, the one place that assigns `_id`.

### F5. A malformed index spec is persisted — Medium (indexes; breaks)

Record: `finding-95ea4ea6`. `IndexKeySpec` is typed as a plain object, but the driver (and the README's cast) also accepts a string, an array of pairs and a `Map`. MangoDB stores them as they come:

| Call | driver | MangoDB (`indexes()` after) |
|---|---|---|
| `createIndex('a')` | `'a_1'`, key `{a:1}` | `'0_a'`, key `"a"` |
| `createIndex([['a',1]])` | `'a_1'` | `'0_a,1'`, key `[["a",1]]` |
| `createIndex(new Map([['a',1],['b',-1]]))` | `'a_1_b_-1'` | `''`, key `{}` |
| `createIndex({})` | code 67 "Index keys cannot be empty" | `''`, key `{}`; a later `{unique:true}` build fails as `DuplicateKeyError` with an empty `keyValue` |
| `createIndex(null)` | code 67 | bare `TypeError` |

The index is written to `<collection>.indexes.json` and survives restart. **Fix direction:** normalise the three non-object forms to a key object before `IndexManager` sees them, and refuse an empty key with code 67.

### F6. Declared types diverge from the driver and the runtime — Medium (unmapped; breaks)

Record: `finding-86e18e3e`. A scratch consumer (packed tarball, TS 5.9, `node16`/`nodenext`/`bundler`) compared 20 expressions against `Collection<T>`:

- `InsertOneResult.insertedId` is `ObjectId` (`src/types.ts:147`) for every `T`. On `MangoCollection<{_id:number}>`, `const id: number = (await col.insertOne(doc)).insertedId` is TS2322; on the driver it compiles.
- `collection.aggregate<{n:number}>(…)` is TS2558 ("Expected 0 type arguments"); the result is typed as the collection's `T` (`src/collection.ts:1449`), not the pipeline's output. `distinct('name')` returns `unknown[]` where the driver returns the field's type.
- `sort('age','desc')` and `sort([['age',-1]])` do not compile (see F3: the runtime ignores them too, so this one is *consistent*, but the driver's code does not compile).
- `Filter<T>` (`src/types.ts:127`) maps every key to `FilterValue`, so `findOne({age:'x'})`, `updateOne(f, {$set:{age:'x'}})`, `{$inc:{name:1}}` and `{$push:{tags:5}}` compile on `MangoCollection<T>` and are errors on `Collection<T>`. Looser is never a *new* error for the caller, but a typo the driver's types catch goes through.
- 22 types used in public signatures are not exported from `src/index.ts` (`InsertOneResult`, `InsertManyResult`, `UpdateResult`, `DeleteResult`, `BulkWriteResult`, `BulkWriteOperation`, `Filter`, `FindOptions`, `UpdateOptions`, `FindOneAndUpdateOptions`, `FindOneAndReplaceOptions`, `FindOneAndDeleteOptions`, `BulkWriteOptions`, `SortSpec`, `ProjectionSpec`, `UpdateDocument`, `Document`, `CollectionInfo`, `CollectionStats`, `DbStats`, `ListCollectionsOptions`, `RenameOptions`). `import type { UpdateResult } from '@jkershaw/mangodb'` is TS2305; `exports` blocks the deep path. `docs/COMPATIBILITY.md` says BSON types are not exported, but is silent on these.
- `npm run test:types` passes, but `test/types/index.test-d.ts` has no `arrayFilters` case and no `hint` case outside `MangoCursor.hint()` (`finding-03757eba`), and `switching.test-d.ts` has three assertions (the cast and the uncast TS2349).

**Fix direction:** type `InsertOneResult`/`InsertManyResult` by the collection's `_id`, give `aggregate` a result type parameter, export the public types, add the tsd cases.

### F7. Result and error members the driver's code reads — Medium-low (errors, storage; breaks)

Record: `finding-ad0d0c68`.

| Surface | driver 6.21 | MangoDB |
|---|---|---|
| `dropIndex(name)` | `{nIndexesWas, ok:1}` | `undefined` (typed `Promise<void>`) |
| `dropIndexes()` | `true` (`false` for a missing collection) | `undefined` |
| `db.dropDatabase()` | `true` | `undefined` |
| `bulkWrite` result | `ok`, `isOk()`, no `acknowledged` at runtime | no `ok`/`isOk()`, extra `acknowledged:true` |
| `MongoBulkWriteError.result` | `isOk()`, `hasWriteErrors()`, `getWriteErrors()` | none |
| `MongoServerError.hasErrorLabel()` / `errorLabels` | function / `[]` | `undefined` / not an array: the retry idiom `err.hasErrorLabel('TransientTransactionError')` is a `TypeError` |
| `writeErrors[i]` | `{err:{code,errmsg,index,op,errInfo}}` plus getters | flat `{code, errmsg, index, op}` (no `.err`) |
| `listCollections()` entries | `idIndex`, `info.uuid` | absent |
| `db.stats()` | `avgObjSize`, `scaleFactor`, `fsTotalSize`, `fsUsedSize` | absent |

`docs/COMPATIBILITY.md` lists none of these as Deviations. Not findings, because they match the driver's own quirks or the doc says so: `dropIndex` of a missing index returning nothing (8.3 rule, documented), and the absent `codeName` on single writes (area lesson). **Fix direction:** return the driver's values from the three drop verbs, add the members to `MongoServerError` and the bulk result/error, list what stays different.

### F8. Values at the write boundary — Low (storage; report only)

Probed on both targets, `insertOne`: a circular object is a `RangeError: Maximum call stack size exceeded` (driver: `BSONError`); a `BigInt` is a `TypeError` (driver stores it as a long); an invalid `Date` is `RangeError: Invalid time value`; a `Map` and a `Set` are stored as `{}` (driver: `TypeError`); an object with `toJSON` is stored as its `toJSON()` (driver ignores it); `undefined` fields are dropped (driver stores `null` unless `ignoreUndefined`); a 17 MB string document is accepted (server limit 16 MiB; the driver rejects it). None corrupts the store; each is a place an error class or limit differs.

### F9. The switching pattern: `client.db()` and use after `close()` — Medium-low (storage; breaks)

Record: `finding-e61b6276`. `client.db()` with no name is `MongoInvalidArgumentError: Database name must be a string` on `MangoClient` (`src/client.ts`); the driver uses the connection string's database (or `test`). A `MangoClient` keeps working after `close()` where the driver throws `MongoNotConnectedError` ("Client must be connected before running operations"), so a use-after-close bug is invisible until the code runs on mongod. `client.db('')` throwing `InvalidNamespaceError` is documented. **Fix direction:** document the first (or give `MangoClient` a default database), refuse operations after `close()`.

### F10. Missing collection: listings answer instead of failing — Medium-low (indexes; breaks)

Record: `finding-1ea5ef9e`. `indexes()` and `listIndexes().toArray()` on a collection that does not exist return `[{_id_}]` (server: `MongoServerError` 26 `NamespaceNotFound`, "ns does not exist"); `dropIndexes()` resolves `undefined` (driver: `false`). `NamespaceNotFoundError` is exported and used by `rename` and `dropIndex`. **Fix direction:** raise it from the two listing verbs when the collection has no file.

### F11. `.d.ts` imports end in `.ts` — Low (packaging; report only)

`dist/index.d.ts` begins `export { MangoClient } from './client.ts'`; `tsconfig.build.json` sets `rewriteRelativeImportExtensions`, which rewrote the `.js` but not the declarations. TypeScript 5.4 and 5.9 resolve them; TypeScript 4.9.5 reports `TS2691: An import path cannot end with a '.ts' extension` for every file (with `skipLibCheck: true` the errors vanish and the types degrade to `any`). `package.json` has no `typescript` peer range, and a CJS TypeScript project on TS < 5.8 under `node16` gets TS1479 for the ESM-only package. Not reached by CI (the `type-tests` job uses TS 5.9).

### F12. Internals are public in the declarations — Low (report only)

`_mergeOne`, `_replaceAll` (`MangoCollection`), `_storagePath` (`MangoDb`), `_pathFor`, `_ensureIndexes`, `_commit` (`GridFSBucket`) appear in `dist/*.d.ts`. `_replaceAll` is marked `@internal` in its JSDoc, but `stripInternal` is not set. `COMPATIBILITY.md` lists `stats` as the one MangoDB-only method and says nothing of these. Related to the area-seam `finding-cd1acc79`. Also, 9 of the 19 exported error classes are named in no doc (`CannotDropIdIndexError`, `TextIndexRequiredError`, `InvalidIndexOptionsError`, `NamespaceNotFoundError`, `TargetNamespaceExistsError`, `IllegalOperationError`, `InvalidNamespaceError`, `MongoAPIError`, `MongoGridFSStreamError`); `docs/COMPATIBILITY.md` Errors lists codes, and `compatibility-surface` checks methods only. A Documentation Review seam.

### F13. Swallowed failures — Low (storage; report only)

20 `catch` sites under `src/`, each read: 13 are probes or cleanup (`access`, `stat`, `unlink` of a temp file, `handle.close()`, the cursor's `finish()` while an error unwinds) and correct; the two in `date.ts` turn a parse failure into the server's error. Two matter: `collection.rename` wraps `access(indexFile)` and `renameFile(indexFile, newIndexPath)` in one `catch {}` (`src/collection.ts` around line 2778), so a failed move of the index file leaves the data renamed and the indexes behind with no error (read from the code, not probed); and `db.stats()` (`src/db.ts:235,249`) reports 0 indexes or 0 documents for a file it cannot parse. The 8 `throw new Error` sites are 5 "requires database context" (`src/aggregation/cursor.ts`) unreachable through `MangoDb`, 2 date operators (probe: `$year: '$d'` of a string gives the same server-shaped error on both targets, so wrapped) and one `Cannot delete document without _id` (`src/collection.ts:2104`) that F4's no-`_id` document was the way to reach; probed, it did not fire (the delete succeeded), so it is dead in practice. The corrupt-file `SyntaxError` carries the absolute data path (probe: `Expected a JSON array in <dataDir>/d/c.json`), already `Security Review` finding 5.

### F16. Smaller items from the second read — Low (report only)

Re-verified by the author on both targets: `distinct('v')` over `5, [2,3], 4, 1, 'b', 'a'` returns `[5,2,3,4,1,'b','a']` (first-seen) where mongod returns `[1,2,3,4,5,'a','b']` (BSON order); `find({}).project({a:1})` is `private` in the types but callable, and returns a projected document where the driver returns the cursor (`r === k` is `false`, `typeof r.toArray` is `undefined`); `createIndex({loc:'2d'}, {bits:16})` does not list `bits` in `indexes()` (mongod: `bits:16`), `{ '$**': 1 }` is listed with an extra `sparse:true`. The index-option cases were not in the 680-case matrix, which covered verbs.

### F14. Cursor and listing contract — Low (report only; mostly documented)

`find()` cursors lack `batchSize`, `rewind`, `map`, `tryNext`, `explain`, `maxTimeMS` and the rest (documented, a `TypeError: x is not a function`). Not documented: `toArray()` on a cursor that already ran returns the documents again (driver: `[]`, probe: 3 vs 0), and `listCollections()`, `listIndexes()` and the GridFS `find()` cursors have `toArray` and (GridFS) most others but not `next`/`hasNext`/`forEach`/`close`, `batchSize`. `AggregationCursor` has `toArray` only (`finding-8d0d96ae`). `Symbol.asyncDispose` is absent on cursors and `MangoClient`.

## Clean results

One line each, so the next reading does not redo them.

- **Option honesty (lead 2):** 680 probes (17 verbs × 40 options). 503 refused with `UnsupportedOptionError` before any read or write; 152 identical on both targets; 25 differ and none is a drop: 13 are the hint text (8.2 planner dump vs the 8.3 bare text MangoDB follows on purpose, code 2 on both), 3 are `arrayFilters` identifier validation (`finding-2128fff9`), 9 are the `acknowledged` field of the bulk result (F7). Every option in `HONOURED_OPTIONS` acts on both targets for `hint`, `ordered`, `upsert`, `sort`, `skip`, `limit`, `projection`, `returnDocument`. `bulkWrite` per-operation `hint` (4 kinds) gives code 2 on both, as `MongoBulkWriteError`.
- **CRUD result shapes:** `InsertOneResult`, `InsertManyResult`, `UpdateResult` (`acknowledged`, `matchedCount`, `modifiedCount`, `upsertedCount`, `upsertedId`), `DeleteResult`, the `bulkWrite` counters and `upsertedIds`/`insertedIds` index keys, `findOneAndX` default and `returnDocument: 'after'`, miss → `null`, upsert with `returnDocument`: identical in the 48 of the first batch's 101 cases that do not feed a wrong-shaped argument (the other 53 are F1, F2, F3, `includeResultMetadata`, and a few bare-`TypeError` cases).
- **`findOneAndX` `includeResultMetadata: true`** is refused with `UnsupportedOptionError` (documented, MAN-74); `{includeResultMetadata: false}` is refused too (the driver accepts it and returns the document); only `undefined` passes. By design, listed here so it is not re-found; implementing it is cheap (the three-key `ModifyResult`).
- **Duplicate-key and bulk errors:** single-write `E11000` (`keyPattern`, `keyValue`, code 11000, no `codeName`), `MongoBulkWriteError` (`result`, `writeErrors[].index/code/errmsg/op`, `insertedIds`), ordered vs unordered partial writes, unique-index violation on `updateOne`/`replaceOne`/`findOneAndUpdate`/`insertMany`: same class family, code and message on both targets. `updateMany` failing mid-way writes nothing on MangoDB and leaves earlier documents on mongod (`finding-06bb7491` (3), a deviation in MangoDB's favour, unlisted).
- **Idempotency:** `createIndex` twice with the same spec returns the name, a same-name/different-key and a same-key/different-name spec give the server's code and text, `drop`/`dropDatabase` twice, `rename` to an existing target, to itself, to a bad name, with `dropTarget`, an upsert racing itself on a unique index (3 concurrent: one insert, two matches, identical on both), a retry after a duplicate key (same error again). `dropIndex` of a missing index does nothing (8.3 rule, documented).
- **Names:** database and collection name rules, the null byte, `..`, empty, non-string: same code and text, or the documented difference. `$` and `system.` names accepted (`finding-9f13ea46`, re-verified at HEAD).
- **GridFS:** 25 probes (round trip, `files` document shape, `find().toArray()` keys, `delete`/`rename` on a missing id, `drop`, download of a missing id and name, `revision` 0/-1/1/-2/out of range, `start`/`end`, `openUploadStreamWithId`, duplicate id, write after end, `pipe`, empty file, `bucketName`, bad options, `abort` after `write`): identical on both targets. `abort()` straight after `write()` emits an unhandled `error` event on both (the driver crashes the process too), so not a parity finding.
- **Error classes and exports:** `instanceof` works across the `bson` copies (probe: a `bson` 7 `ObjectId`/`Decimal128`/`Long` inserted, found by a bson 6 and a bson 7 id, read back as MangoDB's own `bson` instance).
- **Package resolution:** `package.json` `exports`/`types`/`main` resolve under `node16`, `nodenext`, `bundler` on TS 5.4 and 5.9 from a packed tarball (F11 for older TS).
- **Surface:** every driver method MangoDB lacks is listed in `docs/COMPATIBILITY.md` "Not implemented"; the table is machine-checked and the probe's prototype diff found no unlisted method.
- **Default semantics:** `ordered` (insertMany/bulkWrite default true), `returnDocument` default `'before'`, `upsert` default false, default `_id` generation (an `ObjectId` of the same `bson` copy), `acknowledged: true`, `writeConcern`/`readConcern`/`readPreference`/`maxTimeMS`/`comment`/`batchSize` accepted without effect (documented).

## Prior findings re-verified

| Record | At `dff242e` | Action |
|---|---|---|
| `finding-06bb7491` plain update docs, upsert seeding, `updateMany` atomicity, aggregation parse-time errors, `includeResultMetadata`, `replaceOne` array | (1) and the `replaceOne` array still true; the `includeResultMetadata` clause is settled (MAN-74 refuses it) | Revised, cross-referenced to F2 |
| `finding-03757eba` tsd gap for `arrayFilters`/`hint` | Still true: no case in `test/types` | Revised, cross-referenced to F6 |
| `finding-8dd4d356` bulkWrite unknown operation kind is a `TypeError` | `bulkOperationKind` (`src/options.ts`) throws `MongoInvalidArgumentError`; probe identical to the driver | Ended, settled |
| `finding-46514f17` `hint` accepted and ignored by update verbs | Validated by 13 verbs and 4 bulk operation kinds: code 2 both targets | Ended, settled (type drift stays with `finding-1c1be6b0`) |
| `finding-794b894b` aggregate bad-hint text lacks `Proj:` | MAN-70 made the text the bare 8.3 text | Ended, made untrue |
| `finding-1c1be6b0` option types declared twice | `src/types.ts:422` still an inline `string \| Record<string, unknown>` | Still open, unchanged |
| `finding-0b872a8a` `bulkOpDocument` emits `multi`/`upsert` | Not re-probed (op shape of a failed entry); unchanged | Still open |
| `finding-2128fff9` unused `arrayFilters` identifier | Re-probed: `updateOne`/`updateMany`/`findOneAndUpdate` succeed, mongod code 9 | Still open |
| `finding-819b963d` two bad-hint constructors | `BadHintError` is still never thrown in `src/`; `badHintError()` returns a plain `MongoServerError` | Still open |
| `finding-9f13ea46` `$`/`system.` collection names | Re-probed: both accepted for insert | Still open |
| `finding-8d0d96ae` `AggregationCursor` has `toArray()` only | Re-probed: `next`, `forEach`, `close`, `stream`, `Symbol.asyncIterator` absent; documented | Still open |

## Not applicable

- **HTTP routes, status codes, versioned paths:** not applicable, because the package is an in-process library: no server, no listener, no URL.
- **Pagination:** not applicable, because there is no list endpoint with a page token. The nearest thing, cursor iteration (`limit`/`skip`/`batchSize`/`for await`), is covered by F3 and F14.
- **Auth and scope per method:** not applicable, because there is no authentication; the only access control is filesystem permissions (`docs/COMPATIBILITY.md`, Architectural Differences). Stated once here, as asked.
- **Rate limits and quotas:** not applicable, because nothing is metered; `maxTimeMS`/`timeoutMS` are accepted and not applied (documented).
- **Retry-safety headers / idempotency keys:** not applicable, because there is no transport; the retry cases that exist (duplicate key, upsert race, `createIndex` twice) were probed under Clean results.

## Appendix A: probe harness (inline)

Run with `MANGODB_REPO=<checkout, built with npm run build> MONGOD_URI=mongodb://127.0.0.1:27999 PROBE_TMP=<empty dir>` and a throwaway `mongod --dbpath <dir> --port 27999 --bind_ip 127.0.0.1`. Save as `harness.mjs`.

```js
// Differential probe harness (Node >= 22): runs each case on the real driver (mongod) and on MangoClient (dist/), normalises, diffs.
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
const R = process.env.MANGODB_REPO; // the checkout, built with npm run build
export const mango = await import(R + '/dist/index.js');
export const driver = await import(R + '/node_modules/mongodb/lib/index.js');
const { EJSON, ObjectId } = await import(R + '/node_modules/bson/lib/bson.mjs');
const URI = process.env.MONGOD_URI ?? 'mongodb://127.0.0.1:27999';
const dataDir = mkdtempSync(join(process.env.PROBE_TMP, 'mdata-'));
let n = 0;
const scrub = (s) => String(s).replaceAll(dataDir, '<DATADIR>').replace(/probe_\w+_\d+/g, 'DB').replace(/[0-9a-f]{24}/g, '<oid>');
const unwrap = (x) => (x && typeof x === 'object' && !Array.isArray(x) && Object.keys(x).length === 1 && ('$numberInt' in x || '$numberDouble' in x || '$numberLong' in x)) ? Number(Object.values(x)[0]) : x;
const sortKeys = (x) => Array.isArray(x) ? x.map(sortKeys) : (x && typeof x === 'object') ? (unwrap(x) !== x ? unwrap(x) : Object.fromEntries(Object.keys(x).sort().map((k) => [k, sortKeys(x[k])]))) : x;
export function norm(v) {
  if (v === undefined) return '<undefined>';
  try { return sortKeys(JSON.parse(scrub(EJSON.stringify(v, { relaxed: false })))); } catch (e) { return '<unserialisable ' + e.message + '>'; }
}
export function normErr(e) {
  if (!(e instanceof Error)) return { thrown: norm(e) };
  const o = { class: e.constructor.name, name: e.name, code: e.code, codeName: e.codeName, message: scrub(e.message) };
  if (e.writeErrors) o.writeErrors = e.writeErrors.map((w) => ({ index: w.index, code: w.code, msg: scrub(w.errmsg ?? w.err?.errmsg ?? '') }));
  if (e.result && e.writeErrors) o.result = { insertedCount: e.result.insertedCount, matchedCount: e.result.matchedCount, modifiedCount: e.result.modifiedCount, deletedCount: e.result.deletedCount, upsertedCount: e.result.upsertedCount };
  if (e.insertedIds) o.insertedIds = Object.keys(e.insertedIds).length + ' ids';
  if (e.keyPattern) o.keyPattern = e.keyPattern;
  if (e.keyValue) o.keyValue = norm(e.keyValue);
  return { error: o };
}
export async function open() {
  const dc = new driver.MongoClient(URI); await dc.connect();
  const mc = new mango.MangoClient(dataDir); await mc.connect();
  const id = 'probe_' + Date.now().toString(36) + '_' + (n++);
  return { dc, mc, id, close: async () => { try { await dc.db(id).dropDatabase(); } catch {} await dc.close(); await mc.close(); } };
}
// case: { name, setup?: async(col)=>{}, act: async(col, db, client, target)=>any, after?: 'state' }
const uncaught = [];
process.on('uncaughtException', (e) => { uncaught.push(e.constructor.name + ': ' + e.message); });
export async function runCase(ctx, c, i) {
  const out = {};
  for (const [label, client] of [['mongod', ctx.dc], ['mango', ctx.mc]]) {
    const db = client.db(ctx.id + '_' + i);
    const col = db.collection('c');
    let r;
    try {
      if (c.setup) await c.setup(col, db, label);
      let v = await c.act(col, db, client, label);
      r = { value: norm(v) };
    } catch (e) { r = normErr(e); }
    if (c.state !== false) {
      try { r.state = norm(await (c.stateOf ? c.stateOf(col, db) : col.find({}).sort({ _id: 1 }).toArray())); } catch (e) { r.state = normErr(e); }
    }
    await new Promise((res) => setTimeout(res, 50));
    if (uncaught.length) { r.uncaught = uncaught.splice(0); }
    out[label] = r;
  }
  return out;
}
export async function runAll(cases, { only, verbose } = {}) {
  const ctx = await open();
  const res = [];
  let i = 0;
  for (const c of cases) {
    i++;
    if (only && !c.name.includes(only)) continue;
    if (process.env.TRACE) console.error('>> ' + c.name);
    const o = await Promise.race([runCase(ctx, c, i), new Promise((_, rej) => setTimeout(() => rej(new Error('TIMEOUT')), 15000))]).catch((e) => ({ mongod: { error: 'harness ' + e.message }, mango: { error: 'harness ' + e.message } }));
    const same = JSON.stringify(o.mongod) === JSON.stringify(o.mango);
    res.push({ name: c.name, same, ...o });
  }
  await ctx.close();
  let diffs = 0;
  for (const r of res) {
    if (r.same && !verbose) { console.log('SAME  ' + r.name); continue; }
    if (!r.same) diffs++;
    console.log((r.same ? 'SAME  ' : 'DIFF  ') + r.name);
    if (!r.same) { console.log('   mongod:', JSON.stringify(r.mongod)); console.log('   mango :', JSON.stringify(r.mango)); }
  }
  console.log('\n' + res.length + ' cases, ' + diffs + ' differ');
}
```

## Appendix B: curated repros (inline)

Save as `repro.mjs` next to `harness.mjs` and run `node repro.mjs 'F3'` for one finding. Each case prints the mongod 8.2.4 and MangoDB outcome and the collection state after.

```js
// Curated repros for the findings of the API Quality Review. Run: node repro.mjs [name-filter]
import { runAll } from './harness.mjs';
const seed = (c) => c.insertMany([{ _id: 1, a: 1 }, { _id: 2, a: 3 }, { _id: 3, a: 2 }]);
const idx = async (c) => { await seed(c); await c.createIndex({ a: 1 }, { name: 'a_1' }); };
const cases = [
  // F1 wrong-shaped arguments
  { name: 'F1 deleteMany([])', setup: seed, act: (c) => c.deleteMany([]) },
  { name: 'F1 updateOne([], $set)', setup: seed, act: (c) => c.updateOne([], { $set: { b: 1 } }) },
  { name: 'F1 find([])', setup: seed, act: (c) => c.find([]).toArray(), state: false },
  { name: 'F1 deleteMany("x")', setup: seed, act: (c) => c.deleteMany('x') },
  { name: 'F1 replaceOne(f, [1])', setup: seed, act: (c) => c.replaceOne({ a: 1 }, [1]) },
  { name: 'F1 insertOne([{a:1}])', act: (c) => c.insertOne([{ a: 1 }]) },
  { name: 'F1 insertOne(null)', act: (c) => c.insertOne(null) },
  { name: 'F1 insertMany({a:1})', act: (c) => c.insertMany({ a: 1 }) },
  { name: 'F1 insertMany([])', act: (c) => c.insertMany([]) },
  { name: 'F1 bulkWrite([])', setup: seed, act: (c) => c.bulkWrite([]) },
  { name: 'F1 updateOne(f, null) (bare TypeError)', setup: seed, act: (c) => c.updateOne({ a: 1 }, null) },
  { name: 'F1 aggregate({}) (bare TypeError)', setup: seed, act: (c) => c.aggregate({ $match: {} }).toArray(), state: false },
  // F2 update validation
  { name: 'F2 updateOne $incr (typo)', setup: seed, act: (c) => c.updateOne({ _id: 1 }, { $incr: { a: 1 } }) },
  { name: 'F2 updateMany $set + $bogus', setup: seed, act: (c) => c.updateMany({}, { $set: { z: 1 }, $bogus: 1 }) },
  { name: 'F2 updateOne $set + plain field', setup: seed, act: (c) => c.updateOne({ _id: 1 }, { $set: { b: 1 }, c: 2 }) },
  { name: 'F2 updateOne $set: 5', setup: seed, act: (c) => c.updateOne({ _id: 1 }, { $set: 5 }) },
  { name: 'F2 updateOne $set empty path', setup: seed, act: (c) => c.updateOne({ _id: 1 }, { $set: { '': 5 } }) },
  { name: 'F2 updateOne $set $-field', setup: seed, act: (c) => c.updateOne({ _id: 1 }, { $set: { $x: 1 } }) },
  { name: 'F2 updateOne conflicting paths', setup: seed, act: (c) => c.updateOne({ _id: 1 }, { $set: { 'a.b': 5, a: 1 } }) },
  { name: 'F2 bulkWrite bad update 2nd op', setup: seed, act: (c) => c.bulkWrite([{ insertOne: { document: { _id: 9 } } }, { updateOne: { filter: { _id: 1 }, update: { $bogus: 1 } } }]) },
  { name: 'F2 upsert _id mismatch', setup: seed, act: (c) => c.updateOne({ _id: 99 }, { $set: { _id: 100 } }, { upsert: true }) },
  // F3 sort and cursor arguments
  { name: 'F3 sort(key, -1)', setup: seed, act: (c) => c.find({}).sort('a', -1).toArray(), state: false },
  { name: 'F3 sort([[a,-1]])', setup: seed, act: (c) => c.find({}).sort([['a', -1]]).toArray(), state: false },
  { name: 'F3 find option sort pairs', setup: seed, act: (c) => c.find({}, { sort: [['a', -1]] }).toArray(), state: false },
  { name: 'F3 findOne option sort pairs', setup: seed, act: (c) => c.findOne({}, { sort: [['a', -1]] }), state: false },
  { name: 'F3 findOneAndUpdate sort pairs', setup: seed, act: (c) => c.findOneAndUpdate({}, { $set: { z: 1 } }, { sort: [['a', -1]] }) },
  { name: 'F3 sort Map', setup: seed, act: (c) => c.find({}).sort(new Map([['a', -1]])).toArray(), state: false },
  { name: 'F3 sort {a:2}', setup: seed, act: (c) => c.find({}).sort({ a: 2 }).toArray(), state: false },
  { name: 'F3 limit("x")', setup: seed, act: (c) => c.find({}).limit('x').toArray(), state: false },
  { name: 'F3 skip("x")', setup: seed, act: (c) => c.find({}).skip('x').toArray(), state: false },
  { name: 'F3 projection "a"', setup: seed, act: (c) => c.find({}, { projection: 'a' }).toArray(), state: false },
  { name: 'F3 toArray twice', setup: seed, act: async (c) => { const k = c.find({}); await k.toArray(); return (await k.toArray()).length; }, state: false },
  // F4 _id handling
  { name: 'F4 insertOne _id undefined', act: (c) => c.insertOne({ _id: undefined, k: 1 }) },
  { name: 'F4 insertOne _id null', act: (c) => c.insertOne({ _id: null, k: 1 }) },
  { name: 'F4 insertOne _id [1]', act: (c) => c.insertOne({ _id: [1] }) },
  { name: 'F4 insertOne _id /a/', act: (c) => c.insertOne({ _id: /a/ }) },
  // F5 createIndex specs
  { name: 'F5 createIndex("a")', setup: seed, act: (c) => c.createIndex('a'), stateOf: (c) => c.indexes() },
  { name: 'F5 createIndex([["a",1]])', setup: seed, act: (c) => c.createIndex([['a', 1]]), stateOf: (c) => c.indexes() },
  { name: 'F5 createIndex(Map)', setup: seed, act: (c) => c.createIndex(new Map([['a', 1], ['b', -1]])), stateOf: (c) => c.indexes() },
  { name: 'F5 createIndex({})', setup: seed, act: (c) => c.createIndex({}), stateOf: (c) => c.indexes() },
  { name: 'F5 createIndex(null) (bare TypeError)', setup: seed, act: (c) => c.createIndex(null), stateOf: (c) => c.indexes() },
  // F7 result and error shapes
  { name: 'F7 dropIndex return', setup: idx, act: (c) => c.dropIndex('a_1'), state: false },
  { name: 'F7 dropIndexes return', setup: idx, act: (c) => c.dropIndexes(), state: false },
  { name: 'F7 dropDatabase return', setup: seed, act: (c, db) => db.dropDatabase(), state: false },
  { name: 'F7 error methods', setup: seed, act: async (c) => { try { await c.insertOne({ _id: 1 }); } catch (e) { return [typeof e.hasErrorLabel, Array.isArray(e.errorLabels)]; } }, state: false },
  { name: 'F7 bulkWrite result methods', setup: seed, act: async (c) => { const r = await c.bulkWrite([{ insertOne: { document: { _id: 9 } } }]); return ['ok', 'isOk', 'getUpsertedIds'].map((m) => typeof r[m]); }, state: false },
  { name: 'F7 MongoBulkWriteError.result methods', setup: seed, act: async (c) => { try { await c.insertMany([{ _id: 1 }]); } catch (e) { return ['isOk', 'hasWriteErrors', 'getWriteErrors'].map((m) => typeof e.result?.[m]); } }, state: false },
  // F9 client
  { name: 'F9 client.db() without a name', act: (c, db, client) => client.db().databaseName, state: false },
  // F10 missing collection
  { name: 'F10 indexes() on missing collection', act: (c) => c.indexes(), state: false },
  { name: 'F10 listIndexes() on missing collection', act: (c) => c.listIndexes().toArray(), state: false },
  { name: 'F10 dropIndexes() on missing collection', act: (c) => c.dropIndexes(), state: false },
];
await runAll(cases, { only: process.argv[2], verbose: true });
```

Output of the run measured for this report (`mongod` 8.2.4, MangoDB at `dff242e`; 51 cases, `F9 use after close` is a placeholder for the separate probe described in F9):

```text
F1 deleteMany([])
    mongod: MongoServerError 14: BSON field 'delete.deletes.q' is the wrong type 'array', expected type | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"deletedCount":3} | state=[]
F1 updateOne([], $set)
    mongod: MongoServerError 14: BSON field 'update.updates.q' is the wrong type 'array', expected type | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":1,"modifiedCount":1,"upsertedCount":0,"upsertedId":nul | state=[{"_id":1,"a":1,"b":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F1 find([])
    mongod: MongoInvalidArgumentError: Query filter must be a plain object or ObjectId
    mango : [{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F1 deleteMany("x")
    mongod: MongoServerError 14: BSON field 'delete.deletes.q' is the wrong type 'string', expected typ | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"deletedCount":0} | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F1 replaceOne(f, [1])
    mongod: MongoServerError 14: Each element of the 'pipeline' array must be an object | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":1,"modifiedCount":1,"upsertedCount":0,"upsertedId":nul | state=[{"0":1,"_id":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F1 insertOne([{a:1}])
    mongod: MongoServerError 14: BSON field 'insert.documents.0' is the wrong type 'array', expected ty | state=[]
    mango : {"acknowledged":true,"insertedId":{"$oid":"<oid>"}} | state=[{"0":{"a":1},"_id":{"$oid":"<oid>"}}]
F1 insertOne(null)
    mongod: TypeError: Cannot read properties of null (reading '_id') | state=[]
    mango : {"acknowledged":true,"insertedId":{"$oid":"<oid>"}} | state=[{"_id":{"$oid":"<oid>"}}]
F1 insertMany({a:1})
    mongod: MongoInvalidArgumentError: Argument "docs" must be an array of documents | state=[]
    mango : {"acknowledged":true,"insertedCount":0,"insertedIds":{}} | state=[]
F1 insertMany([])
    mongod: MongoInvalidArgumentError: Invalid BulkOperation, Batch cannot be empty | state=[]
    mango : {"acknowledged":true,"insertedCount":0,"insertedIds":{}} | state=[]
F1 bulkWrite([])
    mongod: MongoInvalidArgumentError: Invalid BulkOperation, Batch cannot be empty | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"deletedCount":0,"insertedCount":0,"insertedIds":{},"matchedCount":0, | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F1 updateOne(f, null) (bare TypeError)
    mongod: MongoInvalidArgumentError: Document must be a valid JavaScript object | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : TypeError: Cannot convert undefined or null to object | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F1 aggregate({}) (bare TypeError)
    mongod: MongoInvalidArgumentError: Argument "pipeline" must be an array of aggregation stages
    mango : TypeError: pipeline is not iterable
F2 updateOne $incr (typo)
    mongod: MongoServerError 9: Unknown modifier: $incr. Expected a valid update modifier or pipeline- | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":1,"modifiedCount":0,"upsertedCount":0,"upsertedId":nul | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F2 updateMany $set + $bogus
    mongod: MongoServerError 9: Unknown modifier: $bogus. Expected a valid update modifier or pipeline | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":3,"modifiedCount":3,"upsertedCount":0,"upsertedId":nul | state=[{"_id":1,"a":1,"z":1},{"_id":2,"a":3,"z":1},{"_id":3,"a":2,"z":1}]
F2 updateOne $set + plain field
    mongod: MongoServerError 9: Unknown modifier: c. Expected a valid update modifier or pipeline-styl | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":1,"modifiedCount":1,"upsertedCount":0,"upsertedId":nul | state=[{"_id":1,"a":1,"b":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F2 updateOne $set: 5
    mongod: MongoServerError 9: Modifiers operate on fields but we found type int instead. For example | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":1,"modifiedCount":0,"upsertedCount":0,"upsertedId":nul | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F2 updateOne $set empty path
    mongod: MongoServerError 56: An empty update path is not valid. | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":1,"modifiedCount":1,"upsertedCount":0,"upsertedId":nul | state=[{"":5,"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F2 updateOne $set $-field
    mongod: MongoServerError 52: Plan executor error during update :: caused by :: The dollar ($) prefi | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":1,"modifiedCount":1,"upsertedCount":0,"upsertedId":nul | state=[{"$x":1,"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F2 updateOne conflicting paths
    mongod: MongoServerError 40: Updating the path 'a' would create a conflict at 'a' | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : TypeError: Cannot create property 'b' on number '1' | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F2 bulkWrite bad update 2nd op
    mongod: MongoBulkWriteError 9: Unknown modifier: $bogus. Expected a valid update modifier or pipeline | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2},{"_id":9}]
    mango : {"acknowledged":true,"deletedCount":0,"insertedCount":1,"insertedIds":{"0":9},"matchedCoun | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2},{"_id":9}]
F2 upsert _id mismatch
    mongod: MongoServerError 66: Plan executor error during update :: caused by :: Performing an update | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
    mango : {"acknowledged":true,"matchedCount":0,"modifiedCount":0,"upsertedCount":1,"upsertedId":100 | state=[{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2},{"_id":100}]
F3 sort(key, -1)
    mongod: [{"_id":2,"a":3},{"_id":3,"a":2},{"_id":1,"a":1}]
    mango : [{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F3 sort([[a,-1]])
    mongod: [{"_id":2,"a":3},{"_id":3,"a":2},{"_id":1,"a":1}]
    mango : [{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F3 find option sort pairs
    mongod: [{"_id":2,"a":3},{"_id":3,"a":2},{"_id":1,"a":1}]
    mango : [{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F3 findOne option sort pairs
    mongod: {"_id":2,"a":3}
    mango : {"_id":1,"a":1}
F3 findOneAndUpdate sort pairs
    mongod: {"_id":2,"a":3} | state=[{"_id":1,"a":1},{"_id":2,"a":3,"z":1},{"_id":3,"a":2}]
    mango : {"_id":1,"a":1} | state=[{"_id":1,"a":1,"z":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F3 sort Map
    mongod: [{"_id":2,"a":3},{"_id":3,"a":2},{"_id":1,"a":1}]
    mango : [{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F3 sort {a:2}
    mongod: MongoInvalidArgumentError: Invalid sort direction: 2
    mango : [{"_id":2,"a":3},{"_id":3,"a":2},{"_id":1,"a":1}]
F3 limit("x")
    mongod: MongoInvalidArgumentError: Operation "limit" requires an integer
    mango : []
F3 skip("x")
    mongod: MongoInvalidArgumentError: Operation "skip" requires an integer
    mango : [{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F3 projection "a"
    mongod: MongoServerError 14: Expected field projectionto be of type object
    mango : [{"_id":1,"a":1},{"_id":2,"a":3},{"_id":3,"a":2}]
F3 toArray twice
    mongod: 0
    mango : 3
F4 insertOne _id undefined
    mongod: {"acknowledged":true,"insertedId":{"$oid":"<oid>"}} | state=[{"_id":{"$oid":"<oid>"},"k":1}]
    mango : {"acknowledged":true,"insertedId":null} | state=[{"k":1}]
F4 insertOne _id null
    mongod: {"acknowledged":true,"insertedId":{"$oid":"<oid>"}} | state=[{"_id":{"$oid":"<oid>"},"k":1}]
    mango : {"acknowledged":true,"insertedId":null} | state=[{"_id":null,"k":1}]
F4 insertOne _id [1]
    mongod: MongoServerError 53: The '_id' value cannot be of type array | state=[]
    mango : {"acknowledged":true,"insertedId":[1]} | state=[{"_id":[1]}]
F4 insertOne _id /a/
    mongod: MongoServerError 53: The '_id' value cannot be of type regex | state=[]
    mango : {"acknowledged":true,"insertedId":{"$regularExpression":{"options":"","pattern":"a"}}} | state=[{"_id":{"$regularExpression":{"options":"","pattern":"a"}}}]
F5 createIndex("a")
    mongod: "a_1" | state=[{"key":{"_id":1},"name":"_id_","v":2},{"key":{"a":1},"name":"a_1","v":2}]
    mango : "0_a" | state=[{"key":{"_id":1},"name":"_id_","v":2},{"key":"a","name":"0_a","v":2}]
F5 createIndex([["a",1]])
    mongod: "a_1" | state=[{"key":{"_id":1},"name":"_id_","v":2},{"key":{"a":1},"name":"a_1","v":2}]
    mango : "0_a,1" | state=[{"key":{"_id":1},"name":"_id_","v":2},{"key":[["a",1]],"name":"0_a,1","v":2}]
F5 createIndex(Map)
    mongod: "a_1_b_-1" | state=[{"key":{"_id":1},"name":"_id_","v":2},{"key":{"a":1,"b":-1},"name":"a_1_b_-1","v":2}]
    mango : "" | state=[{"key":{"_id":1},"name":"_id_","v":2},{"key":{},"name":"","v":2}]
F5 createIndex({})
    mongod: MongoServerError 67: Error in specification { name: "", key: {} } :: caused by :: Index key | state=[{"key":{"_id":1},"name":"_id_","v":2}]
    mango : "" | state=[{"key":{"_id":1},"name":"_id_","v":2},{"key":{},"name":"","v":2}]
F5 createIndex(null) (bare TypeError)
    mongod: MongoServerError 67: Error in specification { name: "", key: {} } :: caused by :: Index key | state=[{"key":{"_id":1},"name":"_id_","v":2}]
    mango : TypeError: Cannot convert undefined or null to object | state=[{"key":{"_id":1},"name":"_id_","v":2}]
F7 dropIndex return
    mongod: {"nIndexesWas":2,"ok":1}
    mango : "<undefined>"
F7 dropIndexes return
    mongod: true
    mango : "<undefined>"
F7 dropDatabase return
    mongod: true
    mango : "<undefined>"
F7 error methods
    mongod: ["function",true]
    mango : ["undefined",false]
F7 bulkWrite result methods
    mongod: ["number","function","undefined"]
    mango : ["undefined","undefined","undefined"]
F7 MongoBulkWriteError.result methods
    mongod: ["function","function","function"]
    mango : ["undefined","undefined","undefined"]
F9 client.db() without a name
    mongod: "test"
    mango : MongoInvalidArgumentError: Database name must be a string
F10 indexes() on missing collection
    mongod: MongoServerError 26: ns does not exist: DB.c
    mango : [{"key":{"_id":1},"name":"_id_","v":2}]
F10 listIndexes() on missing collection
    mongod: MongoServerError 26: ns does not exist: DB.c
    mango : [{"key":{"_id":1},"name":"_id_","v":2}]
F10 dropIndexes() on missing collection
    mongod: false
    mango : "<undefined>"
```

The 973 probe cases in all (first-batch CRUD and bad-input matrix 101, option matrix 680, idempotency/admin/index 73, cursor and GridFS 58, error envelope and value types 36, sort/index/update validation 21, bulkWrite hint 4) used this harness; the 51 above are the curated subset that evidences the findings. After the second read, ten more cases with the same harness covered F15 (the three documents of F15; `find`/`findOne`/`distinct`/`sort`/`findOneAndUpdate` as written there) and F16. The option matrix's generator is `for (method × option) { name: method{option}, act: c => method(c, {[option]: value}) }`.

## Adversarial Second-Read

- **Tier:** 2, a fresh-context sub-agent given only the repo path and the report path (no conclusions, no ranking), told to verify any candidate by its own probe.
- **Question:** "What is the largest item in this window that this report missed or misfiled?"
- **outcome:** disagree
- **differed:** yes (the reader's largest item, F15, is not the report's top-ranked finding, F1)
- **disposition:** fixed in place (F15 and F16 added above, `finding-e51884ff` filed, `finding-3f476471` revised; all of it reproduced by the author before it was written down)

The reader's answer, in full:

> 1. **Largest missed item: a dotted path through an array of embedded documents resolves to only the first value.** This is the same root bug in `find` and `findOne` projection, `findOneAndX` projection, `distinct`, and `sort` with `-1`. The shared helper is `getValueByPath` (`src/document-utils.ts:406-409`), which returns the first value of `getValuesByPath`. It is called from `applyProjection` (`src/utils.ts:377`), `distinct` (`src/collection.ts:2570`) and the sort comparator. I probed it with a scratch differential script (mongod 8.2.4 against `dist/`). The report's own review (F3, Clean results) does not mention it.
>    - **Projection.** Given `{items:[{sku:'a',qty:1,p:9},{sku:'b',qty:2,p:8}]}`: `findOne({}, {projection:{'items.sku':1,_id:0}})` gives `{items:[{sku:'a'},{sku:'b'}]}` on mongod, then `{items:{sku:'a'}}` on MangoDB. The array collapses to one object and `b` is lost. `projection:{'items.p':0}` removes `p` from every element on mongod; MangoDB removes nothing. `findOneAndUpdate(..., {projection})` and aggregation `$project:{'items.sku':1}` fail the same way.
>    - **`distinct`.** `distinct('items.sku')` gives `['a','b']`, then `['a']`. `distinct('a.b')` over `[[{b:9}],…]` returns 9, which mongod does not (it does not enter nested arrays).
>    - **Sort.** With `{_id:1,a:[{b:1},{b:5}]}`, `{_id:2,a:[{b:3}]}`, `{_id:3,a:{b:4}}`, `sort({'a.b':-1})` gives ids `[1,3,2]`, then `[3,2,1]`. The aggregation `$sort` does the same. `findOneAndUpdate({}, …, {sort:{'a.b':-1}})` updates `_id 1`, then `_id 3`. This is a wrong-document write, the same harm the report ranks F3 High.
>    - **Docs.** `docs/areas/storage.md:35` says `getValueByPath` stays for `$project: {'a.b': 1}` and `$sort` keys. That is wrong for both. `docs/COMPATIBILITY.md` lists none of it as a deviation. The Code Quality review fixed the expression-path version of this (MAN-76), but the API-visible query and projection paths were left.
>
> 2. **F1 to F3.** I partly disagree. F1 to F3 are real and I reproduced their shape. The report calls F3 the largest silent-wrong-write item but misses this one. An array of subdocuments is far more common than an `[['a',-1]]` sort pair, so I rank my item at least level with F3 and above F2. F1 (`deleteMany([])`) is still the worst data-loss case. The top three are not wrong, but the list is incomplete at the top.
>
> 3. **Verdict.** A careful argument-validation review, but it probed only wrong-shaped inputs and never data-shape semantics (arrays of subdocuments) on the read paths, so it missed a High silent-wrong-result defect and called the option and result surface clean.
>
> 4. **Other items confirmed that the report lacks:** `find().project(...)` is a private TS method, but it is callable at runtime and returns a projected document, not a cursor; index options (a `2d` index `bits:16` is dropped from `indexes()`, `{'$**':1}` is reported with an extra `sparse:true`, a `collation` is echoed as given rather than expanded); `distinct` returns values in first-seen order where mongod returns BSON-sorted order; `indexExists` and `indexInformation` are absent (documented, not a finding); `Symbol.asyncDispose` on cursors is absent (already in F14).

Author's note on the answer: the reader's `distinct('a.b')`-over-nested-arrays and aggregation `$project`/`$sort` claims were not re-probed by the author (the stage form is `finding-3f476471`); every other claim in the answer was reproduced (probe `G1` and the F16 cases), and the "called the option and result surface clean" criticism is fair for the data-shape side: the option matrix and result-shape checks were exhaustive on verbs and arguments and did not vary the *documents*. The report's Clean results are therefore scoped to wrong-shaped arguments, options and result shapes, not to data-shape semantics of paths, which the document matcher and aggregation reports own.

