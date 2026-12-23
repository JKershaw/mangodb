# Comprehension-Debt Review: MangoDB (baseline, 2026-12-23)

Ticket MAN-102. Review-only: this report is the only file added. No code, config, secrets or other docs were changed, and no version bump or publish was done.

**Measured commit (full sha):** `fe50fe2248598caa1c86e5d31bfde022ac1e4533` (`main`, MAN-103 "prepare 0.3.0").
The brief was minted at `2c25d5968d49b29dc14e94689ec283e9ec4bd772`. The only change between the two is `CHANGELOG.md`, `package.json`, `package-lock.json` and `docs/areas/packaging.md`; `src/` and `test/` are identical, so every line number below holds at both.

**The question asked of each module:** could a cold reader change it without silently breaking an unstated constraint, working from the code, its header comments and nearby docs alone? A clean, legible module is a valid result and is listed as one.

## Summary

Prior reports in this series: none. `GET /api/proxy/periodicals` shows `comprehension-debt` as never dispatched, and `docs/reports/` held ten sibling reports, none on this subject. This is the baseline: every ledger row is `new`.

Most of the codebase is legible. The load-bearing storage modules (`key-state.ts`, `collection-file.ts`, `lock-registry.ts`, `gridfs.ts` `_commit`, `size-warning.ts`) state their rules beside the code, and the claims I checked were true. The debt falls into five shapes:

1. **One decision written in several places, stated in none.** The `_id`-as-identity rule is spelled six ways and three of them are wrong for a falsy or colliding `_id`. This is the only finding where the missing rationale has already produced data loss (rank 1).
2. **A constraint that exists only in a doc or a test, with no pointer from the module it governs.** The unconditional rewrite on a no-op write, the two-file stamp, the parse-time inventory that reads source text, the public-API switch that lives in a test (ranks 2, 4, 5 and 16).
3. **A rationale that is stated and false at HEAD.** Worse than none, because it tells the reader something untrue (ranks 6, 7, 8 and 11).
4. **A guard whose coverage is narrower than its header and docs say.** The regex guard checks string patterns only; a native `RegExp` operand is never checked (rank 3, found by the second read).
5. **Unmapped source with no area note to hold rationale.** about 70% of `src/` lines (21,732 of 31,105 when the Drift review counted) sit in no area (`finding-80771525`), so the lessons that explain them sit in notes the reader is never routed to.

Ticket ids are not the debt. `src/` holds 88 `MAN-nn` references in 38 files and 8 distinct `finding-xxxxxxxx` ids in 7 files; almost all are paraphrased beside the constraint they name, and none of the five readers found a bare id beside non-obvious behaviour.

Records written: 12 new findings and 9 revised (21 in all, listed in the ledger). Nothing is for the person (no live secret, nothing about their own systems). One larger tidy is recorded (the `aggregation` and `query` areas, on `finding-80771525`).

## Findings, ranked

Severity is by risk: critical path (storage, locks, key state, index staleness, the parse rule) and churn (`collection.ts` 27 commits, `aggregation/cursor.ts` 18, `index-manager.ts` 14, `errors.ts` 12, `query-matcher.ts` 11 since 2026-12-01) outrank quiet corners. "Breaks / blocks / safety" is the filing test from the brief.

| Rank | Severity | Area | Module | Finding | Breaks / blocks / safety | Record |
|---|---|---|---|---|---|---|
| 1 | High | storage (+ indexes) | `collection.ts`, `index-manager.ts` | The `_id` identity rule is spelled six ways (`String(id)` keys that collide; presence tested as `!== undefined`, truthiness, or `!docId`) and stated only at one site. Verified: `findOneAndReplace({_id:0},…)` stores a document with no `_id`; `findOneAndDelete({_id:0})` throws; `replaceOne` slips past a unique index when `_id: 1` and `_id: '1'` collide. | Breaks (data loss) | new `finding-a6b7ed04` |
| 2 | High | storage | `collection.ts` | The unconditional rewrite in `deleteOne`/`deleteMany` (and `updateLocked` for matched-but-unchanged targets) is load-bearing (cuts a torn tail, converts a legacy file) and the code does not say so; the Performance report recommends removing it. It also makes `deleteOne` on a missing collection create an empty one (verified: `listCollections` then lists it), which no doc lists. | Safety | new `finding-5804880a` |
| 3 | High | errors (+ unmapped) | `regex-guard.ts`, `query-matcher.ts` | The regex guard runs only inside `compileRegex`. A native `RegExp` operand (`{s: /re/}`, `{$regex: /re/}`, `{$in: [/re/]}`) skips it: `^(a+)+$` is refused as a string in 1 ms and runs 1.5 s (exponential) as a `RegExp`. The header and COMPATIBILITY's three listed limits do not mention it. Found by the second read. | Safety (event-loop hang) | new `finding-2f788fde` |
| 4 | High | storage + indexes | `collection.ts`, `index-manager.ts` | The stamp deliberately includes the index metadata file; that mismatch is the only thing that rebuilds index data and unique key state after `createIndex`/`dropIndex`. A comment suggests `clearIndexData` does it. `ensureBuiltFor`'s precondition is stated only on the other side. | Safety (a unique index silently unenforced) | revised `finding-78dcff74` |
| 5 | Medium | unmapped (`query-matcher.ts` etc.) | five modules | Adding a query operator, stage, window function or update operator: the checklist is unstated and a miss is silent. `parse-time-inventory.ts` reads `query-matcher.ts` and `cursor.ts` as text; `prepareStage` has no `default`; the tripwire cannot catch an operator with no parse function (the header says it does). | Blocks work | new `finding-6bbf52fd` |
| 6 | Medium | unmapped | `query-matcher.ts` | The argument-check header (:936-940) is false: aggregation `$match` is prepared at the command, and five top-level keys have no evaluator copy. | Blocks work | revised `finding-9247e3ce` |
| 7 | Medium | unmapped (+ errors note) | `parse-tripwire.ts`, `index-manager.ts` | The header says a stored `partialFilterExpression` "is validated when the index is created". It is not. This hides why the tripwire is test-only and why `markPreparedDeep` exists. | Blocks work | new `finding-86d83f28` |
| 8 | Medium | unmapped (+ storage note) | `bson-types.ts`, `operators/comparison.ts`, `array.ts` | "The one BSON order … there is no second table" is false: aggregation comparisons and `$sortArray` use `compareValues`, which is NaN across types and for arrays. | Breaks (known) | revised `finding-b166fb53` |
| 9 | Medium | unmapped | `aggregation/cursor.ts` | `$bucket` with string boundaries puts every document in `default`; `$bucketAuto` sorts only numbers; window `range` ignores `unit`; Decimal128 is ignored by accumulators. Recorded nowhere a reader of `cursor.ts` reaches. | Breaks (silent wrong result) | new `finding-3f94036c` |
| 10 | Medium | unmapped | `aggregation/cursor.ts` | `$lookup let` substitution is textual and not scope-aware while the comments call it data; `$merge.let` is parsed and never applied. | Breaks (known) | revised `finding-5d6cdaa3` |
| 11 | Medium | unmapped | `cursor.ts`, `system-vars.ts`, `operand.ts` | Three false comments on system variables: `$$NOW` "shared" (each sub-pipeline takes its own), `$$REMOVE` "excluded" (a Symbol leaks into `$project`), `CURRENT` "may be rebound" (field paths ignore it). | Breaks | new `finding-e29a9566` |
| 12 | Medium | indexes | `index-manager.ts` | An index option lives in five hand-kept lists; `language_override` is whitelisted and never persisted (verified). | Breaks (minor) | new `finding-72da4d97` |
| 13 | Medium-low | unmapped | `aggregation/cursor.ts`, `accumulators.ts` | Header says window code runs the one accumulator engine; `$count`/`$first`/`$last` are hand-written, and a window function missing from `windowFunctionExpressions` is silently never walked. | Blocks work | revised `finding-2b29dab6` |
| 14 | Medium-low | unmapped | `aggregation/cursor.ts` | `$sortByCount` says "Equivalent to `$group`" and keys with `JSON.stringify` (ObjectId and its hex string merge). | Breaks (known) | revised `finding-48924c1c` |
| 15 | Low-medium | indexes | `index-manager.ts`, `query-analyzer.ts` | Five small constraint-notes: the operand-type procedure, the "skip special index types" guard, the wildcard `regular` test, sparse spelled twice, `collectWriteErrors` mutating caller-owned state. | Blocks work | new `finding-25643067` |
| 16 | Low-medium | docs | `docs/areas/docs.md`, `CLAUDE.md` (code: `collection.ts`, `db.ts`, `gridfs.ts`) | The `@internal`/`_`/`private` rule that decides what is public API exists only in `compatibility-surface.test.ts`. | Blocks work | new `finding-2401561a` |
| 17 | Low-medium | test-harness (+ docs) | `fuzz/config.ts`, `ci.yml`, `test-harness.ts` | `FUZZ_RUNS` is ignored under `CI=true`; "only one job sets `FUZZ_ALLOW_SKIP`" is false (two do); `_fuzz_` databases fall outside the `_mtest_` sweep. | Blocks work | new `finding-cc13b81f` |
| 18 | Low-medium | storage | `update-operators.ts` | Positional paths are resolved by six operators only; `$pop` on `m.$[]` leaves the document unchanged. Server behaviour not probed. | Possible break | new `finding-744df229` |
| 19 | Low-medium | storage | `collection.ts` | `storage.md:34` says replace-upserts use `withGeneratedId`; `replaceUpsertDocument` calls `new ObjectId()`. | Blocks work | revised `finding-fdfc4871` |
| 20 | Low | unmapped | `src/` comments | The offsite-reference count and what it means (see below). | none | revised `finding-8d53fd9b` |
| 21 | Low (larger tidy) | registry | `docs/areas/areas.json` | Size of move: an `aggregation` and a `query` area, so the notes that hold the rationale are reachable. | none | revised `finding-80771525` |

### What the module-altitude reading adds

- **Against `finding-8d53fd9b` (ids in comments):** the ids are not the debt. The debt is rationale held in an area note the reader is never routed to (rank 21).
- **Against `finding-78dcff74` (staleness rule split):** the finding named the split; this adds the constraint that makes it dangerous (the stamp covers two files on purpose) and the false comment at `index-manager.ts:977`.
- **Against `finding-9247e3ce`, `finding-b166fb53`, `finding-5d6cdaa3`:** each already records the defect; each is revised because a header or comment elsewhere says the opposite, so a reader trusting the code's own words is misled.

## Concrete changes tried, by the three required paths

- **Write path (add a write verb in `collection.ts`).** A cold reader learns take-out/put-back from `key-state.ts`, the append/rewrite split from `collection-file.ts`, and the lock order from `lock-registry.ts`. They do not learn: how to key an `_id` (rank 1), that an unconditional rewrite is required (rank 2), or that `bulkOpDocument` and `options.ts` must also learn any new bulk field (`storage.md:38`, `collection.ts:211-251`; low, not filed on its own).
- **Index staleness (add an index option; change the stamp).** The option touches five lists (rank 12). The stamp rule is split four ways: composed at `collection.ts:606-625`, rebuilt at `index-manager.ts:412-487`, no-`await` rule at `collection.ts:758-766`, "own writes need no incremental update" only in `indexes.md:7` (rank 4).
- **Parse-at-the-command (add one operator; add one stage).** An expression operator is well served: `operators/index.ts` and `parse.ts` state the contract, and 134 of 134 operators have a parse function. A query operator or a stage is not: the checklist is spread over five sites (rank 5). The shape of the rule is recoverable only for expression operators.

## Not filed, below the bar

Each is a single wrong or missing sentence (the Documentation Review's remit), already on the backlog, or has no plausible change that breaks something. Listed so a later run does not rediscover them.

- Single wrong sentences: `cursor.ts:273-275` says `hint` "forces the query to use a specific index" (it is validated and used only for `$natural`); `docs/COMPATIBILITY.md:271` says `countDocuments` uses an index (it streams a scan); `errors.ts:412-431` `BadHintError` example catches a class nothing throws; `schema/validator.ts:120-127` over-claims that every `pattern` is well-formed at the command; `gap-fill.ts:4` and `partition.ts:4-5` name callers that do not exist; `aggregation/cursor.ts:549-553` cites an `$unset` example that is listed.
- Already filed: `expression.ts:28-30` `$$CLUSTER_TIME` comment (`finding-cf32d3d2`); `$graphLookup` never terminating on a cycle (`finding-75b881df`); stacked doc comments in `cursor.ts` (`finding-30e26405`, `finding-836a7a0f`); `idFromFilter` duplicates upsert inference (`finding-efdc6f35`; the extra point that the divergence is a defect, not server fidelity, is stated only as "MAN-71's to unify").
- Low, no plausible breaking change, or a gap documented elsewhere: `toArray()` staying a full read is the oracle for the streamed path (`cursor.ts`, `cursor-streaming.test.ts`); `MangoCollection` must be built with `this.options` at four sites or the size warning ignores a silenced client (`size-warning.ts:43-47`, tests cover current sites); `db.stats()` swallows a parse failure and counts 0 documents (`db.ts:263-267`, best-effort, no data effect); `index.ts` has no stated principle for what is exported; `update-pipeline.ts:20-31` `markCommandLevel` (never by code) is stated only in `errors.md`; `options.ts` `HONOURED_OPTIONS` has no test that a listed option has an effect; `query-matcher.ts:923` strips `u` from regex options with no why; `$bucket`'s final sort is what places `default` by value (comment says "for consistent output"); `String(id)` as an unique-key identity (`index-manager.ts:1214`) uses `valueKey`, not `compare` equality (unprobed against a server); the `$indexOfArrayrequires` server typo (`array.ts:583`) has no note at the throw site (pinned by `operators-array-object.test.ts:259-283`).
- Cited, not re-derived: `finding-80771525` and `finding-0a68464c` (unmapped tree, `lock-registry.ts`); `finding-c56eeb15`, `finding-a8817b70` (a rule written in several places); `finding-30e26405`, `finding-836a7a0f`; the performance report's cost findings (rewrite-on-write, key-state cold build, the full read before an index lookup).

## Clean list

Modules read and found legible, with the one-line reason. A "claim verified" note means I (or the reader, then I) checked the header's statement against the code.

| Module | Why it is clean |
|---|---|
| `src/key-state.ts` | Header states take/put/discard, the stamp, the LRU cap and rebuild. Verified: the discard sites it lists (`collection.ts:631, 663, 2794, 2916-2917`, `db.ts:144`) and that a throw never puts state back (`appendDocuments`, `:1249-1261`). |
| `src/collection-file.ts` | Grammar, snapshot and `appending` window, `ensureRecovered`, append step order and rollback are explained at the code. Verified the stamp sentence (`:481-485`) and that `streamStoredEntries` is the only parser. |
| `src/lock-registry.ts`, `src/mutex.ts` | Verified: keys sorted (`:86`), `bucket:` before `file:`, entries deleted at zero users (`:77`), `Mutex` used only by the registry, `dropDatabase` uses `activeFileLockKeysUnder`, the in-process-only limit is stated. |
| `src/gridfs.ts` | `_commit` header states insert-then-move, why, the accepted window and the lock order; the lock-order claim checked. |
| `src/size-warning.ts` | No I/O, silenced handle never consumes the warning, 10,000 threshold pinned by a test; the four report sites exist. |
| `src/storage-paths.ts`, `src/stream-json.ts` | Self-contained; "no write path produces this format" holds. |
| `src/client.ts`, `src/types.ts` | Nothing to flag (types are declarative). |
| `src/cursor.ts` | Validation order, skip/limit/sort order and the "materialize is always correct" note are stated. The `hint` sentence is below the bar (above). |
| `src/collection.ts` (rest) | The key-state interplay is legible: recovery precedes the stamp (`:1218`), the staged count (`:1252`), the no-`await` claim (`:758-760`, true), `streamDocuments` lock-free (`:553-558`, true), `runUpdate`/`prepareUpdate` order (`:491-495`, `:1767-1772`). The debt in this file is ranks 1, 2, 4, 19. |
| `src/index-keys.ts` | Header says why it is not `getValuesByPath`; each branch (empty array, nested arrays, positional pairing, 171) is commented. No area (`finding-a7dde9d3`). |
| `src/query-analyzer.ts` (rest) | Plan and superset header, `null` equality-only rule, top-level-only planning, sparse and partial skip reasons all true. |
| `src/index-manager.ts` (`lookup`, `builtStamp`, `builtIndexInfos`, `addStoredKeys`) | Superset and own-type comments match code; the `ensureBuiltFor` sync-check doc is honoured by `collection.ts:761-770`. |
| `src/parse-tripwire.ts` (mechanics) | Opt-in env flag, WeakSet, exit failure so a `catch` cannot hide a trip, "do not mark a user's object". Only the one sentence at :16-17 is false (rank 7). |
| `src/regex-guard.ts` (the module itself) | Header verified for what the guard does: traced `((a+)b)*`, `(x+x+)+y`, `(\d+,)*`; it says it does not catch `(a|a)+$` or `(a|aa)+$` and the code has no alternation handling. It is clean as a module; its call sites are not: a native `RegExp` operand never reaches it (rank 3), a limit neither the header nor COMPATIBILITY lists. |
| `src/options.ts` | Header verified: every `HONOURED_OPTIONS` key has a `validateOptions` call; the compatibility test exists. There is no collection-level option (the brief's phrase does not match the code; the list is per method). |
| `src/bson-types.ts` (classifier) | The "one classifier" rule is stated and enforced: no `instanceof ObjectId/Binary/Decimal128/Long` outside it, and `bson-predicates.test.ts` pins it. Only the order claim is false (rank 8). |
| `src/bson-format.ts`, `src/utils.ts`, `src/document-utils.ts` | Own-field-only reads and writes go through `setOwn`/`getOwn`/`deleteValueByPath` with the rule stated at `document-utils.ts:283-294`; serialization forms and the key-order rule are commented; `schemaValuesEqual` carries its rationale in place. |
| `src/errors.ts` | `codeNameFor`, `Location<code>`, `UnsafeRegexError`, `UnsupportedOptionError`, `MongoBulkWriteError` state their why. Only the `BadHintError` example is wrong (below the bar). |
| `src/aggregation/parse.ts`, `stage-specs.ts` (head), `stage-errors.ts` | Error-ordering and precedence rules stated and match (`wrapStageError`, `finalError`); `parsers` and `operators` have identical key sets (134 each, diffed). |
| `src/aggregation/operators/index.ts` | Contract matches code except the tripwire sentence (rank 5); `constantOperand` used only by `$setField`; `binds` goes through `bound` in `$let`/`$map`/`$filter`/`$reduce`. |
| `src/aggregation/operators/accumulators.ts`, `accumulators.ts` | `parseAccumulator` rule order (40237 before 15952; `$count` 14 in group, 9 in window) and the NaN window exception are true; only the "one engine" over-claim (rank 13). |
| `src/aggregation/densify.ts` | A model of rationale: three-step rule, bounds, `addDateStep` drift and empty-input grid all match; `finding-beb950ce` is fully paraphrased. |
| `src/aggregation/date-string.ts`, `date-utils.ts`, `operators/date.ts` | The timelib rule-for-rule constraint, tie-break ordering, 241 text selection and `addMonths` clamping are stated; callers verified. |
| `src/aggregation/field-path.ts` | Best example of a constraint note in the directory. |
| `src/aggregation/operators/*` (arithmetic, array, string, type-conversion, trigonometry, conditional, comparison parse half, object) | Operator-by-operator, self-evident; version notes (8.2/8.3), the regex guard and `compileRegex` why are stated where needed. Debt only where an operator departs from the obvious (ranks 8, 11). |
| `src/aggregation/traverse.ts`, `helpers.ts`, `index.ts`, `types.ts`, `partition.ts`, `system-vars.ts` (apart from rank 11) | Self-evident. |
| `src/aggregation/cursor.ts` (rest) | Constraint comments present where it matters (`$merge` pre-resolution, `$out`/`$merge` lock notes with MAN-61 paraphrased, `$stdDev` window NaN, `finalError` uses). |
| `src/geo/*` | Quiet corner, clean. The `distance.ts` "one place" claim holds (two callers) and the polygon-containment limit is stated. |
| `src/schema/validator.ts`, `src/update-pipeline.ts` | Legible apart from the single sentences above. |
| `test/test-harness.ts`, `test/helpers/stored-file.ts` | Header covers the `MONGODB_URI` switch and the independent-reader purpose. (`stored-file.ts` says "every committed part" where the code takes every `{` line, which counts uncommitted torn-tail documents; current tests do not depend on it.) |
| `test/integration/errors/parse-time-*` (headers), `test/unit/own-bson.test.ts`, `package-manifest.test.ts`, `compatibility-options.test.ts` | Headers carry the "why" (never edit expected without re-probing; the options pin). |
| `.github/workflows/ci.yml` | `test-bson7`, `EXPECT_BSON_MAJOR`, the `mongo:8.3` pin, SHA pinning and the schedule comment are each explained inline or in `test-harness.md`, and guarded by `ci-workflow.test.ts`. Coverage floors (85/80/85) sit well below measured (about 94%). The two statements about `FUZZ_ALLOW_SKIP`/`FUZZ_RUNS` are rank 17. |
| `.husky/pre-commit`, `package.json`, `tsconfig*.json`, `eslint.config.js` | The hook runs `precommit` which runs `typecheck` (stated in `CLAUDE.md`); `prepare`/`exports.default`/`files` are explained in `packaging.md` and pinned by `package-manifest.test.ts`; removing `allowImportingTsExtensions` or `rewriteRelativeImportExtensions` fails the build loudly. Lint not in CI: `finding-c45c58ff`. |
| `dist/` | Untracked (`git ls-files dist` is empty; ignored at `.gitignore:2`). Stale (built 20 Dec, 16 files short of `src/`), and its only consumer is `npm run test:types`; `CLAUDE.md:19` says build first and `packaging.md:7` says why `prepare` builds it. Fails loudly. Not filed. |
| Dual-target rule in `src/` | `src/` never mentions `MONGODB_URI`. The load-bearing places carry it: `operators/index.ts:44-49` (oracle rows first), `stage-specs.ts:10` ("CI's mongo:8.3 is the oracle"), `errors.ts:288,437`, and `CLAUDE.md` (auto-loaded). About 27 test files skip under `isMongoDBMode()`, each with a stated reason. |

### Counts and searches (repeatable)

- Offsite-reference net: `grep -rnoE "MAN-[0-9]+" src | wc -l` is **88** in **38** files; `grep -rnoE "finding-[0-9a-f]{8}" src` gives **8** distinct ids in **7** files (`beb950ce` `densify.ts`, `b166fb53` `document-utils.ts` x2, `cc7a0aa7` `index-manager.ts` and `parse-tripwire.ts`, `86f19d93` `options.ts`, `3ee5bf5a` `regex-guard.ts`, `1d9d7d93` `update-pipeline.ts`). Sorted: every reference sits beside a paraphrase of its constraint except two weak ones (`update-operators.ts:1026` "MAN-71's to unify", `parse-tripwire.ts:12` "the piece of MAN-47") and one whose paraphrase is false (`parse-tripwire.ts:17`, rank 7).
- Marker net: `grep -rnE "TODO|FIXME|HACK|XXX" src test` finds **0**. That is not evidence of clarity.
- Churn: `git log --since=2026-12-01 --name-only --pretty=format: -- src | sort | uniq -c | sort -rn` gives `collection.ts` 27, `aggregation/cursor.ts` 18, `index-manager.ts` 14, `errors.ts` 12, `query-matcher.ts` 11, `aggregation/stage-errors.ts` 10, `db.ts` 9.
- Module universe: `git ls-files src` is 67 files; each is in the clean list, a finding or the not-reached list.

## Not reached, and why

- **Operator bodies** in `array.ts`, `string.ts`, `type-conversion.ts`, `arithmetic.ts`, `operators/date.ts` (outside the cited regions), `date-string.ts` rule bodies (lines 140-956) and `geo/calculations.ts`, `shapes.ts`, `geometry.ts`: read for headers, comments and targeted behaviour checks, not line by line. These are the self-evident, quiet corners; the second read is the net for anything read too quickly there.
- **`stage-specs.ts` after line 60** and **`stage-errors.ts` after `wrapStageError`**.
- **`test/`** (159 files in 20 directories): only the rationale-bearing ones listed in the clean list were read. The oracle row data (`parse-time-oracle-rows.ts`, 5000+ lines) and the generated JSON tables were read for headers only. No suite was run for this review.
- **Server comparison.** No claim here was compared against a real `mongod` unless stated; "the server does X" rests on the code's own comments and the docs. Where a finding depends on server behaviour (rank 18) it says so.
- **Docs read in part:** `COMPATIBILITY.md` (Deviations, index, MangoDB-only), `EDGE-CASES.md` (concurrency).

## Ledger

For a later run to diff. Every row is `new` (baseline). "Where it lives" is where the constraint is stated today.

| Module | State | The constraint | Where it lives today | Finding |
|---|---|---|---|---|
| `collection.ts` (`_id` keying) | new | An `_id` is identified by `idsEqual`, present when `!== undefined`; `String(id)` only narrows candidates | one comment (`:2122-2123`), `storage.md:7` | `finding-a6b7ed04` |
| `regex-guard.ts` call sites (`query-matcher.ts` `toRegExp`, `parseRegexOperand`) | new | The guard checks string patterns only; a native `RegExp` operand is unchecked and a fix must guard `.source` and keep the object (its flags live on it) | nowhere | `finding-2f788fde` |
| `collection.ts` (write sites) | new | An unconditional rewrite converts a legacy file, cuts a torn tail and (as a side effect) creates the collection on a delete | `storage.md:17`, `MIGRATION.md:331` | `finding-5804880a` |
| `collection.ts` / `index-manager.ts` (stamp) | new | The stamp covers data and index files; every write changes ino, size or mtimeNs; stamp and documents come from `readDocumentsWithStamp` | `key-state.ts:6-12`, `storage.md:30,33`, `indexes.md:7-8` | `finding-78dcff74` |
| `query-matcher.ts` (argument checks) | new | Top-level `$text/$where/$sampleRate/$alwaysTrue/$alwaysFalse` are checked by the walk only; aggregation `$match` is prepared | false header `:936-942`; true text `:1246-1248` | `finding-9247e3ce` |
| `parse-tripwire.ts` | new | A stored partial filter is unparsed at creation, so the tripwire is test-only and `markPreparedDeep` exempts it | false sentence `:16-17`; true at `index-manager.ts:1152-1154`, `COMPATIBILITY.md:686-688` | `finding-86d83f28` |
| `query-matcher.ts`, `cursor.ts`, `stage-specs.ts`, `operators/index.ts`, `update-operators.ts` (adding an operator or stage) | new | Five registration sites; the inventory reads literals as text; no-case means lazy parse | `errors.md`, `parse-time-inventory.ts` | `finding-6bbf52fd` |
| `bson-types.ts`, `comparison.ts`, `array.ts` | new | Aggregation comparison is `compareValues` (NaN across types and for arrays), not `compare` | `document-utils.ts:525-534` JSDoc | `finding-b166fb53` |
| `aggregation/cursor.ts` (`$lookup`, `$merge`) | new | `let` is substituted as text, not scoped; `$merge.let` unapplied | `errors.md:40` (partly) | `finding-5d6cdaa3` |
| `aggregation/cursor.ts`, `system-vars.ts`, `operand.ts` | new | `$$NOW` per cursor; only `$setField` strips `$$REMOVE`; field paths read `doc` not `CURRENT` | nowhere (comments false) | `finding-e29a9566` |
| `aggregation/cursor.ts` (`$bucket`, `$bucketAuto`, window `range`) | new | Numeric-only; `unit` ignored on `range` | `storage.md:44` (two of four limits) | `finding-3f94036c` |
| `aggregation/cursor.ts` (window), `accumulators.ts` | new | `$count/$first/$last` hand-written; three lists to edit | `storage.md:44` | `finding-2b29dab6` |
| `aggregation/cursor.ts` (`$sortByCount`) | new | Group key is `valueKey`, not `JSON.stringify` | nowhere (comment claims equivalence) | `finding-48924c1c` |
| `index-manager.ts` (options) | new | An option is stored only if copied into `newIndex`; identity vs non-identifying mirrors codes 85/86 | `indexes.md:8` (key-affecting case only) | `finding-72da4d97` |
| `index-manager.ts`, `query-analyzer.ts` (notes) | new | Operand-type procedure; special-type skip is a correctness guard; wildcard and sparse reachability; caller owns `KeyState` | `indexes.md:15,21`, `key-state.ts:12-22` | `finding-25643067` |
| `compatibility-surface.test.ts` / `docs.md` | new | Public API = not `_`/`#`/`private`/`@internal` | the test header only | `finding-2401561a` |
| `test/fuzz/config.ts`, `ci.yml`, `test-harness.ts` | new | `CI=true` overrides `FUZZ_RUNS`; two jobs set `FUZZ_ALLOW_SKIP`; `_mtest_` is the only swept prefix | `config.ts`, `test-harness.md` (partly false) | `finding-cc13b81f` |
| `update-operators.ts` | new | Which operators resolve positional paths | nowhere | `finding-744df229` |
| `collection.ts` (`replaceUpsertDocument`) | new | Filter `_id` wins before a new ObjectId; `withGeneratedId` is not used here | `storage.md:34` (false) | `finding-fdfc4871` |
| `src/` ticket references | new | Keep an id only beside a paraphrase | `COMPATIBILITY.md`, headers | `finding-8d53fd9b` |
| `docs/areas/areas.json` | new | Rationale for unmapped modules is in notes the reader is not routed to | `errors.md`, `storage.md:43-50` | `finding-80771525` |
| `key-state.ts` | new (clean) | Take-out/put-back; uncertain write never puts it back; LRU at `MAX_RESIDENT_KEYS` | header | none |
| `collection-file.ts` | new (clean) | NDJSON grammar, torn-tail rule, legacy array read | header | none |
| `lock-registry.ts`, `mutex.ts` | new (clean) | One lock per file, in-process only, sorted keys | header, `storage.md` | none |
| `gridfs.ts` `_commit` | new (clean) | Insert-then-move order and the accepted window | header `:138-153` | none |
| `size-warning.ts`, `storage-paths.ts`, `stream-json.ts` | new (clean) | Count-only, once per file; name validation; legacy reader | headers | none |
| `regex-guard.ts` | new (clean) | Narrow guard; does not catch alternation | header, `COMPATIBILITY.md` | none |
| `options.ts` | new (clean) | `HONOURED_OPTIONS` is a promise the method acts on it | header, compatibility test | none |
| `bson-types.ts` (classifier) | new (clean) | One classifier; never `instanceof` | header, `bson-predicates.test.ts` | none |
| `aggregation/operators/index.ts`, `parse.ts` | new (clean, with rank 5 note) | Expression-operator parse contract | header | none |
| `dist/` | new (clean) | Untracked, built by `prepare`, consumed by `test:types` | `CLAUDE.md:19`, `packaging.md:7` | none |

## Adversarial Second-Read

- **Tier used:** Tier 2. A fresh-context sub-agent with no memory of the report-writing turn, given the repo path and the report file only, plus the single question below. It was not told any conclusion.
- **What it read:** the repo at `fe50fe2` with the report as it stood in the working tree before this section and the corrections below. It ran its own probes (`/private/tmp/claude-504/s/694676639266/scratchpad/second-read/`).
- **Question:** "What is the largest item in this window that this report missed or misfiled?"
- **outcome:** `disagree`
- **differed:** `yes` (the reader's own answer, the regex-guard bypass, differs from the report's top-ranked finding, the `_id` identity rule)
- **disposition:** `fixed in place`

**The reader's answer, in full.**

*Verdict.* Rank 1 holds up as the largest item the report filed. The largest thing it missed is a safety item: the regex guard does not cover native `RegExp` operands.

*(1) Largest miss or misfile: the regex guard has a bypass that the docs and the clean list hide.* The report put this in "Not filed" as "Low, no plausible breaking change". It also listed `regex-guard.ts` as clean, with the reason "COMPATIBILITY states the same limits". Neither holds up.

- The bypass. `src/query-matcher.ts:348` is `toRegExp`, and it returns a native `RegExp` unchecked: `value instanceof RegExp ? value : compileRegex(...)`. `:1088-1089` does the same for `$regex: /re/` with no `$options`. Only `compileRegex` (`:921-924`) calls `assertSafeRegex`. So native regexes in filter equality, `$regex` and `$in` never reach the guard.
- Inconsistent with the aggregation operators: `aggregation/operators/string.ts:335` sends a native `RegExp` through `compileRegex`, which is guarded.
- Probe, `^(a+)+$` against 26 `a` plus `!`: `{s: {$regex: '^(a+)+$'}}` (string) throws `UnsafeRegexError` 51091 in 1 ms; `$regexMatch` with a native `RegExp` throws 51111 in 43 ms; `{s: /^(a+)+$/}` is not refused and blocked the event loop 6.6 s; `{s: {$regex: /^(a+)+$/}}` 0.75 s; `{s: {$in: [/^(a+)+$/]}}` 0.68 s.
- Why the docs mislead. The `regex-guard.ts` header says it guards "a caller's `$regex`". `docs/COMPATIBILITY.md:544` and "Untrusted patterns" (`:549-570`) list exactly three limits (alternation, polynomial patterns, the false-positive shape); none is the native-`RegExp` bypass. `new RegExp(userInput)` is the idiom driver users reach for first.
- Change that goes wrong. A developer closes the hole by routing `toRegExp` or `:1089` through `compileRegex(pattern.source, '')`, which silently drops the `RegExp`'s own flags (`i`, `m`, `s`), probably why the shortcut passes the object through; the fix has to call `assertSafeRegex(re.source, 51091)` and keep the original object. Or a reader trusts the documented refusal and passes untrusted input as a `RegExp`, which hangs the process.
- Clears the bar: it touches safety, the constraint is stated nowhere, and it is not a single wrong sentence (two code sites bypass the guard and three docs imply full coverage).
- Where the note goes: the `regex-guard.ts` header ("native `RegExp` operands are not checked; a fix must guard `.source` and keep the object, because flags live on it") and a fourth bullet in "Untrusted patterns" in COMPATIBILITY.

*Runner-up, a cheaper undocumented consequence of the no-op rewrite.* The unconditional rewrite does more than the report listed. `deleteOne` and `deleteMany` on a collection that does not exist create an empty data file (probe: `listCollections()` then lists `ghost1` and `ghost2`). `findOneAndDelete` returns early on no match (`collection.ts:2254-2258`) and `updateLocked` returns early at `:1812`, so neither creates a collection. No doc lists this; the only related row is `COMPATIBILITY.md:427`, about `createIndex`. The rank 2 note should say that removing the rewrite also changes this behaviour.

*(2) Rank 1: AGREE, with one caveat.* Verified in a probe with `_id: 0`: `findOneAndReplace({_id:0}, {a:2})` leaves `[{a: 2}]`, a document with no `_id` (the `if (originalId)` truthiness test); `findOneAndDelete` throws "Cannot delete document without _id" (`:2272`); `replaceOne` and `findOneAndUpdate` handle `_id: 0` correctly. The finding is real, silent and destructive and the framing is right. The caveat is reach: it needs a falsy or colliding `_id`, which is rare. The regex bypass is reachable with ordinary driver idioms but costs a hang instead of data loss. Keep rank 1 first and place the regex finding around rank 3 to 4, above the Medium documentation-falsehood items.

*(3) Claims false at the cited line.* The `lock-registry.ts` clean-list row cited `:280` and `:271` but the file is 90 lines; the sort is at `:87` (`:86` for the `sort()` expression) and the delete at `:77`-`:79`. The `regex-guard.ts` clean-list reason ("COMPATIBILITY states the same limits") and the "Not filed" bullet ("no plausible breaking change") are contradicted by the probe. Rank 2's wording said `updateLocked` rewrites unconditionally; it returns before any write when nothing matches and there is no upsert (`:1812`), so only `deleteOne` and `deleteMany` are unconditional. Smaller line drift: `:1217` is `:1218` and `:1253` is `:1252`; the argument-check header spans `:936-940`.

**What I did with it (fixed in place).** I reproduced the bypass (1.5 s at 25 characters, refused in 1 ms as a string) and the ghost collection myself, then: filed `finding-2f788fde` (the bypass, safety, ranked 3, every later rank moved down one); revised `finding-5804880a` with the ghost-collection behaviour and the corrected `updateLocked` wording; moved `regex-guard.ts` out of the clean list as a call-site gap and removed the "Not filed" bullet; corrected the cited lines (`lock-registry.ts` `:86`/`:77`, `:1218`, `:1252`, `:936-940`); and added a ledger row. The reader's rank-1 agreement stands. The disagreement is recorded as `disagree` because the report as the reader saw it had misfiled a safety item as low and listed its module clean for a reason that was false.
