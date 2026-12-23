# Performance / Scale Review — 2026-12-23

Task: MAN-101. Review only: no code, config, docs or secrets changed beyond this report. No version bump, no publish. No follow-up task minted. (The operator note says "fix what this finds"; the task body scopes this run to measuring, this report and project findings, so the fixing happens downstream through the backlog, review and merge.)

**This is the baseline run.** The Performance / Scale Review has never run: `docs/reports/` holds nine sibling reports and none on performance, and the open project findings carry no earlier measurement (searched `perform`, `slow`, `memory`, `rewrite`, `scan`, `quadratic`, `cache`, `bulk`, `size-warning`; two records bear on it and are revised, see "Findings"). Nothing is compared and every ledger row is `new`. The nearest prior evidence is repo prose (the MAN-85 figures in `docs/areas/storage.md`), re-measured below as delta rows.

MangoDB is a library. There is no request surface, no endpoint, no tenant and no platform timeout, so "page latency" and "the platform ceiling" have no literal meaning. The surfaces are public driver calls, the ceilings are the project's own stated envelope and the failures users report (see "Ceilings used and why"), and the measurements are call latency, peak memory and file operations.

## Summary

At the documented scale (< 10,000 small documents) almost everything is fast: a warm `insertOne` costs 10 ms at every size from 100 to 100,000 documents, and reads cost 40 ms at 10,000 documents. The review found five things that are not fine **inside or without warning outside that envelope**, and a long list of results that are clean.

| # | Severity | Area | Finding | Trend |
|---|---|---|---|---|
| 1 | High (blocks work) | storage (`src/collection.ts`) | Every update, replace, delete and `bulkWrite` operation is its own lock, whole-collection load, rewrite, two fsyncs and rename. 600 sequential `updateOne` on 600 documents took **9.2–9.4 s**; the same 600 as one `bulkWrite` took **9.2–9.7 s** (no cheaper), and as one `updateMany` **30–42 ms** (about 300 times less). 1,000 parallel `updateOne` took 28.6 s. | new |
| 2 | High (crash, no warning) | storage (`src/collection.ts`, `src/key-state.ts`, `src/size-warning.ts`) | An `insertOne` is documented as loading no stored document. The first insert in a process, every insert after any update or delete, and every insert once a collection holds more than 1,000,000 keys load the **whole collection**. At 3.7 GB stored (40,000 documents of 100 KB) the first `insertOne` dies with V8 `FATAL ERROR: Reached heap limit` (SIGABRT, not catchable). The count-only size warning never fires for this shape. | revises `finding-499374e4` |
| 3 | High (blocks work) | unmapped (`src/aggregation/cursor.ts`), storage (`src/collection.ts` `_mergeOne`) | `$merge` costs 15–20 ms per document: 1,000 documents into a new collection took **20.2 s** (1,998 fsyncs, 141 MB read for a 258 KB file). | new |
| 4 | Medium | unmapped (`src/aggregation/cursor.ts`) | `$lookup` and `$graphLookup` are nested loops and ignore an index on the foreign field: `$lookup` 10,000 x 10,000 **6.8 s** (30,000 x 30,000 **65 s**), pipeline form 10,000 x 10,000 **35 s**, `$graphLookup` over a 10,000-deep chain **6.8 s**. | new |
| 5 | Medium | unmapped (`src/aggregation/cursor.ts`) | `$unwind` and `$setWindowFields` are quadratic in array length and in partition size: `$unwind` of 1,000 documents x 1,000-element arrays **11.3 s** and 456 MB; one-partition `$setWindowFields` over 10,000 documents **7.3 s**. | new |
| 6 | Medium | storage | Every read parses the whole collection: `findOne({_id})` is **40 ms at 10,000 documents**, 100 times slower than an unindexed `findOne` that hits early (0.4 ms), and an index gives no read speed-up. | revises `finding-89b46235` |
| 7 | Medium (touches safety) | errors (`src/regex-guard.ts`) | The regex guard refuses `(a+)+` and `(a*)*` but accepts `^(a\|a)+$` and `(a\|aa)+$`: a 26-character input costs **8.6 s** and it doubles with each added character, with the event loop blocked. | new |
| 8 | Low (docs) | docs | Figures and claims that are no longer true on `main`: "the next inserts cost the same at any size", "an insert loads no stored document", the count-only size trigger. Measured figures that still hold are listed. | folded into 2 and the ledger |
| 9 | Low | unmapped (`src/query-matcher.ts`) | `$in` and `$nin` scan the whole list for every document, so the cost is documents x list length and an index does not help: an unindexed `$in` with a list as long as the collection takes **0.33 s at 5,000, 1.2 s at 10,000 and 5.4 s at 20,000 documents**; a 100-value list takes 60 ms at 10,000. Found by the second read. | folded into 2 and the ledger |

**What is clean** (measured, not near a ceiling): warm insert cost at any size, `insertMany`, `findOne` with an early hit, all plain scans and counts to 100,000 documents (linear, 3.5 µs per document, flat memory), `$group`/`$sort`/`$facet`/`$bucket`/`$densify`/`$unionWith`/`$out` to 100,000 documents, index count and key cardinality, GridFS to 500 MB (memory flat), listing and dropping 1,000 collections, the `$jsonSchema` filter, the MAN-87..97 parse-at-the-command series (no per-call cost), `MANGODB_PARSE_TRIPWIRE` on versus off, `bson` 6 versus 7, and the lock under concurrent readers.

**The #52 report does not reproduce on `main`.** Documents of 1 MB, stored up to 2 GB, raised no `RangeError`: the failure moved to a fatal heap abort near 3.7 GB (finding 2). The published 0.2.0 was not measured at that size (see "Could not measure").

## Measured commit and environment

| Item | Value |
|---|---|
| Commit measured | `7ed94584d3862c48fe522d4521f803fdba6cbef4` (`origin/main` at the start and end of the run; `git log 7ed9458..origin/main` is empty). A throwaway clone, `npm ci`, `npm run build`; the review checkout's `node_modules` was not used |
| Build under test | `main`: NDJSON files and resident key state (CHANGELOG `[Unreleased]`). Rows marked "0.2.0" are the published `@jkershaw/mangodb@0.2.0` (whole-file JSON read/rewrite), installed once into an empty directory |
| OS / CPU / RAM | macOS 27.2.1, arm64, Apple M1 Max, 10 cores, 32 GiB |
| Disk | internal APFS SSD (`/dev/disk3s5`, Solid State: Yes), **a real disk, not tmpfs**; 926 GiB volume, 98% full, 16–21 GiB free during the run. Data directories were under the session scratchpad (`/private/tmp/...`), on that volume |
| Node | v25.9.0 (`engines` says `>=22`; Node 22 was **not** run for numbers) |
| `bson` | 6.10.4 (the lockfile's); 7.4.0 once, via `npm install --no-save bson@^7.4.0` in a clone |
| `MANGODB_PARSE_TRIPWIRE` | **unset** for every performance run (the harness deletes it from the child environment); set to `1` only for the on/off row and for `npm test` |
| Default V8 heap | not overridden. The abort in finding 2 reports `Mark-Compact 3184 (4175) MB`, so the limit here is about 4.1 GB |
| Machine idle? | **No.** This is a shared host: `uptime` showed load averages of 10.6 / 13.0 / 19.4 at one check and 17.4 / 14.7 / 19.3 at another, on 10 cores, from other sessions. See "Noise floor" |
| Document shape | `makeDoc(i)`: `_id: i` (integer), `i`, `grp`, `name`, `score`, `tags[3]`, `nested`, an 8-word `text` and a GeoJSON `loc`. **261 bytes per document stored** (26,120,728 bytes at 100,000). Byte-size runs add a `pad` string. Seed: `rng(i*2654435761+12345)`, fixed |

### Noise floor and method

`findOne({_id})` on a 100-document collection (a call that does almost nothing) ranged 0.80–1.46 ms over 14 samples; at 10,000 documents and above the min–max spread is about ±10–15% of the median; fsync-bound rows (10–12 ms) spread 9–18 ms with an occasional outlier. **A difference under about 15% is not a result in this report**, and the two cases where a first pass disagreed with a re-run are stated where they occur.

Every number comes from a child process per cell. Data is seeded once by a separate process (`insertMany`, 5,000-document batches, scaled down for large documents), then cloned with `cp -c` (APFS copy-on-write) for each child so every child opens a cold, unmodified directory. A child runs the operation 6–12 times at 100–10,000 documents and 3–4 times at 100,000 (1–2 for the byte ladder). **Cold** is the first repetition in a fresh process (key state, first read); **warm** is the median of the rest. Each cell was run in 3 children (2 at 100,000, 1 for byte ladders and joins), and the table gives the pooled warm median. Peak memory is `process.resourceUsage().maxRSS` of the measuring child (the seed ran in another process, so it does not inflate it). File operations come from wrappers on `node:fs`, `node:fs/promises` and `FileHandle.prototype`, loaded from outside the repo (`syncBuiltinESMExports`), counting opens, reads, writes, stats, renames, `fh.sync`/`datasync` and bytes.

The scripts are in the session scratchpad and are not committed (as the sibling reports' scripts are not). "How to repeat" below gives the commands and parameters.

## Ceilings used and why

There is no platform timeout. Each finding names one of these:

| Ceiling | What it is | Why it stands in |
|---|---|---|
| **C1** the documented envelope | "< 10,000 documents per collection" (`README.md`, `docs/COMPATIBILITY.md`, `docs/TROUBLESHOOTING.md`; `COLLECTION_SIZE_WARNING_THRESHOLD`, `src/size-warning.ts:25`, MAN-45) | The project's own promise. A path slow or failing **inside** it is a finding; slow only **above** it is an advisory note unless the user gets no signal or the call fails |
| **C2** GitHub #46 | about 600 documents, "minutes per import" | A real report from inside C1 (the `updateOne` x N shape) |
| **C3** GitHub #52 | about 550 MB collection, unrecoverable `RangeError` | A real report from outside C1 by count and, by bytes, inside no stated limit |
| **C4** `npm test` | `node --test` wall time (about 547 s per the Onboarding review) and the per-test budget | What a user of a test-suite library feels |
| **C5** one second per call | an interactive-feel line used only to rank rows inside C1 | Stated so the ranking is checkable; no document claims it |

## Scope audit

The ticket's list was a floor. The public surface was **enumerated by code** (`Object.getOwnPropertyNames` of `MangoCollection`, `MangoDb`, `MangoClient` and `GridFSBucket` prototypes; the harness prints them) and every public method that writes has a row in "Filesystem and memory" or in the vector tables. Examined beyond the ticket's list: `distinct`, `estimatedDocumentCount`, `$sample`, `$bucketAuto`, `$bucket`, `$text`, `$near`, `$regex` on 10,000 strings, `$in` with 100 values, `$jsonSchema` as a filter, nesting depth to 1,000, arrays to 10,000 elements (`$push`, `arrayFilters`, `$in`, multikey index), `$graphLookup`, `$unionWith`, `$facet`, `$densify`, `$out`, `rename`/`drop`/`dropDatabase`, many databases, idle memory across many collections, a `for await` scan against a waiting writer, repeated identical reads (the MAN-22 sizing), GridFS to 500 MB, and the suite wall time.

**Not a feature of this build, so not measured:** there is no `validator`/`createCollection` option (`db.createCollection` does not exist), so there is no per-write schema validation cost; `$jsonSchema` exists only as a query filter and was measured as one. There is no `writeConcern`/fsync option and no `watch`. `client.listDatabases` is not a method.

**Could not measure, or capability-gated:**

- **A MangoDB-versus-MongoDB comparison.** No `mongod` was run for performance (the Onboarding review used one for behaviour). Nothing here says MangoDB is faster or slower than a server.
- **A slow disk, or Linux.** One internal Apple SSD. fsync costs here (about 10 ms) are this machine's; CI's are unmeasured. `dtruss`/`strace` need elevated rights, so file operations come from `fs` wrappers; calls made through a native path outside `fs` would not be counted (none were seen).
- **Node 22.** Only Node 25.9.0 was used for numbers.
- **The published 0.2.0 at 550 MB.** Measured once at 1,000 and 10,000 small documents (table below); not at the #52 shape, so "does not reproduce" is a statement about `main` only.
- **Memory per key (MAN-85 "~86 bytes a key").** Not isolated: the first insert loads the whole collection (finding 2), so the 500,000-key run's 310–350 MB heap mixes documents and keys.
- **Hot-path cost of MAN-87..97 at scale.** Measured per call on a 1-document collection (negligible storage), not under a large `$in`/`$or`/deep expression. The series is clean per call (below).
- **An absolute "events per second" for any workload.** There is no workload to model.

**Window rule.** The closest sibling (Onboarding, `7ed9458`) is live HEAD: `git log 7ed9458..origin/main` is empty, so no file landed in the window. The hot-path work most relevant landed earlier, the parse-at-the-command series (MAN-87..97, `941dea3` onward), and was measured directly (see "Cost per heuristic").

**Lessons that bind this work.** `docs/areas/storage.md` (MAN-83/84/85: inserts append, everything else rewrites with temp file, fsync, rename, directory fsync; "O(1) warm" is the honest claim for key state): every one of those figures is a delta row below. `docs/areas/storage.md` (MAN-45: the size warning fires once per process per collection; a test needs a fresh folder): every cell used a fresh folder. `docs/areas/indexes.md` (MAN-54/64: a multikey index is never used by the planner): multikey is costed as an index build and a read that scans, not as an index win.

**Existing records.** Two open project findings bear on this and are revised with this run's numbers, not re-filed: `finding-499374e4` (size warning is count-only; it asked for "a measured figure") and `finding-89b46235` (indexed queries still materialise the whole collection). `finding-2c0447e0` (docs still describe the old write model) is related to finding 8 and is left as filed. `finding-75b881df` ($graphLookup never terminates when `connectFromField` equals `connectToField` on self-matching data) was not re-tested here.

## Vector 1 — per-call latency by collection size

`MANGODB_PARSE_TRIPWIRE` unset, build `main`, warm median in milliseconds, 261-byte documents. The growth column is from the 10,000 to 100,000 ratio (about 9 is linear, about 1 is constant, over 14 is super-linear), checked against the 100 and 1,000 columns.

| op (warm median ms) | 100 | 1k | 10k | 100k | 10k→100k ratio | growth |
|---|---|---|---|---|---|---|
| insertOne | 10.31 | 10.10 | 10.45 | 10.17 | 1.0 | constant |
| insertMany (100 docs) | 11.35 | 11.31 | 11.23 | 10.82 | 1.0 | constant |
| findOne `{_id}` | 1.00 | 4.38 | 39.75 | 360.23 | 9.1 | linear |
| findOne `{i: N-1}` (scan to the last) | 0.96 | 4.45 | 36.87 | 347.79 | 9.4 | linear |
| findOne `{i: 0}` (hit on the first) | - | 0.40 | 0.43 | 0.45 | 1.0 | constant |
| find `{}` `.toArray()` | 0.89 | 4.32 | 39.91 | 367.20 | 9.2 | linear |
| find `{grp:7}` | 1.03 | 4.37 | 40.60 | 370.08 | 9.1 | linear |
| find `.sort({score}).limit(10)` | 1.15 | 7.31 | 58.78 | 691.08 | 11.8 | linear |
| find `.sort.skip(10).limit(10)` | 1.26 | 7.01 | 63.01 | 700.58 | 11.1 | linear |
| find with projection `.limit(1)` | - | 4.34 | 39.80 | 369.19 | 9.3 | linear |
| find `{score: 500}` with an index on `score` | 1.08 | 4.11 | 39.97 | 373.34 | 9.3 | linear (**same as unindexed**) |
| find `$regex ^user1` | 1.08 | 4.63 | 41.85 | 384.48 | 9.2 | linear |
| find `_id $in` (100 values) | 1.54 | 6.21 | 52.72 | 490.95 | 9.3 | linear |
| find `$text` (text index built) | - | 5.78 | 51.10 | 463.50 | 9.1 | linear |
| find `$near` (2dsphere built) | - | 4.44 | 40.99 | 379.01 | 9.2 | linear |
| countDocuments `{}` | 0.82 | 4.13 | 39.23 | 349.85 | 8.9 | linear |
| countDocuments `{grp:7}` | 0.96 | 4.36 | 38.42 | 351.59 | 9.2 | linear |
| estimatedDocumentCount | 0.35 | 0.89 | 5.72 | 53.69 | 9.4 | linear (reads the file, see below) |
| distinct `grp` | 0.83 | 4.36 | 40.34 | 361.64 | 9.0 | linear |
| updateOne `{_id}` | 11.99 | 19.83 | 89.45 | 758.27 | 8.5 | linear |
| updateOne `{i}` (unindexed) | 11.88 | 19.11 | 90.07 | 750.04 | 8.3 | linear |
| updateMany `{grp}` (1% of docs) | 12.02 | 19.10 | 92.57 | 766.18 | 8.3 | linear |
| replaceOne | 12.13 | 18.52 | 89.01 | 751.26 | 8.4 | linear |
| deleteOne | 12.06 | 18.66 | 86.81 | 717.42 | 8.3 | linear |
| deleteMany `{grp}` | 11.87 | 19.00 | 85.33 | 708.75 | 8.3 | linear |
| findOneAndUpdate | 12.09 | 19.84 | 89.37 | 769.86 | 8.6 | linear |
| bulkWrite, 10 updateOne | 115.02 | 182.96 | 843.80 | 7418.42 | 8.8 | linear (10 x a rewrite) |
| bulkWrite, 10 insertOne | 100.00 | 97.97 | 99.96 | 103.92 | 1.0 | constant (10 x an append) |
| createIndex `score` | 1.74 | 5.20 | 40.06 | 360.77 | 9.0 | linear |
| createIndex unique `i` | 2.16 | 7.30 | 54.51 | 452.18 | 8.3 | linear |
| createIndex multikey `tags` | 1.81 | 5.27 | 39.40 | 357.92 | 9.1 | linear |
| createIndex `text` | 1.89 | 5.22 | 39.65 | 356.09 | 9.0 | linear |
| createIndex `2dsphere` | 1.98 | 5.15 | 39.79 | 367.95 | 9.2 | linear |
| aggregate `$group` | 1.09 | 5.04 | 48.70 | 428.90 | 8.8 | linear |
| aggregate `$sort`+`$limit` | 1.05 | 7.03 | 59.80 | 677.16 | 11.3 | linear |
| aggregate `$match`+`$project` | 0.96 | 4.53 | 43.24 | 397.54 | 9.2 | linear |
| aggregate `$sample` | 0.86 | 4.34 | 39.62 | 370.61 | 9.4 | linear |
| aggregate `$bucketAuto` | 1.08 | 4.75 | 46.85 | 443.48 | 9.5 | linear |
| aggregate `$unwind`(3 tags)+`$group` | 2.38 | 12.14 | 112.55 | 1081.02 | 9.6 | linear |
| aggregate `$facet` | 1.24 | 5.16 | 50.21 | 442.08 | 8.8 | linear |
| aggregate `$setWindowFields` (100 partitions: `grp` is `i % 100`, so 1,000 documents each at 100,000) | 1.57 | 9.69 | 194.58 | 11626.60 | **59.8** | **super-linear** (finding 5) |
| `for await` over `find({})` | 0.99 | 4.49 | 41.57 | 375.34 | 9.0 | linear |
| cursor `next()` then `close()` | 0.33 | 0.37 | 0.45 | 0.37 | 0.8 | constant |

Reading the table:

- **Reads and writes are two straight lines.** A read costs about 3.6 µs per stored document (360 ms at 100,000); an update, replace or delete costs about 7.5 µs per document plus a fixed 11–12 ms (two fsyncs). At 10,000 documents (C1) a read is 40 ms and an update 90 ms: fine for a test suite doing a few hundred calls, and the line that finding 1 multiplies.
- **Only an insert is O(1) warm**, as documented. **Cold**, the first insert in a process builds key state with a full read: 83.7 ms at 10,000 documents, 566 ms at 100,000 (finding 2 and the delta rows).
- **`findOne` that matches early stops early (0.4 ms at any size), but `findOne({_id})` does not**: it is the same 40 / 360 ms as a full scan (finding 6).
- **An index buys no read speed.** `find({score: 500})` with an index on `score` costs the same as without one (40 ms at 10,000). Indexes here are for uniqueness, not lookup (finding 6).
- **`createIndex` is one scan** (40 ms at 10,000; `unique` adds 36%).
- **`estimatedDocumentCount` reads the file** (258,297 bytes for a 1,000-document collection) but costs 15% of a count (53 ms at 100,000). Minor, a documented-as-cheap call that is not O(1).

## Vector 2 — sequential versus batched (the #46 shape)

Same data, one fresh directory per row, no other work. Totals in milliseconds. The first pass ran while the host load average was 10–14; the 600-row was **re-run three times** after it showed the first pass of `bulkWrite` (16.0 s) was inflated.

| mode | n=100 | n=300 | n=600 | n=1,000 | n=2,000 |
|---|---|---|---|---|---|
| `insertOne` x N | 1,004 | 3,026 | 5,843 | 10,017 | - |
| `insertMany` (one call) | 19 | 23 | 25 | 28 | 39 |
| `updateOne` x N, sequential | 1,169 | 4,026 | **9,517** (re-runs: 9,297 / 9,408 / 9,205) | 19,190 | - |
| `updateOne` x N, `Promise.all` | 1,165 | 4,422 | 13,047 | 28,608 | - |
| `bulkWrite` of N `updateOne` | 1,679 | 6,388 | 15,978 (re-runs: **9,158 / 9,665 / 9,306**) | 30,524 | - |
| `bulkWrite` of N `replaceOne` | 2,107 | 5,872 | 16,010 | 36,575 | - |
| `updateMany` (one filter) | 34 | 57 | 46 (re-runs: **30 / 42 / 31**) | 72 | 90 |
| `deleteOne` x N | 2,877 | 6,267 | 13,603 | 23,341 | - |
| `bulkWrite` of N `deleteOne` | 1,524 | 5,469 | 11,615 | 23,005 | - |
| `deleteMany` `{_id: {$in: N ids}}` | 31 | 35 | 58 | 52 | 125 |

- **The per-operation cost grows with N** because each rewrite is bigger: 11.7 ms per `updateOne` at 100 documents, 19.2 ms at 1,000. Total time is therefore super-linear in N (600 → 1,000 operations: 1.67x the operations, 2.0x the time).
- **`bulkWrite` is not a batch.** Its update, replace and delete operations loop over `this.updateOne(...)`, `this.replaceOne(...)`, `this.deleteOne(...)` (`src/collection.ts` around 2592-2650), each taking the lock, loading the collection, writing a temp file, fsyncing twice and renaming. With 5 updates the method table shows 15 opens, 10 fsyncs and 5 renames. After the re-runs it costs the same as the loop (9.2–9.7 s against 9.2–9.4 s for 600), not more; the first pass's 16 s is load noise. Its `insertOne` operations are appends (10 ms each, 100 ms for 10), so a mixed batch is bound by its updates.
- **One `updateMany` or `deleteMany` is two to three orders of magnitude cheaper** (30–42 ms for 600 documents, one load, one rewrite). The same work as 600 calls costs 9.3 s.
- **`Promise.all` is slower than a loop** (13.0 s against 9.5 s at 600; 28.6 s against 19.2 s at 1,000): the callers queue on the file lock, and each queued rewrite has to wait.
- Against **C2 (#46: about 600 documents, minutes)**: the 600-update shape costs 9.3 s on this machine at `main`. The issue's "minutes" is not reproduced on `updateOne` x 600 here (the issue's operation mix is not in this repo); the cost is the same mechanism, 15–16 ms a call.

Measured on the published **0.2.0** once for reference (whole-file JSON model): `updateOne` 117 ms at 10,000 documents against 89 ms on `main`; `bulkWrite` of 10 updates 1,073 ms against 844 ms; so `main` is not slower on this path.

## Vector 3 — filesystem calls and memory per public method

N = 1,000 documents (258,297 bytes), counts from the `fs` wrappers for **one** call. The process had just inserted the 1,000 documents itself, so its key state was resident: the `insertOne` and `insertMany` rows are the **warm** insert (65 bytes read), not a fresh process. A cold first insert reads the whole file (finding 2; 93 ms against 14 ms at 10,000 documents in the second read's run). `fsync` is `fh.sync + fh.datasync`. From `methods.mjs`.

| call | ms | opens | fsyncs | renames | bytes read | bytes written (via `fh.write`) |
|---|---|---|---|---|---|---|
| `insertOne` | 12.4 | 1 | 2 | 0 | 65 | 267 |
| `insertMany(10)` | 11.4 | 1 | 2 | 0 | 65 | 2,670 |
| `findOne({_id})` | 26.3 | 1 | 0 | 0 | 258,297 | 0 |
| `findOne({i})` (scan) | 14.1 | 1 | 0 | 0 | 258,297 | 0 |
| `find({grp}).toArray()` | 11.5 | 1 | 0 | 0 | 258,297 | 0 |
| `find().sort().limit(5)` | 15.8 | 1 | 0 | 0 | 258,297 | 0 |
| `countDocuments` / `estimatedDocumentCount` / `distinct` | 5–9 | 1 | 0 | 0 | 258,297 | 0 |
| `updateOne` (match) | 52.8 | 3 | 2 | 1 | 258,297 | via a temp file |
| `updateOne` (no match) | 7.8 | 1 | 0 | 0 | 258,241 | 0 |
| `updateOne` `$set` to the same value | 29.5 | 3 | 2 | 1 | 258,241 | via a temp file (**rewrites although nothing changed**) |
| `updateMany`, `replaceOne`, `deleteOne`, `deleteMany`, `findOneAnd*` | 21–38 | 3 | 2 | 1 | about 255,000 | via a temp file |
| `deleteOne` (no match) | 34.9 | 3 | 2 | 1 | 257,993 | via a temp file (**rewrites although nothing was deleted**) |
| `bulkWrite` of 1 update | 24.9 | 3 | 2 | 1 | 255,225 | via a temp file |
| `bulkWrite` of 5 updates | 163.1 | **15** | **10** | **5** | 1,276,125 | five rewrites |
| `createIndex` | 7.3 | 1 | 0 | 1 | 255,225 | index file |
| `c.stats()` | 1.5 | 1 | 0 | 0 | 255,335 | 0 |
| `db.stats()` (3 small collections) | 7.3 | 3 | 0 | 0 | 792,729 | 0 |
| `aggregate` `$out` | 29.5 | 3 | 2 | 1 | 255,225 | one rewrite |
| `aggregate` `$merge` (1,000 docs, new target) | **18,325** | **2,001** | **1,998** | 1 | **141,067,280** | 281,866 |
| `listCollections` | 1.4 | 0 | 0 | 0 | 0 | 0 (one `readdir`) |
| `rename` | 0.8 | 0 | 0 | 2 | 0 | 0 |
| `dropDatabase` | 2.4 | 0 | 0 | 0 | 0 | 0 |

- **A rewrite is 3 opens, 2 fsyncs and 1 rename.** Two rewrite calls that change nothing (`updateOne` `$set` to the same value, `deleteOne` with no match) still pay a full rewrite (29.5 and 34.9 ms against 7.8 ms for an update that matches nothing). It is a small cost now, but a no-op write rewriting the file belongs in finding 1's floor.
- **A "read that returns one document" reads the whole file** (258,297 bytes for a 258 KB file): bytes read per `find` that returns one document equals the file size, for `findOne({_id})` as for a sorted `limit`. A plain `findOne` with an early hit stops after the first line (0.4 ms).
- **A repeated identical read re-reads and re-parses the whole file every time.** `findOne({_id: 5})` x 8 on the same open client: 10,000 documents, 40–45 ms each with 2,583,430 bytes read per call (the file size); 100,000 documents, 367–459 ms each with 26,120,728 bytes read. There is no caching layer (MAN-22). A CPU profile of 6 calls at 100,000 documents (`--cpu-prof`) attributes 32.5% to JSON parse in `streamDocuments` (`collection.js:385`), 15.1% to garbage collection, 9.8% to `transformDocument`, 5.5% to `wrapperValue`, 4.7% to `transformValue`, 4.5% to `readEntries`: **the cost is parse and deserialise, not I/O** (the OS cache serves the bytes). A cache keyed on `stampOf` would remove close to all of a repeated read's 40 ms (10,000 documents) or 360 ms (100,000) until the next write. That is the number MAN-22 needed.

## Vector 4 — memory and the byte-size ladder (the #52 shape)

Operations on a collection with growing stored bytes, one child per cell, default heap, data deleted straight after. Time is the warm median in ms; memory is the child's peak RSS in MB. "Scan" is a `for await` over `find({})`. "Cold insert" is the first `insertOne` in a fresh process.

**1 MB documents** (count = stored MB):

| stored | scan ms / RSS | findOne `{_id}` ms / RSS | sorted `limit 10` ms / RSS | updateOne ms / RSS | `find().toArray()` ms / RSS | cold insert ms / RSS (warm insert) |
|---|---|---|---|---|---|---|
| 64 MB | - / - | 84 / 473 | 79 / 483 | 154 / 534 | 95 / 482 | 187 / 299 |
| 256 MB | 309 / 321 | 290 / 653 | 298 / 979 | 559 / 1,208 | 294 / 653 | 635 / 559 (14 ms) |
| 512 MB | 623 / 332 | 700 / 1,999 | 605 / 1,763 | 1,320 / 2,283 | 580 / 1,759 | 1,346 / 840 (13 ms) |
| 1,024 MB | 1,278 / 363 | 1,224 / 2,729 | 1,289 / 2,743 | 2,672 / 2,810 | 1,792 / 2,764 | 2,899 / 1,535 (17 ms) |
| 2,048 MB | 6,571 / 370 | 6,411 / 3,194 | 6,794 / 2,755 | 11,636 / 3,251 | 6,373 / 3,203 | 11,133 / 2,591 (18 ms) |

**Other shapes at 2 GB and above:**

| shape | stored | scan ms / RSS | findOne `{_id}` ms / RSS | sorted ms / RSS | updateOne ms / RSS | cold insert ms / RSS (warm insert) |
|---|---|---|---|---|---|---|
| 100 KB x 20,000 | about 2.0 GB | 5,276 / 297 | 6,410 / 3,397 | 6,453 / 3,480 | 11,825 / 3,529 | 13,136 / 2,822 (11 ms) |
| **100 KB x 40,000** | **3.7 GB (`du`)** | 6,312 / 322 | **FATAL heap abort** | **FATAL heap abort** | **FATAL heap abort** | **FATAL heap abort** |
| 5 MB x 400 | about 2.0 GB | 6,086 / 360 | 5,904 / 2,855 | 5,880 / 2,984 | 9,722 / 3,260 | 10,372 / 2,411 (27 ms) |
| 5 MB x 800 | about 4.0 GB | 12,186 / 356 | 12,019 / 4,097 | 12,034 / 4,123 | 23,980 / 4,132 | 19,581 / 4,110 (31 ms) |
| 1 KB x 1,000,000 | about 1.3 GB | 9,229 / 254 | 10,007 / 2,696 | 18,829 / 2,677 | 21,792 / 2,709 | 14,910 / 3,083 (**11,603 ms warm**) |
| 1 KB x 2,000,000 | about 2.5 GB | 9,698 / 311 | 13,216 / 4,132 | 27,336 / 4,069 | 26,709 / 4,128 | 18,307 / 3,907 (**13,357 ms warm**) |

- **A plain scan stays flat.** `for await` over `find({})` peaks at 254–370 MB RSS from 64 MB to 4 GB stored and at 1–2 million documents. The "streams a plain scan" claim in `docs/COMPATIBILITY.md` holds.
- **Everything else holds the collection.** Loading calls (`findOne({_id})`, a sort, an update, `toArray`) peak at 1.3 to 3.5 times the stored bytes: 3.2 GB for 2 GB stored. The cost per stored byte is parse and deserialise, so time follows bytes (6.4 s at 2 GB).
- **The failure is a fatal abort, not a `RangeError`.** At 3.7 GB stored (40,000 x 100 KB) `findOne({_id})`, a sort, an update **and the first `insertOne`** exit with `FATAL ERROR: Reached heap limit Allocation failed - JavaScript heap out of memory` (`SIGABRT`, last GC line `Mark-Compact 3184.3 (4175.3) -> 3137.5 (4177.1) MB`). It cannot be caught, so a test process dies without an error to read. The 5 MB-document collection at 4 GB did not abort (the heap holds fewer, larger objects; RSS 4.1 GB), so the cliff depends on document count and size together, not on bytes alone.
- **The #52 `RangeError` at about 550 MB did not reproduce on `main`:** 512 documents of 1 MB (512 MB, row above) and 20,000 of 100 KB (2 GB) completed every operation. The #52 file shape was written by the pre-NDJSON build (a single JSON string), which is the likely reason; it was **not re-run on 0.2.0**.
- **The size warning (C1) is silent for all of this.** 1,024 documents of 1 MB (1 GB, 2.7 GB RSS, 2.7 s per update) and 40,000 of 100 KB (3.7 GB, abort) are far below 10,000 documents, so `COLLECTION_SIZE_WARNING_THRESHOLD` never fires. The 1 KB x 1,000,000 collection warns (it is over 10,000) and then cannot be inserted into cheaply (finding 2). **The measured byte figure `finding-499374e4` asked for:** at 261 bytes a document the count threshold equals **2.6 MB**; with 1 MB documents the same update cost (90 ms) is at about 64 MB, 1 s at about 512 MB, and the abort is at about 3.7 GB (100 KB documents) with RSS at 1.3–3.5x stored bytes. A byte trigger of **256 MB stored** (update 559 ms, RSS 1.2 GB for 1 MB documents) leaves room under the 4.1 GB heap; the count trigger can stay beside it.

## Vector 5 — joins, arrays, nesting (the quadratic candidates)

Build `main`, one child per cell, median of 1–3 runs, ms. `m` is the foreign collection size.

| stage and shape | 100 | 1,000 | 3,000 | 10,000 | 30,000 | growth |
|---|---|---|---|---|---|---|
| `$lookup` localField/foreignField, N x N | 3.0 | 73.4 | - | **6,802** | **65,120** | quadratic (x93 for x10, x9.6 for x3) |
| same, with an index on the foreign field | - | 74.9 | - | 7,067 | - | **no effect from the index** |
| `$lookup` pipeline form (`let` + `$match $expr`), N x N | 7.8 | 358.6 | 3,193 | **35,456** | - | quadratic |
| `$lookup` + `$unwind` | - | 85.6 | - | 6,940 | - | quadratic |
| `$graphLookup` up a chain of depth N (one start) | 3.4 | 80.9 | - | **6,796** | - | quadratic (each hop scans the collection) |
| `$graphLookup` from every document, `maxDepth: 3` | - | 277 | - | **26,324** | - | quadratic |
| `$setWindowFields` running sum, **one** partition of N | - | 82.7 | 677 | **7,310** | - | quadratic |
| `$setWindowFields`, 10 partitions of N/10 | - | 12.4 | - | 776 | 6,630 | quadratic in partition size |
| `$setWindowFields` range window, 10 partitions | - | 15.1 | - | 702 | - | quadratic |
| `$facet` (3 sub-pipelines) | - | - | - | 31.4 | - | linear (230 ms at 100,000) |
| `$densify` | - | 3.2 | - | 26.5 | - | linear (217 ms at 100,000) |
| `$bucket` | - | - | - | 27.6 | - | linear (212 ms at 100,000) |
| `$unionWith` N + N | - | 5.7 | - | 41.4 | - | linear (439 ms at 100,000 + 100,000) |
| `$out` | 11.3 | 15.1 | - | 40.8 | - | linear (316 ms at 100,000), one rewrite |
| `$merge` into a new collection | **1,466** | **20,213** (N=1,000) | - | - | - | **15–20 ms per document** (300: 5,054; 2,000: 40,372) |

`$unwind` over arrays (documents x elements), ms:

| docs x elements | rows out | ms | RSS |
|---|---|---|---|
| 1,000 x 10 | 10,000 | 9.4 | 83 MB |
| 1,000 x 100 | 100,000 | 172.5 | 136 MB |
| 1,000 x 1,000 | 1,000,000 | **11,286** | **456 MB** |
| 100 x 10,000 | 1,000,000 | **120,487** | 261 MB |
| `$unwind` + `$group`, 1,000 x 1,000 | 1,000,000 | 18,952 | 287 MB |

The same million output rows cost 11.3 s as 1,000 x 1,000 and 120 s as 100 x 10,000: **the cost per output row grows with the length of the array** (10 elements: 0.9 µs a row; 100: 1.7 µs; 1,000: 11 µs; 10,000: 120 µs), so `$unwind` is quadratic in array length (each output row copies the document including the whole array).

Arrays, nesting and large `$in`:

| shape | ms | note |
|---|---|---|
| `updateMany $push` onto 100 documents with 1,000-element arrays | 32 | linear: 10,000 elements 138 ms |
| `arrayFilters` `$set` on 100 documents, 1,000 / 10,000 elements | 61 / 499 | linear |
| `find({arr: {$in: [...]}})` over 1,000 documents x 1,000 elements | 189 | linear |
| `find({s: {$in: list}})`, N documents and a list of N values, unindexed, N = 5,000 / 10,000 / 20,000 | 332 / 1,155 / 5,366 | **quadratic** (finding 9); a 100-value list on the same data 30 / 60 / 105 |
| `find({_id: {$in: list}})` at 10,000 documents, list of 100 / 1,000 / 5,000 / 10,000 | 69 / 122 / 400 / 653 | grows with the list; the indexed field `u` gives 38 / 108 / 399 / 819 (no gain from the index) |
| multikey `createIndex` on 100 documents x 1,000 / 10,000 elements | 15 / 157 | linear |
| nested-field `find` on 1,000 documents, depth 10 / 100 / 1,000 | 6.9 / 40.4 / 396.5 | linear in depth |
| update + re-read 1,000 documents, depth 100; 100 documents, depth 1,000 | 136 / 131 | |
| **depth 5,000** (100 documents) | **crash** in `document-utils.js` `transformValue` (recursion) | MongoDB refuses depth over 100 at insert time; the cost is stack depth, not time. Not at C1 for any realistic document, so an advisory note |

All `$lookup`, `$graphLookup`, `$unwind` and window stages above are measured inside C1 (10,000 or fewer documents) except where the table says otherwise.

## Vector 6 — collections, databases and concurrency

| scenario | result |
|---|---|
| create 10 / 100 / 1,000 collections, one `insertOne` each | 146 ms / 1.4 s / 12.1 s (about 12 ms each, fsync-bound; linear) |
| `listCollections` over 1,000 collections | 1.0–2.0 ms (a `readdir`); constant per collection |
| `db.stats()` over 10 / 100 / 1,000 collections of one document | 2.5–7.5 ms / 17–61 ms / **198–819 ms** (it opens and reads each collection file) |
| `drop` one / `rename` one / `dropDatabase` of 1,000 collections | 0.3 ms / 0.5 ms / 59 ms |
| idle RSS after touching 10 / 100 / 1,000 collections; 1,000 databases | 63 / 66 / 104 MB; 74 MB for 1,000 databases (key state is bounded) |
| 10 / 100 / 500 parallel `insertOne` to **one** collection | 157 ms / 1.4 s / **6.4 s** (12.8 ms each: no batching of fsyncs, strictly serial) |
| 10 / 100 parallel `insertOne`, **one per collection** | 67 ms / 581 ms against 96 ms / 982 ms serially: the locks are per file, and the work overlaps only about 1.7 times (fsync is the shared cost) |
| 50,000-document `for await` while an `insertOne` waits | the writer waited **48 ms** of a 243 ms scan: a reader does not hold the lock for its whole scan |
| `updateOne` during the same scan | 604 ms (scan plus a 50,000-document rewrite) |
| 1,000 databases or collections: memory | flat (104 MB, 74 MB) |

- **The lock serialises writers to a collection and nothing else.** A writer queues behind other writers, not behind a scan. That is the right shape.
- **`db.stats()` is a read of every collection** (0.2–0.8 s at 1,000 small collections; it would be seconds with large ones). Outside C1 and a monitoring call; an advisory note (Observability owns whether it is meant to be cheap).

## Vector 7 — cold versus warm, key state, GridFS

| row | measured | MAN-85 / docs claim | delta |
|---|---|---|---|
| first insert in a process, 10,000 documents | 83.7 ms (ladder), 96.5 ms (re-run) | 87 ms | holds |
| first insert, 100,000 documents | 566 ms, 600 ms | 535 ms | holds (within 12%) |
| first insert, 500,000 documents (128 MB file) | **2,667–2,716 ms** (3 runs) | 2.5 s / 81 MB | holds on time; the file is 128 MB here, not 81 MB (the 261-byte document differs) |
| warm insert | 10.1–10.5 ms at 100 to 100,000 documents; 11–16 ms at 500,000 | "about 12 ms, fsync" | holds |
| "the next ones cost the same as at any size" | **holds only for an unbroken stream of inserts** | storage.md | **false after any rewrite**: an `insertOne` after a matching `updateOne` or `deleteOne` costs 51–60 ms at 10,000 documents and **459–609 ms at 100,000**, against 8.6–12 ms before the update; after an update that matched nothing it is 10–20 ms again |
| over the resident cap (1,000,000 keys) | every `insertOne` is **11.6 s at 1,000,000 documents and 13.4 s at 2,000,000** | "every insert rebuilds" (documented) | documented, but the number is the finding: one insert per 12 s |
| first query after open, 10,000 / 100,000 documents | 63 ms / 460 ms cold against 40 / 360 ms warm | - | cold adds module load and the first read, about 10 to 25% |
| `GridFS` write / read / ranged read, 1 MB | 23 ms / 4.8 ms / 0.7 ms | - | clean |
| `GridFS` 50 MB | 74 ms / 30 ms / 1.0 ms, RSS 82 MB | - | clean |
| `GridFS` 500 MB | 946 ms write / 344 ms read / 3.2 ms ranged, **RSS 150 MB** | - | clean: memory stays flat, a ranged read does not read the file |

## Vector 8 — index count, regex, `$jsonSchema`

| scenario | result |
|---|---|
| 10,000 documents, 0 / 1 / 3 / 5 / 8 extra indexes: `insertOne` median ms (each after a rewrite, see finding 2) | 56.8 / 54.7 / 68.8 / 66.1 / 67.8 |
| same: `updateOne` median ms | 92.8 / 88.6 / 96.3 / 96.8 / 97.4 |
| same: indexed equality `find` ms | 42.8 / 50.2 / 61.7 / 77.9 / 95.0 |
| `createIndex` each, 10,000 documents (non-unique, compound, unique, nested, multikey, text) | 38–58 ms each (one scan) |
| 100,000 documents, 0 / 3 extra indexes: `insertOne` / `updateOne` / `find` | 479 / 772 / 434 ms against 617 / 894 / 658 ms |
| `$jsonSchema` filter against a plain filter, 10,000 / 100,000 documents | 53.5 ms against 39.7 ms; 513 ms against 414 ms (**+24 to +35%**, linear) |
| `$regex` on 10,000 ordinary strings (prefix, alternation, `\d+$`) | in the 40–50 ms scan band (no extra cost) |

- **Index count costs a few milliseconds a write and 15 to 50% on an indexed read** (the index is rebuilt in memory on each read): 8 extra indexes add about 10 ms to an insert after a rewrite and 52 ms to a find at 10,000 documents. It is not a cliff, and an index never speeds a read (finding 6). `finding-499374e4`-style: nothing near a ceiling at C1.
- **Regex guard (`src/regex-guard.ts`).** Time for `countDocuments({s: {$regex: p}})` over 3 documents of `a` repeated N, then `b`:

| pattern | refused? | N=20 | N=26 |
|---|---|---|---|
| `^a+b$`, `a+b`, `a{1,100}b` | no | 3–4 ms | 3–4 ms |
| `(a+)+$`, `(a*)*b` | **yes** (`Regular expression refused by MangoDB: it has a group with an unbounded quantifier...`) | - | - |
| `(a\|aa)+$` | **no** | 8.3 ms | **91 ms** (x11 for 6 more characters) |
| `^(a\|a)+$` | **no** | 139 ms | **8,592 ms** (x62: doubling per character) |

At about 30 characters `^(a|a)+$` would take over 9 minutes (extrapolating the doubling; a 7-pattern run on 1,000 documents of 28 characters did not finish in over 10 minutes and was stopped). The check is in the pattern, not the data, and runs on the single JavaScript thread, so one such filter blocks every other call in the process (finding 7).

## Cost per heuristic

| heuristic (file, area) | growth class | measured | verdict |
|---|---|---|---|
| filter match, `src/query-matcher.ts` (unmapped) | linear in documents | 3.6 µs a document at 100,000 | clean |
| parse at the command (MAN-87..97; `src/query-matcher.ts`, aggregation) | constant per call | `findOne`, `find`, `$in` x 100, `$group`, `$match+$project`, `$facet`, `countDocuments` on a 1-document collection, 5 children each: 0.32–0.54 ms per call at `main` against 0.38–0.54 ms at the commit before MAN-87 (`512ba57`); `updateOne` 11.05 against 11.17 ms. **No difference outside the 0.1 ms spread** | clean |
| `MANGODB_PARSE_TRIPWIRE` on versus off | constant | the same eight micros with it set to `1`: 0.32–0.57 ms against 0.32–0.54 ms; `updateOne` 10.79 against 11.05 ms | clean: the switch has no measurable cost |
| sort / skip / limit, `src/cursor.ts` (storage) | linear (n log n invisible) | `sort().limit(10)` 59 ms at 10,000, 691 ms at 100,000 (1.7x a scan) | clean |
| index build and selection, `src/index-manager.ts`, `src/query-analyzer.ts` (indexes) | linear build; **no lookup benefit** | see Vector 1 and 8 | build clean; selection is finding 6 |
| update operators, `src/update-operators.ts` (unmapped) | linear in array length | `$push` and `arrayFilters` on 10,000 elements 138 / 499 ms for 100 documents | clean |
| `document-utils.ts` serialise / clone / compare (storage) | linear; **recursive in depth** | depth 1,000 find 396 ms for 1,000 documents; depth 5,000 crashes | clean to depth 1,000, advisory beyond |
| geo, `src/geo/` (unmapped) | linear | `$near` over 100,000 documents 379 ms (a scan) | clean |
| `$group`, `$sort`, `$facet`, `$bucket`, `$bucketAuto`, `$sample`, `$densify`, `$unionWith`, `$out` | linear | all 5–12x a scan at most; see Vectors 1 and 5 | clean |
| `$lookup`, `$graphLookup` (unmapped, `cursor.ts`) | **quadratic** | Vector 5 | finding 4 |
| `$unwind`, `$setWindowFields` (unmapped, `cursor.ts`) | **quadratic** in array length and partition | Vector 5 | finding 5 |
| `$merge` (unmapped; `_mergeOne` in storage) | linear in documents with 2 fsyncs and a full read each | 15–20 ms a document | finding 3 |
| `regex-guard.ts` (errors) | **exponential** on overlapping alternation | Vector 8 | finding 7 |
| `bson` 6.10.4 against 7.4.0, hot serialise path | constant factor | `insertMany` 11.7 / 12.0 ms, `find().toArray()` 41.4 / 45.0, `sort+limit` 66.0 / 72.1, `updateOne` 97.3 / 95.1, `countDocuments` 42.3 / 39.2, `$group` 51.5 / 50.2 (10,000 documents, 3 children) | inside the noise: no difference |
| published 0.2.0 against `main`, 10,000 documents | | `insertOne` 121.7 against 10.5 ms (`main` 12x faster); `insertMany(100)` 118.3 against 11.2; `findOne({_id})` 66.3 against 39.8; `find().toArray()` 65.5 against 39.9; `updateOne` 116.6 against 89.5; sort+limit 95.6 against 58.8 | `main` is faster on every path measured |

## The test suite (C4)

`MANGODB_PARSE_TRIPWIRE=1 FUZZ_RUNS=25 node --experimental-strip-types --test "test/**/*.test.ts"` (what `npm test` runs, with `FUZZ_RUNS=25` as CLAUDE.md advises), on `main`, once, with the junit reporter:

- **525 s wall**, exit 0, **21,008 tests, 0 failures, 27 skipped.** The per-file test time sums to 1,908 s: the runner overlaps files, so the **wall time is the longest file**.
- **One file is 92% of the wall time.** `test/integration/errors/parse-time-oracle.test.ts` ran **482 s**. Inside it, the `error rows` suite is 9,144 test cases at about 50 ms each (456 s); each case prepares a fresh collection (`prepareCollection`, an insert and so at least one fsync at the measured 10 ms) and runs one entry. The next files: `bson/foreign-copy.test.ts` 410 s, `aggregation/string-to-date.test.ts` 320 s, `update/min-max-types.test.ts` 135 s, `concurrency/shared-write-lock.test.ts` 54 s.
- The 547 s the Onboarding review recorded and the 525 s here agree within the host's noise. `npm run typecheck` took 3.0 s and `npm run build` 1.6 s (incremental). `npm run lint`/CI were not part of this run.
- A fuller account of **what dominates** the oracle file (fixtures against fsync) was not separated: the 50 ms-per-case figure is a division of the junit times, and "fsync-bound" is inferred from the 10 ms an insert costs here, not profiled. A seam no one owns (test-suite wall time) is recorded in the ledger; this run files no finding for it, because the suite passes and CI's own time was not measured.

## Findings

Each finding names its project record, area, measured number, ceiling, what it breaks, and a structural direction. The causes in Data & Fetch (whole-collection load, rewrite-on-write) are theirs: this review owns the symptom under load and cites them as the home for the fix.

### 1. Every write is its own lock, load, rewrite and two fsyncs: 600 updates cost 9.3 s — High, blocks work

Record `finding-1e382a04`. Area: storage (`src/collection.ts` `updateOne`, `updateMany`, `replaceOne`, `deleteOne`, `deleteMany`, `findOneAnd*`, `bulkWrite`; `writeDocuments`). Ceiling: C2 / C1 (600 documents is far inside C1).

- Commands and numbers: `seqbatch.mjs <build> updateOne_xN 600` = **9,297 / 9,408 / 9,205 ms** (re-runs; first pass 9,517); `bulkWrite_updates 600` = **9,158 / 9,665 / 9,306**; `updateMany 600` = **30 / 42 / 31**. One `updateOne` is 12 ms at 100 documents, 19 ms at 1,000, 89 ms at 10,000 and 758 ms at 100,000 (8.5x for 10x). 1,000 parallel `updateOne` is 28.6 s. `bulkWrite` of 5 updates opens 15 files, fsyncs 10 times and renames 5 (Vector 3). A rewrite that changes nothing (`$set` to the same value, `deleteOne` with no match) still rewrites.
- What it breaks: the common shapes of an import or a test fixture (a loop of `updateOne`, one `bulkWrite` of updates, `Promise.all` of updates) cost 15 to 30 ms each, growing with the file; the driver's own batching API gives no relief.
- Structural floor (not a point patch): one lock, one load and one rewrite **per batch**, so `bulkWrite` applies its operations to the in-memory collection and calls `writeDocuments` once (ordered semantics, error indexes and `writeErrors` preserved), and, beyond it, an update path that rewrites only the frames that changed (an in-place or append-only update frame, the "larger tidy" the storage notes already name for inserts). A no-op write should skip the rewrite. Data & Fetch is the structural home of the rewrite-on-write design.
- Interaction to keep: any rewrite discards key state (finding 2); a batched rewrite also fixes the "insert after update" cost.

### 2. An insert loads the whole collection when the docs say it does not, and a 3.7 GB collection kills the process — High, crash without warning

Record `finding-21471354` (and `finding-499374e4` revised). Area: storage (`src/collection.ts` `validateInserts` around 1206-1230, `src/key-state.ts`, `src/size-warning.ts`). Ceiling: C3 (a stored-bytes failure) and C1 (a count-only warning).

- The code path: with no key state for the file's stamp, `validateInserts` calls `readDocumentsWithStamp()` and builds key state from the full array (`buildKeyState(read.stamp, () => this.indexManager.buildKeySets(stored))`). That happens on the **first insert in every process**, after **every rewrite** (`writeDocuments` discards the state), and on **every insert once the collection holds more than `MAX_RESIDENT_KEYS` (1,000,000) keys**.
- Measured: 3.7 GB stored (`seed.mjs` 40,000 documents of 100,000 bytes, `du` 3.7 GB), first `insertOne` -> `FATAL ERROR: Reached heap limit Allocation failed - JavaScript heap out of memory`, SIGABRT (Vector 4). At 2.0 GB stored the first `insertOne` peaks at 2.8 GB RSS and takes 13.1 s. An `insertOne` after a matching `updateOne` costs 51–60 ms at 10,000 documents and 459–609 ms at 100,000, against 8.6–12 ms for a stream of inserts. At 1,000,000 and 2,000,000 documents each `insertOne` costs 11.6 s and 13.4 s.
- What it breaks: `docs/COMPATIBILITY.md` says an `insertOne` / `insertMany` streams and `storage.md` says the next inserts cost the same at any size; neither is true after a rewrite or over the cap. An unrecoverable abort at a size the warning does not catch is the #52 failure on the new build.
- Structural floor: (a) key state built by **streaming** the file (one document at a time, as the plain scan does) so a cold insert holds keys, not documents; (b) a rewrite that carries the key state forward (it already knows which keys changed) instead of discarding it; (c) a byte-aware size trigger beside the count (`finding-499374e4`): this run's measured figure is **256 MB stored** (see Vector 4), and an optional hard refusal before the heap limit. Data & Fetch owns (a) and (b); Observability owns whether the user can see it.

### 3. `$merge` costs 15 to 20 ms per document — High, blocks work

Record `finding-16c026e9`. Area: unmapped (`src/aggregation/cursor.ts` `execMerge`), storage (`src/collection.ts` `_mergeOne`). Ceiling: C1 (1,000 documents).

- `aggregate([{ $merge: { into: 'mm' } }])` over 1,000 documents: **18,325 ms** (method table: 2,001 opens, 1,998 fsyncs, 141,067,280 bytes read for a 258 KB file); `drv2.mjs ... merge` 100 / 300 / 1,000 / 2,000 documents: 1,466 / 5,054 / 20,213 / 40,372 ms. It is one insert-or-replace per document, each with its own lock, full read and two fsyncs. `$out` of 100,000 documents is 316 ms, so the cost is not the data.
- Structural floor: `$merge` as one locked pass over the source and target (one read of the target, decisions in memory, one write or one appended batch), the same batch path as finding 1.

### 4. `$lookup` and `$graphLookup` are nested loops — Medium

Record `finding-8ab4c995`. Area: unmapped (`src/aggregation/cursor.ts`). Ceiling: C1.

- `lookup_eq` N x N: 3.0 ms (100), 73 ms (1,000), **6.8 s (10,000)**, **65 s (30,000)**; an index on the foreign field changes nothing (7.1 s). The pipeline form: 359 ms (1,000), 3.2 s (3,000), **35 s (10,000)**. `$graphLookup` up a chain: 81 ms (1,000), **6.8 s (10,000)**; from every document with `maxDepth: 3`: **26 s at 10,000**.
- Structural floor: build a hash (or sorted) map on the foreign key once per stage execution, and look each local key up in it (linear), and use the foreign index where the planner has one; a `$graphLookup` frontier that does one lookup per hop through the same map. The pipeline form can hoist an equality `$match` on the `let` variable into the same map.

### 5. `$unwind` and `$setWindowFields` are quadratic — Medium

Record `finding-030831e3`. Area: unmapped (`src/aggregation/cursor.ts`). Ceiling: C1.

- `$unwind`: 1,000 documents x 1,000 elements **11.3 s, 456 MB**; 100 x 10,000 **120 s** for the same million rows (per-row cost: 0.9 µs at 10 elements, 11 µs at 1,000, 120 µs at 10,000).
- `$setWindowFields` running sum, one partition: 1,000 documents 83 ms, 3,000 documents 677 ms, **10,000 documents 7.3 s**; ten partitions of 1,000: 776 ms at 10,000 documents; ten partitions of 3,000: 6.6 s at 30,000. The Vector 1 row that reads 11.6 s at 100,000 is **100** partitions of 1,000 (its `grp` field is `i % 100`; an earlier draft labelled it "10 partitions"). Ten partitions of 10,000 at 100,000 documents were **not run**: ten times the one-partition figure puts them near 70 s (an extrapolation, found by the second read).
- Structural floor: `$unwind` emits each output row with the array replaced by its element without copying the whole array per row (shallow copy plus one replaced field); window functions keep a running accumulator for the `unbounded..current` and sliding windows instead of re-aggregating the window per row (`finding-259570fe` already records that the window code forks the `$group` accumulators, so the incremental accumulator is also the code-quality fix).

### 6. Every read parses the whole collection, and an index does not avoid it — Medium

Record `finding-89b46235` (revised). Area: storage (`src/collection.ts`), indexes (`src/index-manager.ts`, `src/query-analyzer.ts`). Ceiling: C1.

- `findOne({_id: k})` costs **39.8 ms at 10,000 documents and 360 ms at 100,000**; `findOne({i: 0})` (unindexed, early hit) costs **0.43 ms**; `find({score: 500})` with an index on `score` costs the same as without (40 / 373 ms). Bytes read per call = file size (2,583,430 at 10,000; 26,120,728 at 100,000). A profile of 6 calls at 100,000: parse 32.5%, GC 15.1%, `transformDocument` 9.8%, `wrapperValue` 5.5%, `transformValue` 4.7%: it is parse-and-deserialise, not I/O.
- What it breaks: a test that reads one document by `_id` in a loop pays a scan per read: 1,000 reads at 10,000 documents cost 40 s.
- Structural floor: either a **shared parsed-collection cache keyed on `stampOf`** (this run's number for MAN-22: it removes about 40 ms of every repeated read at 10,000 documents and 360 ms at 100,000, until the next write, and the cache is the thing the update path in finding 1 would keep warm), or an index that holds file offsets so an `_id` or indexed equality seeks to one frame. The first is the smaller move and removes the second cost too; the second is what the NDJSON format was built to allow. Data & Fetch owns the cause.

### 7. The regex guard accepts exponential patterns — Medium, touches safety

Record `finding-0ad5117a`. Area: errors (`src/regex-guard.ts` `hasNestedUnboundedQuantifier`, `assertSafeRegex`). Ceiling: C1 (3 documents).

- `countDocuments({s: {$regex: '^(a|a)+$'}})` over documents of `a` x N then `b`: N=20 **139 ms**, N=26 **8,592 ms**; `(a|aa)+$`: 8.3 ms then 91 ms. `(a+)+$` and `(a*)*b` are refused, so the guard checks one shape (a quantified group that itself holds an unbounded quantifier) and not a quantified alternation whose branches overlap.
- It touches safety because a single call blocks the process's only thread for as long as the pattern takes, with no timeout. The Security review owns the policy; this is the measured symptom. Seam: Security (policy) and Errors (the guard).
- Structural floor: replace the shape check with a bounded-time match (a step budget or a linear-time engine such as RE2 behind the same refuse-with-a-named-error contract), so the answer does not depend on listing bad shapes.

### 8. Documentation figures and claims that are no longer true — Low

Folded into findings 2 and 6 and the ledger; no separate record. Delta rows: "the next ones cost the same as at any size" (storage.md MAN-85) holds only for a pure insert stream; "an `insertOne` / `insertMany` streams" (COMPATIBILITY Memory row) is false for a cold insert, an insert after a rewrite, or over the key cap; "a collection of a few thousand very large documents stays under the line" is confirmed with a measured byte figure; the MAN-85 timings (87 ms, 535 ms, 2.5 s, about 12 ms) all reproduced within 12%. `finding-2c0447e0` (EDGE-CASES and COMPATIBILITY still describe the old write model) is still open and unchanged.

### 9. `$in` and `$nin` scan the whole list for every document — Low

Record `finding-3ec0df66`. Area: unmapped (`src/query-matcher.ts`, `matchesIn`). Ceiling: C5. Found by the second read; the first pass measured only a 100-value `$in` and wrongly called everything above 10,000 documents linear.

- `matchesIn` runs `inValues.some(...)` once per document value, so the cost is documents x list length. Unindexed, with a list as long as the collection: 5,000 documents 332 ms, 10,000 documents 1,155 ms, 20,000 documents 5,366 ms (about x4.6 per doubling). A 100-value list on the same data: 30, 60 and 105 ms.
- An index does not help: at 10,000 documents `{_id: {$in: 10,000 ids}}` took 653 ms and `{u: {$in: 10,000 values}}` on an indexed `u` took 819 ms (same quadratic path as finding 6).
- Why Low: lists of tens to hundreds of values cost 0.06–0.12 s at 10,000 documents. It reaches a second only with a list of about 5,000 or more values, which is "fetch by a list of keys" at the edge of the envelope. The second read measured higher figures (up to 2.6 s) under a host load near 45; this run's host load was 16–45, so read the figures as an order, not a rate. `$or` with 1,000 equality clauses (second read: 1.8 s at 10,000 documents) shares the shape and was not re-measured.
- Structural floor: build a set of the primitive list values once per query and probe it per document; keep the linear path only for regex, `null` and array operands.

## Advisory tail (outside the envelope, with a signal, or only slow)

- **Above 10,000 documents the plain paths are linear**, at the rates in Vector 1 (a read 360 ms, an update 760 ms at 100,000). The paths in findings 4, 5 and 9 are not: they are quadratic in list, array or partition size. The size warning fires at 10,000 documents, which is the right place for count; for bytes it does not (finding 2).
- **`db.stats()`** reads every collection file: 0.2–0.8 s over 1,000 small collections; seconds over large ones.
- **`estimatedDocumentCount`** reads the file (15% of a count). It is documented as cheap in the driver; here it is linear.
- **Document nesting deeper than about 1,000** crashes the recursion (stack); the server refuses depth over 100 at insert, so no valid document gets there.
- **Cold open adds 10–25%** to the first read.
- **Concurrent writers are strictly serial** (500 parallel `insertOne` to one collection: 6.4 s). Group commit would help; it is a design feature, not a defect.
- **A second process on a data directory** loses updates silently (documented; out of scope for load).
- **The published 0.2.0**'s file format is a JSON array that reads and rewrites whole; `main` is faster on every measured path, so nothing in this report argues for 0.2.0.

## Seams

- **Data & Fetch** owns the whole-collection load and rewrite-on-write that findings 1, 2 and 6 measure; this report owns the symptom.
- **Reliability** owns crash behaviour; the fatal heap abort in finding 2 is a crash with no data written, but a collection that cannot be opened in-process is theirs to weigh.
- **Observability** owns whether a slow call is visible. Nothing in the library reports a slow call, a rewrite count or a heap near its limit; the count-only warning is the one signal.
- **Security** owns the policy for finding 7.
- **Test Coverage Gap** owns whether a perf path is tested: none of the paths here has a regression test (no `benchmarks/` directory exists; MAN-16 is still Backlog). This run's scripts are the first measurements and are not committed.
- **Unowned seam, the test-suite wall time (C4):** 525 s, 92% in one file of 9,144 serial cases. Recorded in the ledger, no finding filed: the suite passes and CI's own time was not measured.

## How to repeat

All scripts live in the session scratchpad and are not in the repo. Parameters:

- Build: `git clone https://github.com/JKershaw/mangodb && cd mangodb && git checkout 7ed94584d3862c48fe522d4521f803fdba6cbef4 && npm ci && npm run build`. Published reference: `npm install @jkershaw/mangodb@0.2.0` in an empty directory. bson 7: copy the build and `npm install --no-save bson@^7.4.0`.
- Harness (`lib.mjs`: PRNG and `makeDoc`, `fs` wrappers; `seed.mjs`: seed a directory in its own process; `cell.mjs`: one operation, N reps in a fresh child with per-rep time and `fs` counts; `drv.mjs <root> <label> <ops|all> <sizes> <children> [shape]`: clone the seed with `cp -c`, run children, pool; `drv2.mjs`/`cell2.mjs`: joins, arrays, windows with in-process seeding; `seqbatch.mjs <root> <mode> <n>`; `methods.mjs <root>`; `misc.mjs <root> <scenario> <json>` for collections, databases, concurrency, GridFS, regex, indexes, key state, repeated reads). Environment: `MANGODB_PARSE_TRIPWIRE` unset; `REPS=2` for byte ladders.
- Ladder: `drv.mjs <root> ladder all 100,1000,10000 3` then `... 100000 2`. Byte ladder: shape `{"bytes":N}` with sizes 64 to 2,048 (1 MB), 20,000 and 40,000 (100,000 bytes), 400 and 800 (5,000,000), 1,000,000 and 2,000,000 (1,000). Sequential versus batched: `seqbatch.mjs <root> {insertOne_xN,insertMany,updateOne_xN,updateOne_xN_conc,updateMany,bulkWrite_updates,bulkWrite_replace,deleteOne_xN,bulkWrite_deletes,deleteMany_in} {100,300,600,1000,2000}`.
- Profile: `node --cpu-prof --cpu-prof-dir=prof cell.mjs '{"root":...,"op":"findOne_id","reps":6,"n":100000}'`.
- Test suite: `MANGODB_PARSE_TRIPWIRE=1 FUZZ_RUNS=25 node --experimental-strip-types --test --test-reporter=junit --test-reporter-destination=junit.xml "test/**/*.test.ts"`.
- **Spot re-run before the PR** (host load average 11.7–17.4): `insertOne` at 10,000 warm 10.40 ms (ladder 10.45); `updateOne` at 10,000 warm 96.1 ms (ladder 89.5, +7%); `$lookup` 1,000 x 1,000 75.2 ms (73.4); three runs of `updateOne` x 600 and `bulkWrite` x 600 (9.2–9.7 s). All inside the stated noise **except** the first-pass `bulkWrite` x 600 (16.0 s), which is corrected above.

## Adversarial Second-Read

- **Tier:** 2 (a fresh-context sub-agent with no memory of writing the report).
- **Which reader:** the first sub-agent started for this read went silent: its transcript last changed at 05:27 UTC, inside the dispatcher outage (about 05:24 to 08:25 UTC), with a tool call that never got a result, and was still unchanged at 10:47 UTC with no process running and no scratch directory created. I stopped waiting for it, took nothing from it (it left nothing), and started a second, fresh sub-agent. Everything below is the second sub-agent's.
- **Question:** "What is the largest item in this window that this report missed or misfiled?" ("This window" is the performance and scale behaviour of the library at `7ed9458`.)
- **outcome:** agree
- **differed:** yes (its largest item is not the report's top finding, finding 1)
- **disposition:** fixed in place

**The reader's full answer** (verbatim except that HTML entities in its table are restored to `<` and `>`):

> **(1) Largest missed item: the `$in`, `$nin` and `$or` list cost is quadratic, even on an indexed field, and the report never measured it.**
>
> The report tests `_id $in` only with 100 values (Vector 1: 52.7 ms at 10k documents). It then states in the Advisory tail that "above 10,000 documents everything is linear". That claim is false. It also contradicts the report's own findings 4 and 5, which are quadratic above 10,000.
>
> I ran this against the read-only build with 10,000 documents and a list of up to 10,000 values:
>
> | query | time |
> |---|---|
> | `find({_id: {$in: <10,000 ids>}})` | 1,428 ms |
> | the same on an indexed field `u` (10,000 values) | 2,607 ms |
> | `$nin` with 10,000 values | 2,326 ms |
> | `$or` with 1,000 equality clauses | 1,756 ms |
> | `deleteMany({u: {$in: <5,000 values>}})` | 1,290 ms |
> | unindexed `$in` over 5,000 / 10,000 / 20,000 documents with a list of the same size | 582 / 2,239 / 7,389 ms |
>
> For comparison, a 100-value `$in` on 10,000 documents took 125 ms in my run. A full scan with no list took 40–60 ms.
>
> The cost grows with documents times list length. The `_id` and indexed paths do not turn the list into a hash lookup, so "index gives no benefit" (finding 6) is worse than stated. Fetching documents by a list of keys is a very common idiom, and it sits inside the C1 envelope (under 10,000 documents). It deserves a Medium finding next to finding 4. The report's own `deleteMany {_id: {$in: N}}` row fits the same curve: 125 ms at N=2,000, with nothing flagged.
>
> **(2) Further items**
>
> 1. **A measured number is attributed to the wrong shape (setWindowFields).**
>    - Finding 5 and the ledger row `aggregate-setWindowFields/10-partitions/n=100000 = 11627 ms` mix two shapes. The same "10 partitions" operation is 194.6 ms at 10k documents in the Vector 1 ladder but 776 ms in Vector 5.
>    - My running-sum runs gave 184 ms (400 per partition), 704 ms (800 per partition, 10 partitions) and 6,983 ms (one partition of 8,000). `$rank` is quadratic too.
>    - At 100k documents in 10 partitions of 10,000, the same shape as Vector 5 would cost about 10 times the one-partition 10,000 figure (7.3 s in the report, about 11 s from my curve). That is roughly 70–110 s, not 11.6 s. This is an extrapolation, because a 100k run is over my time limit.
>    - The ledger figure understates that shape by about 6 to 9 times. The quadratic claim itself holds.
> 2. **Vector 3 contradicts finding 2.**
>    - The table says `insertOne` in a "fresh process" reads 65 bytes at 1,000 documents. Finding 2 says the first insert in a process reads the whole collection.
>    - My cold-process test on 10,000 documents gave 93 ms for the first `insertOne`, 14 ms for the second, 42 ms after an `updateOne`, and 13 ms after that. This supports finding 2 and shows the Vector 3 row was probably measured warm.
>    - A first write in each process also runs the `ensureRecovered` scan, a second full read that the report does not mention.
> 3. **`find().limit(n).toArray()` and `bulkWrite` inserts are listed but not ranked.**
>    - `find(...).limit(1).toArray()` loads the whole collection: 58–81 ms against 3–6 ms for `findOne({})` on 10,000 documents. The report records "find with projection .limit(1)" at 39.8 ms but never calls it out. The `streamIfScan` code path means only iteration streams.
>    - A `bulkWrite` of 2,000 `insertOne` operations took 25.3 s, against tens of milliseconds for one `insertMany` (the report measured 28 ms at 1,000). A `bulkWrite` of 200 `updateOne` at 10,000 documents took 14.4 s (72 ms each). The report folds these into finding 1, but the insert-only case is a separate, larger gap.
>
> **Spot-checks that held**
> - `updateOne` x 600: I got 10.5 s against the report's 9.3 s, which is consistent with host load.
> - `$merge` of 300 documents: 3.8 s against the report's 5.0 s.
> - `^(a|a)+$` at length 22: 661 ms, consistent with the report's 139 ms at 20 and 8.6 s at 26.
> - `$unwind`: 1,000 x 100 gave 255 ms. 100 x 1,000 gave 1.8 s for the same 100,000 rows, which confirms cost growing with array length. 1,000 x 1,000 gave 17.4 s against the report's 11.3 s, a gap that load explains.
> - `cloneDocument` per element in `execUnwind` matches the report's stated cause.
> - The key-state and rewrite mechanics behind finding 2 match what I saw.
> - I could not check the 3.7 GB heap abort within the disk and time limits.
>
> **(3) Verdict: AGREE, with corrections.** Finding 1 is real. I reproduced the cost of sequential `updateOne`, and `bulkWrite` is no cheaper than a loop. The report is largely sound and well-hedged. It should add the `$in`/`$nin`/`$or` list finding, fix the window-function row, and drop or qualify the "everything is linear above 10,000" sentence.
>
> **(4) Does my answer differ from the report's top finding?** Yes. My largest miss is the list-size `$in` cost, not finding 1.

**What I did with it** (each item re-checked by me before acting; this run's host load was 16–45):

- **`$in` list cost: confirmed and filed.** I reproduced the quadratic (unindexed 332 / 1,155 / 5,366 ms at 5,000 / 10,000 / 20,000 documents with a list of the same size) and read the cause in `src/query-matcher.ts` (`matchesIn` calls `inValues.some` per document value). Added as finding 9 and record `finding-3ec0df66`, with ledger rows and the Vector 5 rows. **I ranked it Low, not Medium as the reader suggests:** my figures are about half the reader's (the reader ran at a higher load), a list of tens to hundreds of values costs 0.06–0.12 s at 10,000 documents, and a second needs a list of thousands. The reader's `$nin`, `$or` and `deleteMany` rows were not re-measured and are quoted as the reader's.
- **"Everything is linear above 10,000": confirmed false, corrected** in the Advisory tail.
- **The `setWindowFields` row: confirmed mislabelled, corrected.** The Vector 1 `grp` field is `i % 100`, so that row is 100 partitions of 1,000, not 10 partitions. The label, the ledger name and the text of finding 5 are fixed. The reader's "about 70–110 s" for ten partitions of 10,000 documents is an extrapolation and I did not run it; finding 5 now says so. Finding 5's ranking and its quadratic claim stand.
- **Vector 3 "fresh process": confirmed wrong for the insert rows** (the harness inserted the 1,000 documents in the same process, so the key state was resident). The caption now says warm. This supports finding 2, which already says the cold case reads the whole file; no number in finding 2 changes.
- **`ensureRecovered` second scan on the first write per process: not verified, not added.** I did not trace it, so it is the reader's claim only.
- **`find().limit(1).toArray()` loads the collection: not filed.** My run gave 14 ms against 1 ms for `findOne({})` at 10,000 documents; it is the plain-read cost of finding 6, not a separate bottleneck. The "bulkWrite of inserts is a separate gap" point is the row already in Vector 2 ("bulkWrite, 10 insertOne" 100 ms: ten appends) and finding 1's loop-over-`this.insertOne` cause; I did not re-measure the reader's 2,000-insert 25 s.
- **Finding 1 stands as the top finding.** The reader reproduced it independently (10.5 s against 9.3 s for 600 `updateOne`).


## Trend ledger

One row per line: `name | severity | observed | ceiling | delta`. Names are stable; severity is the finding's rank (`clean` for a clean row, `info` for a calibration row). Sizes in `n=`; `warm` and `cold` as defined above; all from build `main` at `7ed9458` unless the name says `0.2.0`. Values are warm medians in ms unless the name gives a unit.

```
insertOne/warm/n=100/median-ms | clean | 10.31 | C1 | new
insertOne/warm/n=10000/median-ms | clean | 10.45 | C1 | new
insertOne/warm/n=100000/median-ms | clean | 10.17 | C1 | new
insertOne/cold-first-write/n=10000/ms | clean | 83.7 | MAN-85 87 | new
insertOne/cold-first-write/n=100000/ms | clean | 566 | MAN-85 535 | new
insertOne/cold-first-write/n=500000/ms | clean | 2700 | MAN-85 2500 | new
insertOne/after-update/n=10000/median-ms | 2 | 55 | C1 | new
insertOne/after-update/n=100000/median-ms | 2 | 490 | C1 | new
insertOne/over-key-cap/n=1000000/median-ms | 2 | 11603 | C5 | new
insertOne/over-key-cap/n=2000000/median-ms | 2 | 13357 | C5 | new
insertOne/cold/stored-gb=3.7-100kb-docs/outcome | 2 | FATAL-heap-abort | C3 | new
insertMany100/warm/n=100000/median-ms | clean | 10.82 | C1 | new
findOne-id/warm/n=10000/median-ms | 6 | 39.75 | C1 | new
findOne-id/warm/n=100000/median-ms | 6 | 360.23 | C1 | new
findOne-early-hit/warm/n=100000/median-ms | clean | 0.45 | C1 | new
find-indexed-eq/warm/n=10000/median-ms | 6 | 39.97 | C1 | new
find-toArray-all/warm/n=100000/median-ms | clean | 367.20 | C1 | new
find-sorted-limit10/warm/n=100000/median-ms | clean | 691.08 | C1 | new
find-sorted-limit10/n=100000/peak-rss-mb | clean | 405 | C3 | new
countDocuments/warm/n=100000/median-ms | clean | 349.85 | C1 | new
estimatedDocumentCount/warm/n=100000/median-ms | info | 53.69 | C1 | new
for-await-scan/n=2048mb/peak-rss-mb | clean | 370 | C3 | new
find-sorted/n=1024mb-1mb-docs/peak-rss-mb | 2 | 2743 | C3 | new
find-sorted/n=2048mb-1mb-docs/peak-rss-mb | 2 | 3194 | C3 | new
updateOne/warm/n=100/median-ms | 1 | 11.99 | C2 | new
updateOne/warm/n=1000/median-ms | 1 | 19.83 | C2 | new
updateOne/warm/n=10000/median-ms | 1 | 89.45 | C1 | new
updateOne/warm/n=100000/median-ms | 1 | 758.27 | C5 | new
updateOne/n=2048mb-1mb-docs/median-ms | 2 | 11636 | C5 | new
updateOne-xN/n=600/total-ms | 1 | 9297 | C2 | new
updateOne-xN-parallel/n=1000/total-ms | 1 | 28608 | C2 | new
bulkWrite-updates/n=600/total-ms | 1 | 9306 | C2 | new
bulkWrite-5-updates/fs-fsyncs-per-call | 1 | 10 | 2 | new
updateMany/n=600/total-ms | clean | 31 | C2 | new
deleteOne-xN/n=600/total-ms | 1 | 13603 | C2 | new
replaceOne/warm/n=10000/median-ms | 1 | 89.01 | C1 | new
createIndex/warm/n=10000/median-ms | clean | 40.06 | C1 | new
createIndex-unique/warm/n=100000/median-ms | clean | 452.18 | C1 | new
index-count-8/insertOne/n=10000/median-ms | clean | 67.8 | C1 | new
merge-new-target/n=1000/ms | 3 | 20213 | C1 | new
merge-new-target/n=1000/fsyncs | 3 | 1998 | 2 | new
out/n=100000/ms | clean | 316 | C1 | new
aggregate-lookup/1000x1000/ms | clean | 73.4 | C1 | new
aggregate-lookup/10000x10000/ms | 4 | 6802 | C5 | new
aggregate-lookup/30000x30000/ms | 4 | 65120 | C5 | new
aggregate-lookup-indexed/10000x10000/ms | 4 | 7067 | C5 | new
aggregate-lookup-pipeline/1000x1000/ms | 4 | 358.6 | C1 | new
aggregate-lookup-pipeline/10000x10000/ms | 4 | 35456 | C5 | new
aggregate-graphLookup-chain/depth=10000/ms | 4 | 6796 | C5 | new
aggregate-graphLookup-all/n=10000/maxDepth=3/ms | 4 | 26324 | C5 | new
aggregate-unwind/1000x1000/ms | 5 | 11286 | C5 | new
aggregate-unwind/100x10000/ms | 5 | 120487 | C5 | new
aggregate-unwind/1000x1000/peak-rss-mb | 5 | 456 | C3 | new
aggregate-setWindowFields/one-partition/n=10000/ms | 5 | 7310 | C5 | new
aggregate-setWindowFields/100-partitions-of-1000/n=100000/ms | 5 | 11627 | C5 | new
aggregate-group/warm/n=100000/median-ms | clean | 428.90 | C1 | new
aggregate-facet/warm/n=100000/median-ms | clean | 442.08 | C1 | new
aggregate-unionWith/n=100000x100000/ms | clean | 439 | C1 | new
aggregate-densify/n=100000/ms | clean | 217 | C1 | new
aggregate-bucket/n=100000/ms | clean | 212 | C1 | new
nested-find/depth=1000/n=1000/ms | clean | 396.5 | C1 | new
nested-doc/depth=5000/outcome | info | stack-crash | C1 | new
array-arrayFilters/10000-elements-100-docs/ms | clean | 499 | C1 | new
regex/guard-bypass/^(a|a)+$/len=26/ms | 7 | 8592 | C5 | new
regex/guard-bypass/(a|aa)+$/len=26/ms | 7 | 91 | C5 | new
jsonSchema-filter/n=100000/median-ms | clean | 513 | C1 | new
collections-create/n=1000/ms | clean | 12057 | C5 | new
listCollections/n=1000/ms | clean | 1.0 | C1 | new
db-stats/collections=1000/ms | info | 198 | C1 | new
dropDatabase/collections=1000/ms | clean | 59 | C1 | new
concurrent-insertOne-one-collection/n=500/total-ms | info | 6406 | C5 | new
cursor-scan-writer-wait/n=50000/ms | clean | 48 | C1 | new
idle-rss/collections=1000/mb | clean | 104 | C3 | new
gridfs-write/mb=500/ms | clean | 946 | C1 | new
gridfs-read/mb=500/peak-rss-mb | clean | 150 | C3 | new
parse-series/findOne/n=1/per-call-ms | clean | 0.51 | pre-MAN-87 0.54 | new
parse-tripwire/findOne/n=1/per-call-ms | clean | 0.57 | off 0.51 | new
bson7/find-toArray/n=10000/median-ms | clean | 44.99 | bson6 41.44 | new
0.2.0/insertOne/warm/n=10000/median-ms | info | 121.70 | main 10.45 | new
0.2.0/updateOne/warm/n=10000/median-ms | info | 116.64 | main 89.45 | new
size-warning/count-threshold/bytes-at-261b-docs | 2 | 2610000 | byte trigger 256mb | new
size-warning/1gb-of-1mb-docs/warned | 2 | no | C1 | new
size-warning/heap-abort-onset-gb | 2 | 3.7 | C3 | new
find-in-list/unindexed/docs=10000/list=10000/ms | 9 | 1155 | C5 | new
find-in-list/unindexed/docs=20000/list=20000/ms | 9 | 5366 | C5 | new
find-in-list/unindexed/docs=10000/list=100/ms | clean | 60 | C5 | new
find-in-list/_id/docs=10000/list=10000/ms | 9 | 653 | C5 | new
npm-test/wall-seconds | info | 525 | C4 | new
npm-test/tests-failed | clean | 0 | 0 | new
npm-test/longest-file-seconds | info | 482 | C4 | new
typecheck/wall-seconds | clean | 3.0 | C4 | new
build/wall-seconds | clean | 1.6 | C4 | new
```
