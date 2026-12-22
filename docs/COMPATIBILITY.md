# Compatibility Matrix

MangoDB aims to be a drop-in replacement for MongoDB during development and testing. This document details what's supported, what's not, and known behavioral differences.

This page is the one support table and the one register of deviations. The other docs link here and do not repeat it, so a difference is written down once. It carries no coverage counts: the tables list names, and a name is either there or it is not. Every claim here was checked against mongod (8.2.4, and the dual-target suite passes on 8.3, which MangoDB tracks) or is pinned by a test named beside it.

- [API surface](#api-surface): the driver methods MangoDB lacks, and the one it adds
- [Deviations](#deviations): behaviour that differs from MongoDB, one row each
- [Options](#options): which options each method honours (machine-checked)
- [Errors](#errors): error shape, codes and known differences

---

## Query Operators

### Comparison

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$eq` | Yes | |
| `$ne` | Yes | |
| `$gt` | Yes | |
| `$gte` | Yes | |
| `$lt` | Yes | |
| `$lte` | Yes | |
| `$in` | Yes | |
| `$nin` | Yes | |

### Logical

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$and` | Yes | |
| `$or` | Yes | |
| `$not` | Yes | |
| `$nor` | Yes | |

### Element

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$exists` | Yes | |
| `$type` | Yes | Full BSON type support |

### Array

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$all` | Yes | |
| `$elemMatch` | Yes | |
| `$size` | Yes | |

### Evaluation

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$expr` | Yes | Aggregation expressions in queries |
| `$mod` | Yes | |
| `$regex` | Yes | With `$options` support |
| `$text` | Yes | Requires text index |
| `$comment` | Yes | No-op, for logging/profiling |
| `$jsonSchema` | Yes | JSON Schema draft 4 with BSON extensions |
| `$where` | No | JavaScript execution not supported. As a top-level filter key it silently matches nothing; see [Deviations](#deviations) |
| `$sampleRate` | No | A query operator, not an expression. Silently matches nothing, even at rate 1; see [Deviations](#deviations) |
| `$alwaysTrue` | No | Silently matches nothing; see [Deviations](#deviations) |
| `$alwaysFalse` | Yes | Matches nothing, as on the server |

### Geospatial

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$geoWithin` | Yes | All shape specifiers |
| `$geoIntersects` | Yes | |
| `$near` | Yes | Requires geo index |
| `$nearSphere` | Yes | Requires geo index |

### Bitwise

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$bitsAllClear` | Yes | |
| `$bitsAllSet` | Yes | |
| `$bitsAnyClear` | Yes | |
| `$bitsAnySet` | Yes | |

---

## Update Operators

### Field Updates

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$set` | Yes | |
| `$unset` | Yes | |
| `$inc` | Yes | |
| `$mul` | Yes | |
| `$min` | Yes | |
| `$max` | Yes | |
| `$rename` | Yes | |
| `$currentDate` | Yes | |
| `$setOnInsert` | Yes | |

### Array Updates

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$push` | Yes | With `$each`, `$position`, `$slice`, `$sort` |
| `$pull` | Yes | With query conditions |
| `$addToSet` | Yes | With `$each` |
| `$pop` | Yes | |
| `$pullAll` | Yes | |

### Positional Updates

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$` | Yes | The element the query matched through, decided by the query matcher; see below |
| `$[]` | Yes | All elements |
| `$[<identifier>]` | Yes | With `arrayFilters` |

The positional `$` takes the index the server reports for the query (its `elemMatchKey`), and the update fails with code 2 ("The positional operator did not find the match needed from the query.") when no condition matched through an element. The rules, each checked against mongod in `test/integration/update/positional-matcher.test.ts`: there is one index per query, whatever path the `$` is on; only the outermost array on a path counts; every condition is tried alone (`{$gt: 3, $lt: 5}` positions at the first element above 3), and the last to match wins, in the server's order of expression types and then paths; `$ne`, `$nin`, `$not`, `$size`, `$or`, `$nor`, a whole-array operand and a numeric path segment record no element. One server optimization is replicated for equalities only: an `$or` of equalities on one path is an `$in`. Known differences: the matcher still disagrees with the server about whether a document matches for `$mod` over array elements, `$ne` through an array of documents, and a dotted path into an array of arrays, so an update positioned by those conditions differs too.

### Bitwise Updates

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$bit` | Yes | `and`, `or`, `xor` |

### Pipeline-Style Updates

`updateOne`, `updateMany`, `findOneAndUpdate` and `updateOne`/`updateMany` in `bulkWrite` take an array of stages as the update, run by the aggregation engine on each matched document. The checks, their order and their texts were probed on mongod 8.2.

| Rule | MangoDB |
|------|---------|
| Allowed stages | `$addFields`/`$set`, `$project`/`$unset`, `$replaceRoot`/`$replaceWith` (and `$fill` with a constant `value`). Any other stage is code 72, `<stage> is not allowed to be used within an update`; a stage the server rewrites first is named as what it became (`$count`, `$bucket` and `$sortByCount` as `$group`) |
| Empty pipeline, or no stage whose first key is an operator | The driver's own error, before anything is sent: `MongoInvalidArgumentError: Update document requires atomic operators`, with no `code`. The server accepts `[]`; the driver does not. `bulkWrite` raises it before running any operation. A plain document of fields (`{ a: 1 }`) is not yet refused the way the driver does (finding-06bb7491) |
| Pipeline with a non-empty `arrayFilters` | Code 9. `updateOne`/`updateMany`/bulk: `arrayFilters may not be specified for pipeline-style updates`; `findOneAndUpdate`: `Cannot specify 'arrayFilters' and a pipeline update` |
| Order of the checks | Stage is an object (14), stage shape (40323, 40324), `arrayFilters` (9), parse of the allowed stages, then the first stage that is not allowed (72). All run before any document is matched |
| `_id` | One the pipeline changes is code 66 (`After applying the update, the (immutable) field '_id' was found to have been altered to _id: ...`). One it removes is put back, and the document counts as modified |
| `modifiedCount` | By document equality: a no-op pipeline gives `matched: n, modified: 0` |
| Upsert | Starts from the filter's equality fields, runs the pipeline, then generates an `_id` if there is none; a pipeline that changes the filter's `_id` is code 66 |
| `$$NOW` | One instant for every document of one call |
| `$$CLUSTER_TIME` | Code 10071200, `system variable $$CLUSTER_TIME is not available in standalone mode`, in an update as in `aggregate`: MangoDB is a standalone server. A fresh standalone mongod 8.3 does the same; one that had been running a long test suite was seen to answer a fixed `Timestamp` instead, so the update test accepts either from the server |

Known differences:
- The allowed stages are parsed at the command, by the same stage preparation `aggregate` makes (MAN-96; see [Expressions are parsed at the command](#expressions-are-parsed-at-the-command)): no stage runs on a dry input, and an invalid argument or expression is raised whether or not anything matches, on an absent, empty or non-matching collection. A malformed expression is a write error, as on the server: `updateOne` has no `codeName` (`$arrayElemAt: [[1]]` is code 16020), `findOneAndUpdate` has one (`Location16020`), and an ordered `bulkWrite` reports one `writeErrors` entry after running the operations before it. Only a malformed stage envelope (14, 40323, 40324) fails the whole command. The pipeline is parsed before the filter, so a malformed expression beats a malformed filter. The gaps listed under [Expressions are parsed at the command](#expressions-are-parsed-at-the-command) apply here too.
- A disallowed stage whose own specification is also invalid (`{ $skip: {} }`) is refused as not allowed, not for its specification.
- In `bulkWrite`, a pipeline the server cannot parse (code 14, 40323, 40324) is raised as a bulk error with no write errors, as on the server, but the operations before it have already run; the server sends one command per run of operations.
- `$add` of a Decimal128 and `$set` of `a.0` over an array behave as the aggregation engine does today (finding-06bb7491).

---

## Aggregation Stages

### Supported Stages

| Stage | Notes |
|-------|-------|
| `$addFields` | |
| `$bucket` | |
| `$bucketAuto` | |
| `$count` | |
| `$densify` | Fill gaps in sequences |
| `$documents` | Must be first stage |
| `$facet` | Multiple sub-pipelines |
| `$fill` | `value`, `locf`, `linear` methods |
| `$geoNear` | Must be first stage |
| `$graphLookup` | Recursive traversal |
| `$group` | |
| `$limit` | |
| `$lookup` | Both forms: `localField`/`foreignField`, and `let` with `pipeline` |
| `$match` | |
| `$merge` | `whenMatched`, `whenNotMatched`, custom `on` fields, pipeline form, `into: { db, coll }` for another database |
| `$out` | Must be final stage; `{ db, coll }` writes to another database |
| `$project` | |
| `$redact` | `$$DESCEND`, `$$PRUNE`, `$$KEEP` |
| `$replaceRoot` | |
| `$replaceWith` | |
| `$sample` | |
| `$set` | Alias for `$addFields` |
| `$setWindowFields` | |
| `$skip` | |
| `$sort` | |
| `$sortByCount` | |
| `$unionWith` | |
| `$unset` | |
| `$unwind` | With `preserveNullAndEmptyArrays` |

### Not Supported Stages

| Stage | Reason |
|-------|--------|
| `$changeStream` | Requires change streams |
| `$collStats` | No equivalent. `collection.stats()` exists on MangoDB only; see [API surface](#api-surface) |
| `$indexStats` | No query planner |
| `$listSessions` | No session support |
| `$planCacheStats` | No query planner |
| `$search` | Atlas-only feature |
| `$searchMeta` | Atlas-only feature |

---

## Expression Operators

Expression operators are used in aggregation pipelines. See [API.md](./API.md) for syntax examples.

### Categories

| Category | Notes |
|----------|-------|
| Arithmetic | `$add`, `$subtract`, `$multiply`, `$divide`, `$mod`, `$abs`, `$ceil`, `$floor`, `$round`, `$trunc`, `$sqrt`, `$pow`, `$exp`, `$ln`, `$log`, `$log10`, `$rand` |
| String | `$concat`, `$toLower`, `$toUpper`, `$trim`, `$split`, `$substrCP`, `$regexMatch`, etc. |
| Array | `$arrayElemAt`, `$first`, `$last`, `$size`, `$filter`, `$map`, `$reduce`, etc. |
| Set | `$setUnion`, `$setIntersection`, `$setDifference`, `$setEquals`, `$setIsSubset`, `$allElementsTrue`, `$anyElementTrue` |
| Date | `$year`, `$month`, `$dayOfMonth`, `$dateAdd`, `$dateDiff`, `$dateToString`, etc. |
| Comparison | `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$cmp` |
| Conditional | `$cond`, `$ifNull`, `$switch`, `$let` |
| Type | `$type`, `$toBool`, `$toDate`, `$toDouble`, `$toInt`, `$convert`, etc. |
| Boolean | `$and`, `$or`, `$not` |
| Object | `$getField`, `$setField`, `$mergeObjects` |
| Accumulator | `$sum`, `$avg`, `$min`, `$max`, `$stdDevPop`, `$stdDevSamp` as expressions (`$project`, `$addFields`, `$expr`...): one operand that is an array aggregates its elements, otherwise the operands are aggregated. The same engine as `$group` and `$setWindowFields` |
| Trigonometry | See below |
| Literal | `$literal`: the operand is returned unparsed, so `{ $literal: '$k' }` is the string `"$k"` and `{ $literal: { $x: 1 } }` is the document `{ $x: 1 }` |

### Trigonometry Operators

| Operator | Supported | Notes |
|----------|-----------|-------|
| `$sin` | Yes | Sine (radians) |
| `$cos` | Yes | Cosine (radians) |
| `$tan` | Yes | Tangent (radians) |
| `$asin` | Yes | Arc sine |
| `$acos` | Yes | Arc cosine |
| `$atan` | Yes | Arc tangent |
| `$atan2` | Yes | Arc tangent of y/x (2 args) |
| `$sinh` | Yes | Hyperbolic sine |
| `$cosh` | Yes | Hyperbolic cosine |
| `$tanh` | Yes | Hyperbolic tangent |
| `$asinh` | Yes | Inverse hyperbolic sine |
| `$acosh` | Yes | Inverse hyperbolic cosine |
| `$atanh` | Yes | Inverse hyperbolic tangent |
| `$degreesToRadians` | Yes | Degrees to radians |
| `$radiansToDegrees` | Yes | Radians to degrees |

### Not Supported

| Operator | Reason |
|----------|--------|
| `$accumulator` | JavaScript execution |
| `$function` | JavaScript execution |
| `$getField` (with $$) | Limited variable support |
| `$meta` | No text search scoring |

---

## Index Types

| Type | Supported | Options |
|------|-----------|---------|
| Single Field | Yes | `unique`, `sparse`, `name`, `hidden` |
| Compound | Yes | Same as single field |
| Text | Yes | `weights`, `default_language` |
| TTL | Accepted and stored, **not enforced** | `expireAfterSeconds` is validated like the server (a negative value or a compound key is code 67) and kept in the index, but nothing deletes an expired document. See [Deviations](#deviations) |
| Partial | Yes | `partialFilterExpression` |
| 2d | Yes | Flat/planar geometry |
| 2dsphere | Yes | Spherical geometry |
| Hashed | Yes | Cannot be unique |
| Wildcard | Yes | `wildcardProjection` |

**Note**: Indexes enforce constraints, and `find`, `findOne` and `countDocuments` use one to narrow the documents they check (equality, ranges, a compound index's leading fields; never a multikey index, and the matcher still decides every row). There is no cost-based planner, no covered query and no `explain`; every other query is a collection scan. The rules are in `docs/areas/indexes.md`.

---

## Collection Methods

### Fully Supported

- `insertOne`, `insertMany`
- `find`, `findOne`
- `updateOne`, `updateMany`, `replaceOne`
- `deleteOne`, `deleteMany`
- `findOneAndUpdate`, `findOneAndReplace`, `findOneAndDelete`
- `bulkWrite` (ordered and unordered)
- `aggregate`
- `countDocuments`, `estimatedDocumentCount`, `distinct`
- `createIndex`, `createIndexes`, `dropIndex`, `dropIndexes` (`dropIndexes` differs from the driver, see [Deviations](#deviations); `expireAfterSeconds` is stored, not enforced)
- `indexes`, `listIndexes`
- `drop`, `rename`

Every update entry point (`updateOne`, `updateMany`, `findOneAndUpdate`, and `updateOne`/`updateMany` in `bulkWrite`) runs one shared core, so each applies `upsert`, `arrayFilters` and the positional `$` the same way. The options each method honours are listed under [Options](#options).

Methods the driver has and MangoDB lacks (`watch`, the bulk-operation builders, `count`, ...) are listed per class under [API surface](#api-surface), with what to use instead.

## Options

Each method honours the options listed below and no others. An option a method does not honour is not ignored: it throws `UnsupportedOptionError` (a `MongoServerError` with code 72, `name` `'UnsupportedOptionError'`, and `method` and `option` fields). It throws before anything is read or written, including inside `bulkWrite`, where it is thrown as itself rather than reported as a write error. An option set to `undefined` counts as absent, as it does for the driver.

The lists in the two tables are the code's own (`HONOURED_OPTIONS` and `NO_EFFECT_OPTIONS` in `src/options.ts`); `test/unit/compatibility-options.test.ts` fails when this page and the code disagree in either direction. To add an option to a method, add it to `HONOURED_OPTIONS` and to its row here.

### Honoured options per method

A bulk operation is listed as `bulkWrite.<operation>`; its `filter`, `update`, `replacement` and `document` are the operation itself, not options.

| Method | Honoured options |
|--------|------------------|
| `insertOne` | none |
| `insertMany` | `ordered` |
| `find` | `projection`, `sort`, `skip`, `limit`, `hint` |
| `findOne` | `projection`, `sort`, `skip`, `hint` |
| `aggregate` | `hint` |
| `countDocuments` | `skip`, `limit`, `hint` |
| `estimatedDocumentCount` | none |
| `distinct` | `hint` |
| `deleteOne` | `hint` |
| `deleteMany` | `hint` |
| `updateOne` | `upsert`, `arrayFilters`, `hint` |
| `updateMany` | `upsert`, `arrayFilters`, `hint` |
| `replaceOne` | `upsert`, `hint` |
| `findOneAndUpdate` | `upsert`, `arrayFilters`, `hint`, `sort`, `projection`, `returnDocument` |
| `findOneAndReplace` | `upsert`, `hint`, `sort`, `projection`, `returnDocument` |
| `findOneAndDelete` | `hint`, `sort`, `projection` |
| `bulkWrite` | `ordered` |
| `bulkWrite.insertOne` | none |
| `bulkWrite.updateOne` | `upsert`, `arrayFilters`, `hint` |
| `bulkWrite.updateMany` | `upsert`, `arrayFilters`, `hint` |
| `bulkWrite.replaceOne` | `upsert`, `hint` |
| `bulkWrite.deleteOne` | `hint` |
| `bulkWrite.deleteMany` | `hint` |

### Accepted, no effect

Every method accepts these and does nothing with them, because none can change what a single-process file store returns. Keep them apart from the honoured options above: passing them does not make MangoDB behave as the option says.

| Option | Note |
|--------|------|
| `writeConcern` | Every write is acknowledged once it is on disk: the file is renamed into place (update, replace, delete), or the commit line of an appended batch is fsynced (insert) |
| `readConcern` | Only `level` `local`, `available`, `majority` or `linearizable` (or no level); `snapshot` and the rest throw |
| `readPreference` | One copy of the data |
| `maxTimeMS` | No time limit is applied |
| `timeoutMS` | No time limit is applied |
| `comment` | Not recorded |
| `batchSize` | A cursor reads as it is iterated |
| `allowDiskUse` | Nothing spills to disk |
| `noCursorTimeout` | A cursor has no timeout |
| `w` | Write concern field |
| `j` | Write concern field |
| `wtimeout` | Write concern field |

`session` is accepted only as `undefined`; MangoDB has no sessions or transactions, so a session object throws.

### Accepted, no effect, one method only

Accepted without effect by one method, because the server ignores them there too; every other method refuses them (or honours them, as `find` does `limit`):

| Method | Option | Note |
|--------|--------|------|
| `findOne` | `limit` | `findOne` always returns one document; mongod ignores any `limit` (0, 5, -3 and NaN all return the first match), while `find` and `countDocuments` honour it |

### Contract change: options that used to be ignored now throw

Before MAN-74 (finding-86f19d93) these were accepted and silently dropped, so `find(f, { collation: { locale: 'en', strength: 2 } })` returned 1 row where MongoDB returns 2. They now throw `UnsupportedOptionError` on every method:

- options that change a result: `collation`, `let`, `bypassDocumentValidation`, `min`, `max`, `returnKey`, `showRecordId`, `allowPartialResults`, `singleBatch`, `explain`, `includeResultMetadata` (it changes the shape `findOneAnd*` returns), `forceServerObjectId`, `sort` on `replaceOne`, `out` and `cursor` on `aggregate`;
- cursor modes MangoDB does not have: `tailable`, `awaitData`, `oplogReplay`;
- BSON (de)serialization options, which the stored value or the returned value would depend on: `ignoreUndefined`, `checkKeys`, `serializeFunctions`, `raw`, `promoteLongs`, `promoteBuffers`, `promoteValues`, `useBigInt64`, `bsonRegExp`, `fieldsAsRaw`, `enableUtf8Validation`;
- a `session` that is not `undefined`, and a `readConcern` level other than the four above;
- any name no method lists, so a misspelt option fails instead of being ignored.

Also new in the same change, and also a tightening: a `hint` that names no index is now an error (code 2, as on the server) on every method that takes one (`find`, `findOne`, `countDocuments`, `distinct`, `aggregate`, `update*`, `replaceOne`, `delete*`, `findOneAnd*` and bulk operations), not only on a cursor's `.hint()`. `$natural`, `''`, `{}`, `_id_` and a real index (by name or key pattern) are valid. A collection that was never created accepts any hint, as on the server, except for an upsert. A hint that is neither a string nor an object is code 9. `countDocuments` honours `skip` and `limit`; `limit: 0` is an error (code 15958), as on the server.

---

## API surface

MangoDB has the driver's API for the operations in this page, not every class member. Code that must also run on real MongoDB should stay inside it. The two tables are machine-checked: `test/unit/compatibility-surface.test.ts` computes them from the installed `mongodb` types and from `src/`, and fails when a method is missing from a row or listed in a row it is not in. A driver upgrade that adds a method therefore fails that test until the method is listed here.

Properties (`options`, `namespace`, `readConcern`, `writeConcern`, `bsonOptions`, ...) are not mirrored either. `ObjectId`, `Binary` and the other BSON types are not exported by MangoDB: import them from `bson` (MangoDB's own dependency), or from `mongodb`.

### Not implemented

Public methods of the driver's class that the MangoDB class does not have, by the 6.21 driver. Calling one is a `TypeError` (not a function).

| Class | Methods |
|-------|---------|
| `MongoClient` | `appendMetadata`, `bulkWrite`, `startSession`, `watch`, `withSession`; the EventEmitter methods `addListener`, `emit`, `eventNames`, `getMaxListeners`, `listenerCount`, `listeners`, `off`, `on`, `once`, `prependListener`, `prependOnceListener`, `rawListeners`, `removeAllListeners`, `removeListener`, `setMaxListeners` |
| `Db` | `admin`, `collections`, `command`, `createCollection`, `createIndex`, `dropCollection`, `indexInformation`, `profilingLevel`, `removeUser`, `renameCollection`, `runCursorCommand`, `setProfilingLevel`, `watch` |
| `Collection` | `count`, `createSearchIndex`, `createSearchIndexes`, `dropSearchIndex`, `indexExists`, `indexInformation`, `initializeOrderedBulkOp`, `initializeUnorderedBulkOp`, `isCapped`, `listSearchIndexes`, `options`, `updateSearchIndex`, `watch` |
| `FindCursor` | `addCursorFlag`, `addQueryModifier`, `allowDiskUse`, `batchSize`, `bufferedCount`, `clone`, `collation`, `comment`, `count`, `explain`, `filter`, `map`, `max`, `maxAwaitTimeMS`, `maxTimeMS`, `min`, `project`, `readBufferedDocuments`, `returnKey`, `rewind`, `showRecordId`, `tryNext`, `withReadConcern`, `withReadPreference`; the EventEmitter methods `addListener`, `emit`, `eventNames`, `getMaxListeners`, `listenerCount`, `listeners`, `off`, `on`, `once`, `prependListener`, `prependOnceListener`, `rawListeners`, `removeAllListeners`, `removeListener`, `setMaxListeners` |
| `AggregationCursor` | `addCursorFlag`, `addStage`, `batchSize`, `bufferedCount`, `clone`, `close`, `explain`, `forEach`, `geoNear`, `group`, `hasNext`, `limit`, `lookup`, `map`, `match`, `maxTimeMS`, `next`, `out`, `project`, `readBufferedDocuments`, `redact`, `rewind`, `skip`, `sort`, `stream`, `tryNext`, `unwind`, `withReadConcern`, `withReadPreference`; the EventEmitter methods `addListener`, `emit`, `eventNames`, `getMaxListeners`, `listenerCount`, `listeners`, `off`, `on`, `once`, `prependListener`, `prependOnceListener`, `rawListeners`, `removeAllListeners`, `removeListener`, `setMaxListeners` |

### What to use instead

Where there is a way that works on both targets:

| Instead of | Use |
|------------|-----|
| `find().project(spec)` | `find(filter, { projection: spec })`. The driver has `.project()`; MangoDB's cursor does not, so the old examples that called it threw `.toArray is not a function` |
| `initializeOrderedBulkOp()`, `initializeUnorderedBulkOp()` | `bulkWrite(ops, { ordered: true })`, `{ ordered: false }` |
| `count()` | `countDocuments()` |
| `watch()` | Poll with `find()`; there are no change streams |
| `Db.createIndex`, `Db.dropCollection`, `Db.renameCollection`, `Db.collections()` | `collection.createIndex`, `collection.drop()`, `collection.rename()`, `db.listCollections().toArray()` |
| `indexInformation()` | `collection.indexes()` or `listIndexes()` |
| `await cursor` of an aggregation (`next`, `forEach`, `for await`) | `await aggregate(...).toArray()`. A `FindCursor` supports `next`, `hasNext`, `forEach`, `stream`, `close` and `for await`; an aggregation cursor has only `toArray` |

### MangoDB-only

Public methods MangoDB has and the driver's class does not. Do not call these in code that must run on real MongoDB: it fails there.

| Class | Methods |
|-------|---------|
| `Collection` | `stats` |

## Deviations

Differences from MongoDB in behaviour, each checked on both targets (mongod 8.2.4, with the suite passing on 8.3, and MangoDB). Differences in options are under [Options](#options), in errors under [Errors](#errors), in names under [Database and collection names](#database-and-collection-names), in storage under [Architectural Differences](#architectural-differences).

| Case | MongoDB | MangoDB |
|------|---------|---------|
| TTL index: `createIndex({ at: 1 }, { expireAfterSeconds: 1 })` | A background task deletes expired documents about once a minute (a document dated 100 s ago was gone at 70 s) | The option is accepted, validated and stored, and listed by `indexes()`. **Nothing ever deletes the document** (still there at 70 s). Delete expired rows yourself with `deleteMany({ at: { $lt: cutoff } })` |
| `$where`, `$sampleRate`, `$alwaysTrue` as a top-level filter key, in `find` or in an aggregation `$match` | `$where` runs its function (`find`) or is refused with code 2, `$where is not allowed in this context` (`$match`); `$alwaysTrue` matches every document; `$sampleRate: 1` matches every document and `0` none | Match nothing, with no error (`$alwaysFalse` matches nothing on both) |
| `collection.dropIndexes(...)` | The driver's method takes options only and always drops every index but `_id_`: `dropIndexes(['a_1'])` leaves only `_id_` | Takes `'*'` or an array of names and drops exactly those: `dropIndexes(['a_1'])` leaves the other indexes. To drop one index on both targets use `dropIndex(name)` |
| `collection.stats()` | Not a method of the 6.x driver | Exists, and is the only extra method. See [MangoDB-only](#mangodb-only) |
| `find().project(spec)` | Supported | No `project` on the cursor; use `find(filter, { projection })` |
| `ObjectId`, `Binary` and the other BSON types | Exported by `mongodb` | Not exported by `@jkershaw/mangodb`; import from `bson` |
| A second `$geoNear` stage | Code 40603 (`$geoNear was not the first stage in the pipeline after optimization. Is optimization disabled or inhibited?`) | Not refused: the pipeline runs. A `$geoNear` after any other stage but an empty `$match` is refused with 40603 on both |
| `createIndex` on a collection that does not exist yet | Creates the collection; `listCollections()` lists it | `listCollections()` does not list it |
| Two arrays in one key of a **non-unique** compound index, e.g. `createIndex({ a: 1, b: 1 })` then `insertOne({ a: [1, 2], b: [1] })` | Code 171, `cannot index parallel arrays [b] [a]` | Accepted. A **unique** compound index refuses it with 171 on both, because a unique key cannot be defined without the rule |
| `createIndexes` with a batch in which one spec conflicts (85, 67, ...) | The whole batch fails and no index is created | The specs before the conflicting one are created, then it fails |
| A collection that reaches 10,000 documents | Nothing: the server has no such limit | One process warning (`MangoDBWarning`, code `MANGODB_COLLECTION_SIZE`) the first time a handle sees the collection at 10,000 live documents: while an insert or rewrite brings it there, or while a read scans or counts that far. Once per collection file per process, however many handles, clients or operations touch it; dropping and recreating the collection does not warn again, and the process-wide set means a short-lived process warns again. It names the namespace and the count ("at least" when a scan saw it), and points at `insertMany` instead of looping `insertOne` and at the option. Silence it with `new MangoClient(dir, { warnOnCollectionSize: false })` (covers `$lookup`, `$merge`, `$out` and `rename()` handles too; an unknown option or a non-boolean value throws), with `node --no-warnings`, or by filtering `process.on('warning')` on the code. **Not covered:** a read that stops early (`findOne`, breaking out of a cursor) never counts that far, `db.stats()` does not warn, a collection of a few thousand very large documents stays under the line (the count is the only trigger), and a symlinked alias of the data folder is a different file to the once-per-file key |
| The file a collection is stored in, `<db>/<collection>.json` | Server-owned BSON files, not meant to be read or copied by hand | **NDJSON**: a header line `{"mangodb":"ndjson","v":1}`, one compact Extended JSON document per line, and commit lines (`["commit",n]`, with `["begin",bytes]` before each appended batch), so `jq -c .`, `grep` and `diff` work on it. An insert appends one batch to the end of the file; an update, replace or delete rewrites the file with only the live documents. A JSON-array file (what every earlier version wrote, or a `mongoexport --jsonArray` file copied into place) is still read, and its first write converts it. **The conversion is one way: a MangoDB from before this format cannot read an NDJSON file.** 0.2.0 throws `SyntaxError: Expected a JSON array in <file>` on every read and write and leaves the file as it is, so back up the folder before upgrading, and to go back (or to `mongoimport --jsonArray`) convert the file as [MIGRATION.md](./MIGRATION.md#convert-a-collection-file-back-to-a-json-array) shows. A file with a header `v` newer than the build reads is refused |

## Architectural Differences

These are fundamental differences from MongoDB's architecture:

| Aspect | MongoDB | MangoDB |
|--------|---------|---------|
| Storage | BSON binary format | Plain-text files, one per collection. See the file-format row under [Deviations](#deviations) |
| Query execution | Cost-based planner | An index narrows equality and range lookups; otherwise a collection scan. See [Index Types](#index-types) |
| Concurrency | Multi-process safe | One process per data directory; a second process can lose updates or leave a file the next read refuses as corrupt. See [Concurrency Limitations](./EDGE-CASES.md#concurrency-limitations) |
| Atomicity | Multi-document transactions | Single-document only |
| Memory | Streams large results | Streams a plain scan (iterate a cursor, `findOne`, counts) and an `insertOne` / `insertMany`; sorted, indexed, `$text` and geo queries, and every update, replace and delete, load the whole collection. See [Large collections](./EDGE-CASES.md#large-collections-and-cursor-iteration) |
| Authentication | Built-in auth | Filesystem permissions |

---

## Database and collection names

Names are caller input that becomes a file path, so every name goes through
one rule (`src/storage-paths.ts`): `<dataDir>/<db>/<collection>.json`, with
indexes in `<collection>.indexes.json`. Nothing a caller supplies can read,
write, create or delete a file outside `dataDir`.

**Database names** are refused the way the server refuses them: `/`, `\`,
space, `"`, `$`, a NUL, an empty name or one over 63 characters give
`InvalidNamespace` (73) (`Invalid database name: '<name>'`); a `.` gives the
driver's own `MongoInvalidArgumentError` (`Database names cannot contain the
character '.'`).

**Collection names** are accepted unless the server refuses them on every
path: empty, a NUL, or a leading `.` (73, `Collection names cannot start with
'.': <name>`). The server also accepts names that cannot be plain file names
(`a/b`, `a\b`, `x/../../../victim`, `x.indexes`), so MangoDB accepts them and
escapes the file name: `/` is `%2F`, `\` is `%5C`, the `.` of a trailing
`.indexes` is `%2E`, and a `%` that begins one of those escapes is `%25`. Every
other name keeps the file name it always had, so an existing store reads
unchanged, and `listCollections` and `db.stats()` count exactly the files a
collection could have written (`a.json.b`, `x.indexes` and `plain` are three
collections).

| Case | MongoDB | MangoDB |
|------|---------|---------|
| Empty database name | The driver silently uses the connection's default database (`test`) | Refused, 73 |
| When a bad database name is reported | On the first command, with a command-specific message (`Invalid namespace specified: a/b.c`, `Invalid database name: 'a/b'`) | From `client.db()` / `new MangoCollection()`, always `Invalid database name: 'a/b'` (same code) |
| A database name containing `$` | `dropDatabase`, `listCollections`, `stats` and reads accept it; writes refuse it | Refused from the start |
| `$out: { coll }` with no `db` | Refused, 40414 (`'$out.db' is missing but a required field`) | Refused the same way (it used to write to the source database) |
| `$` in a collection name, a `system.` prefix, a namespace over 255 bytes | Refused when the collection is created | Accepted by inserts and index builds, refused by `rename` |
| Collection names that differ only by case (`AbC`, `abc`) | Two collections | One file on a case-insensitive filesystem (macOS, Windows default): they collide |
| A collection whose file name exceeds 255 bytes (name plus `.indexes.json`) | Allowed up to 255 bytes of namespace | `ENAMETOOLONG` from the filesystem |
| A GridFS bucket named `x.json` | No such limit | Its folder is the data file of collection `x`; avoid the name |

A store written by an older version that held a name with `/` or `\` made a
nested path (`<db>/a/b.json`). The old code could create such files but never
listed them, and they are not migrated or listed now.

---

## Errors

Server-side failures are thrown as `MongoServerError`, the same shape the
`mongodb` driver gives you: `name` is `'MongoServerError'`, plus a numeric
`code`, the server's `codeName` (`Location<code>` for a bare assertion id),
`errmsg` and `errorResponse`. Messages are copied character for character from
mongod 8.3 (read from 8.2.4 where 8.3 gives the same text), including its prefixes (`Executor error during aggregate command on
namespace: <db>.<coll> :: caused by :: ...`, `Invalid $project :: caused by ::
...`, `Plan executor error during update :: caused by :: ...`). The suites
under `test/integration/errors/` pin each one against a real server.

As with the driver:

- single-document writes (`insertOne`, `updateOne`, `deleteOne`, ...) rethrow
  the write error, which has a `code` but no `codeName`;
- `insertMany` and `bulkWrite` throw `MongoBulkWriteError` (exported);
- argument checks the driver makes before sending throw its client-side classes
  (`MongoInvalidArgumentError`, ...).

The typed classes (`DuplicateKeyError`, `IndexNotFoundError`, ...) still
exist and work with `instanceof`, but their `name` is now `'MongoServerError'`.
`BadHintError.code` is 2 (BadValue), as on the server.

MangoDB tracks MongoDB 8.3, and where 8.3 differs from 8.2 it gives the 8.3 answer:

- `dropIndex` and `dropIndexes` of an index that does not exist (by name or by key) do nothing; servers before 8.3 throw 27 `IndexNotFound` there, and MangoDB does not. `dropIndex` on a collection that does not exist is still 26 `NamespaceNotFound`.
- A hint that names no index is the bare `hint provided does not correspond to an existing index` (code 2), and `$near` without a geo index the bare `unable to find index for $geoNear query` (code 291); 8.2 wrapped both in a dump of the planner's view of the query.
- `$$CLUSTER_TIME` is refused in an update as in `aggregate` (a fresh standalone server; see [Deviations](#deviations) for the row).
- `$split`, `$replaceOne` and `$replaceAll` take a regular expression, and `$toString` and `$convert` to `string` write an object or an array as JSON.
- Smaller wording changes: `$documents` outside a database-level aggregate, an invalid `$near` point, `$toDouble` of text with no number, a whitespace-only date string, and `arrayFilters` with a pipeline in `findOneAndUpdate`.

Codes and messages of the errors users meet most, identical on both targets (probed on mongod 8.2.4; the dual-target suite passes on 8.3):

| Error | Code | Message |
|-------|------|---------|
| Duplicate key | 11000 | `E11000 duplicate key error collection: <db>.<coll> index: _id_ dup key: { _id: 1 }` (no `codeName`) |
| `dropIndex('_id_')` | 72 `InvalidOptions` | `cannot drop _id index` |
| `$text` without a text index | 27 `IndexNotFound` | `text index required for $text query` |
| `$near`, `$nearSphere` with no `2d` or `2dsphere` index | 291 | `unable to find index for $geoNear query` |
| `$geoNear` with no `2d` or `2dsphere` index | 27 | `$geoNear requires a 2d or 2dsphere index, but none were found` |
| `$geoNear` after another stage (`$limit`, `$sort`, a non-empty `$match`, ...) | 40603 | `$geoNear was not the first stage in the pipeline after optimization. Is optimization disabled or inhibited?` |
| `$geoNear` inside `$facet` | 40600 | `$geoNear is not allowed to be used within a $facet stage` |
| `$geoNear` without `near` | 5860400 | `$geoNear requires a 'near' argument` |
| TTL option below 0, or on a compound key | 67 `CannotCreateIndex` | `... :: caused by :: TTL index 'expireAfterSeconds' option cannot be less than 0`; `TTL indexes are single-field indexes, compound indexes do not support TTL. Index spec: ...` |

The position check comes before the index check: `[{ $match: { active: true } }, { $geoNear: ... }]` is 40603 with or without a geo index, and an empty `$match: {}` in front is optimized away, so that pipeline reports the missing index (27) instead. Both targets do the same.

Known differences:

| Case | MongoDB | MangoDB |
|------|---------|---------|
| Constant (literal) operator arguments | `Failed to optimize pipeline :: caused by :: ...` | Executor prefix |
| `find` runtime errors | `Executor error during find command: ...` | Bare inner message |
| `$group`/`$bucket` runtime errors (slot-based engine) | Different inner code, e.g. 7157700 | Classic-engine code |
| Invalid regex | PCRE wording | Common cases mapped to PCRE wording, others are V8's |
| Regex with a nested unbounded quantifier, e.g. `^(a+)+$` | Accepted; fails only if PCRE's match limit trips | Refused up front with `UnsafeRegexError` (code 51091, or 51111 in `$regexMatch`/`$regexFind`/`$regexFindAll`). See [Untrusted patterns](#untrusted-patterns) |
| Date-string parse errors | Include timelib diagnostics | First sentence only |
| An option MangoDB does not implement, e.g. `collation` | Honoured | Throws `UnsupportedOptionError` (code 72, MangoDB's own text). See [Options](#options) |
| Planner error text (`Tree:` dump) | Full canonical query | Exact for equality, comparison, `$in`, `$near`; approximate otherwise |

### Untrusted patterns

Do not pass untrusted patterns to `$regex`, `$regexMatch`/`$regexFind`/`$regexFindAll`, or
`$jsonSchema` `pattern`/`patternProperties`. MangoDB runs them in-process, on the event loop,
with JavaScript's regex engine, which has no timeout: one pattern that backtracks badly blocks
every other request in the process (`^(a+)+$` on 27 `a`s and a `!` takes about 0.9 s, and on 30
it does not finish in 25 s).

MangoDB refuses one common shape up front: a group that contains an unbounded quantifier (`*`,
`+`, `{n,}`) at any depth and is itself followed by an unbounded quantifier, such as `(a+)+`,
`(a*)*`, `(x+x+)+y` or `((a+)b)*`. The error is `UnsafeRegexError` (a `MongoServerError`;
catch it by `err.name === 'UnsafeRegexError'`), with the code each call site already uses for
an invalid pattern. Real MongoDB has no such error, so code that must behave the same on both
should not rely on it. The rule is a heuristic, not a sandbox:

- It does not catch alternation overlap (`(a|a)+$`, `(a|aa)+$`) or polynomial cases
  (`a*a*a*b`), which can still run for a long time.
- It refuses some patterns that are safe in practice, such as `(\d+,)*`, because it looks at
  the shape and not at what the group must match.
- There is no pattern length cap: a ten-character pattern can hang, so a cap would suggest a
  protection that is not there.

### Field names that are also built-in names

`__proto__`, `constructor` and `prototype` are ordinary field names, as on MongoDB: a path such
as `{$set: {'__proto__.x': 1}}` stores `{__proto__: {x: 1}}` as own fields, and the stored
document reads back the same. They never reach `Object.prototype` (MAN-60). The one thing that
differs from a plain JavaScript object is that a document holding an own `__proto__` field is
built with `Object.defineProperty`, so use `Object.hasOwn(doc, '__proto__')` to test for it.

### Filters are parsed at the command

A filter given to `find`, `findOne`, `countDocuments`, `distinct`, `deleteOne`, `deleteMany`,
`updateOne`, `updateMany`, `replaceOne`, `findOneAnd*`, `bulkWrite`, `listCollections`, to
`arrayFilters`, to `$pull` or inside an `$elemMatch` projection is parsed before anything runs,
as on the server (MAN-87): a malformed operator argument raises the server's code and message
on an absent, an empty, a non-matching or an indexed collection, in a branch of `$or` no
document reaches, and inside `$elemMatch`. A cursor parses at its first read (`find()` itself
throws nothing). The order is the server's: a negative `find` skip, then the filter, then a mixed
projection or a missing hint; an update's array filters (prefixed `Error parsing array filter ::
caused by ::`), its update document, its `$pull` conditions, then its filter. In an ordered
`bulkWrite` an operation is parsed when it is reached, so the operations before it have run.

Known gaps in the parse:

- `$where` is checked for its type only; its JavaScript is never parsed (top-level `$where` is
  not run: see [Deviations](#deviations)).
- `$jsonSchema` is checked for an object argument, well-formed `type`, `bsonType`, `required`,
  `properties`, `allOf`/`anyOf`/`oneOf` and `not`, in every sub-schema; an unknown keyword is not
  refused.
- `$near` is parsed for its argument and point; the server's error for another operator beside it
  (code 34413) is not raised, and a `$near` inside `$or` is `geo $near must be top-level expr`
  where the server reaches its index check.
- `$text` is checked for its argument; `$text` combined with a malformed branch reports the
  missing text index first on the server, the malformed branch first here.
- `$sampleRate`, `$alwaysTrue` and `$alwaysFalse` are checked for their argument but, as before,
  not evaluated.
- A `$pull` of a regex under a range operator names the field `(None)`; the server names `''`.
- A filter inside an aggregation (`$match`, a `$lookup`, `$facet` or `$unionWith` pipeline) is parsed at the command too (MAN-95).

### Expressions are parsed at the command

`$expr` (in any filter that is parsed at the command, above) and the field values of a
top-level `$project`, `$addFields` and `$set` are parsed before anything runs (MAN-88), with
`Invalid $project :: caused by ::` (or `$addFields`, `$set`) in the stage and no prefix in
`$expr`. The walk descends into every operand, an untaken `$cond` branch included, carrying the
variables in scope, and raises: an unknown operator (168; in a `$project` field position 31325),
a variable that is not defined here (17276; `$$DESCEND`, `$$PRUNE` and `$$KEEP` exist only in
`$redact`, as on the server), a bad field path or variable name (16872, 15998, 40353, 16410,
16412, and code 9), an operator object with several keys (15983, `$addFields` 40181) and, for
`$cond`, `$ifNull`, `$switch`, `$let`, `$map`, `$filter`, `$reduce` and the arithmetic,
comparison and boolean operators (MAN-89: argument counts 16020 and 28667, `$rand`'s argument
10065 and 3040501) and the string and regex operators (MAN-90: argument counts 16020, 28667 and
50723; the named parameters of `$trim`, `$ltrim`, `$rtrim` 50694-50696, `$regexMatch`,
`$regexFind`, `$regexFindAll` 51103 and 31022-31024, `$replaceOne`, `$replaceAll` 51747-51751),
the array, set and object-array operators (MAN-91: argument counts 16020, 28667 and 17045; the
`{n, input}` operators 5787801-5787907, `$zip` 34460-34467, `$sortArray` 2942500-2942507) and
the date operators (MAN-92: the extractors `$year` to `$isoDayOfWeek` 40535, 40536, 40539;
`$dateAdd`, `$dateSubtract` 5166400-5166402; `$dateDiff` 5166301-5166305; `$dateFromParts`
40489, 40516, 40518, 40519, 40525; `$dateToParts` 40520, 40522, 40524; `$dateFromString`
40540-40542; `$dateToString` 18534, 18628, 18629) and the type conversion, object and
trigonometry operators (MAN-93: argument counts 16020 for the trigonometric operators, `$type`
and `$isNumber` and 50723 for `$toInt`, `$toDouble`, `$toBool`, `$toDate`, `$toDecimal`, `$toLong`,
`$toObjectId`; `$convert`'s named parameters, code 9; `$getField` 3041701-3041703; `$setField`
4161100-4161103, 4161106-4161109), the operator's own argument errors. The accumulators
(MAN-94) are parsed the same way: in a top-level `$group` (its `_id` and every accumulator, in
key order: an accumulator given an array is 40237, an unknown one 15952, `$count` with anything
but `{}` 14, then the argument's own errors) and in the window functions of a top-level
`$setWindowFields` (`$count` with anything but `{}` is code 9), with no stage prefix as on the
server; so are `$sum`, `$avg`, `$min`, `$max`, `$stdDevPop` and `$stdDevSamp` as expressions (their
operands are walked; they have no arity error). `$bucket` and `$bucketAuto` read their `output` with
the same parse, at the command (MAN-95). An update pipeline is parsed the same way before any document
is matched (MAN-96): the allowed stages go through the stage preparation `aggregate` makes, including a
`$project` specification's own checks (51272, 31252-31254, 31310).

Known gaps in the parse:

- `$top`, `$bottom`, `$topN`, `$bottomN`, `$firstN`, `$lastN`, `$maxN`, `$minN`, `$median` and `$percentile` are not
  implemented as accumulators at all (15952), and the other window functions' arguments
  (`$derivative`, `$shift`, `$expMovingAvg`, ...) are walked, though the rank functions' "take no other arguments" check (5371601) is not made.
- A constant that is wrong in an arithmetic operator (`{$sqrt: -1}`, `{$ln: 0}`, `{$abs: [[1]]}`) is
  refused by the server when it optimizes the pipeline ("Failed to optimize pipeline"), which
  MangoDB does not do (MAN-48); use a field and the error is raised per document, as on the server.
  The same holds for a constant string or regex argument: a regex that does not compile, an
  `options` that is not a string or has an unknown flag (51111, 51108, 51106), `{$toUpper: {}}`.
  Likewise a constant array operand of the wrong type (`{$size: 1}`, `{$setUnion: {a: 1}}`,
  `{$arrayToObject: 1}`). In the date operators that is a `unit`, `startOfWeek` or `timezone` that
  names nothing (9, 5439016, 40485), an `amount`, `year` or other part of the wrong type and a
  constant format string; they are raised per document. The same holds in the type conversion,
  object and trigonometry operators for a constant that does not convert or is out of range
  (`{$toInt: 'abc'}`, `{$asin: 5}`, `{$mergeObjects: 1}`, `{$toObjectId: 'xyz'}`; code 241,
  50989, 40400 and others), and for `$convert`'s `to`, which names no type (`'bogus'`, `99`): the
  server reads it when it evaluates, or, with a constant `input` too, when it optimizes.
- MangoDB has no time zones. The `timezone` of a date operator is parsed (its expression is
  walked, as on the server) and then ignored by `$dateAdd`, `$dateSubtract`, `$dateDiff`,
  `$dateFromParts`, `$dateToParts`, `$dateFromString` and `$dateToString`, whose result is
  therefore always UTC; `$year` and the other extractors refuse the `{date, timezone}` form that
  names one (code 72). `$dateFromString` also ignores `format`.
- Every stage's arguments, and every `$lookup`, `$facet` and `$unionWith` pipeline, are parsed at
  the command (MAN-95), on an empty outer input too. The envelope errors (40323, 40324, 40601,
  40602, 73) still come first; the server applies the placement rules (40601, 40602) after the
  stages' arguments, so `[{$out: 'x'}, {$match: {a: {$in: 1}}}]` is 2 there and 40601 here. A
  `$densify` `bounds` of mixed types is 5946800 here and 5733406 on the server, and a `$bucket`
  with a bad `default` and an unknown option reports the option first (40197) where the server
  reports the `default`.
- When one expression has two errors, the walk raises an operator's argument error before one
  inside its operands; the server interleaves them (`{$cond: ['$$no', 1]}` is 17276 on the
  server, 16020 here).
- `$filter`'s `limit` is accepted, as on the server, but not applied.
- `$$CLUSTER_TIME` is refused when evaluated, not when parsed.

The rule is held in place by a test-only tripwire (MAN-97): with `MANGODB_PARSE_TRIPWIRE=1`, which
`npm test` sets, `matchesFilter` and `evaluateExpression` refuse a filter or expression that no command
walk visited. It is not on in production.

Follow-up work: the `find`/optimize prefixes and slot-based engine codes (MAN-48), PCRE/timelib/planner
wording (MAN-49), and a stored expression that is not parsed when it is stored: the server parses a
`createIndexes` `partialFilterExpression` (and a `createCollection` `validator`) when the command arrives, so
`createIndex({a: 1}, {partialFilterExpression: {a: {$in: 1}}})` is code 2 there and is accepted here, with the
error raised only when a document reaches the index (finding-cc7a0aa7). `createCollection` is not implemented.

---

## GridFS

`GridFSBucket` has the driver's API: `openUploadStream`, `openUploadStreamWithId`,
`openDownloadStream` / `openDownloadStreamByName` (with `start`/`end` byte ranges and
`revision`), `find`, `delete`, `rename` and `drop`, with the driver's error messages.
Import it from MangoDB instead of `mongodb`; everything after construction is the same code.

Storage differs on purpose:

| Aspect | MongoDB | MangoDB |
|--------|---------|---------|
| File rows | `<bucket>.files` collection | `<bucket>.files` collection (same) |
| File bytes | `<bucket>.chunks` collection | Plain files at `<dataDir>/<db>/<bucket>/<id>` |
| Chunk size | Splits bytes into chunks | Recorded as `chunkSize`; bytes are one file |

There is no `<bucket>.chunks` collection. Bucket names containing `/`, `\` or a null byte
are refused, because the name becomes a folder.

As in the driver, `end` defaults to `0` ("to the end of the file"), so pass both `start`
and `end` for a range: `openDownloadStream(id, { start: 100 })` alone fails with
`Stream start (100) must not be greater than stream end (0)` on both.

---

## Not Applicable Features

These features don't apply to file-based storage:

- **Transactions** - No ACID guarantees
- **Sessions** - No multi-operation tracking
- **Connection pooling** - Synchronous file access
- **Read/write concerns** - Single-node, synchronous
- **Replica sets** - Single node only
- **Sharding** - Single node only
- **Change streams** - No real-time notifications

---

## Recommended Use Cases

**Good fit:**
- Local development without MongoDB setup
- Unit and integration testing
- CI/CD pipelines
- Prototyping and learning
- Small datasets (< 10,000 documents per collection; MangoDB warns once when a collection reaches that, see [Deviations](#deviations))

**Not recommended:**
- Production deployments
- Large datasets
- More than one process on one data directory (a second process loses updates silently)
- High-throughput workloads
- Applications requiring transactions
