# Edge Cases and Gotchas

This document covers MongoDB behaviors that MangoDB replicates, plus known differences. Understanding these helps avoid surprises.

## Query Behavior

### Null Matching

`{ field: null }` matches **both** null values AND missing fields:

```javascript
// Documents:
// { value: null }
// { value: "something" }
// { other: "field" }  <- value is missing

await collection.find({ value: null }).toArray();
// Returns 2 documents: null value AND missing field

// To match only null (not missing):
await collection.find({ value: { $eq: null, $exists: true } }).toArray();
// Returns 1 document: only the null value
```

### Array Field Matching

A scalar query on an array field matches if **any** element matches:

```javascript
// Document: { tags: ["red", "blue", "green"] }

await collection.find({ tags: "red" }).toArray();     // Matches!
await collection.find({ tags: "yellow" }).toArray();  // No match
```

Exact array matching requires the exact array:

```javascript
await collection.find({ tags: ["red", "blue"] }).toArray();  // Exact match only
await collection.find({ tags: ["blue", "red"] }).toArray();  // Order matters - different array
```

### $elemMatch vs Implicit AND

Without `$elemMatch`, conditions can match different array elements:

```javascript
// Document: { results: [{ score: 80, passed: false }, { score: 60, passed: true }] }

// WITHOUT $elemMatch - matches! (score>=80 on elem 0, passed=true on elem 1)
await collection.find({
  "results.score": { $gte: 80 },
  "results.passed": true
}).toArray();

// WITH $elemMatch - no match (no single element has both)
await collection.find({
  results: { $elemMatch: { score: { $gte: 80 }, passed: true } }
}).toArray();
```

### $not Matches Missing Fields

`$not` inverts the condition, so missing fields often match:

```javascript
// Documents:
// { value: 30 }
// { other: "field" }  <- value is missing

await collection.find({ value: { $not: { $gt: 25 } } }).toArray();
// Returns the missing-field document! (can't be > 25 if it doesn't exist)
```

### $ne Matches Missing Fields

Similar to `$not`:

```javascript
// Documents:
// { status: "active" }
// { status: "inactive" }
// { name: "orphan" }  <- status is missing

await collection.find({ status: { $ne: "active" } }).toArray();
// Returns "inactive" AND the document with missing status
```

---

## Update Behavior

### $set Creates Nested Paths

Dot notation in `$set` creates the full path if it doesn't exist:

```javascript
// Document: { name: "Alice" }

await collection.updateOne(
  { name: "Alice" },
  { $set: { "address.city.name": "NYC" } }
);

// Result: { name: "Alice", address: { city: { name: "NYC" } } }
```

### $inc Creates Fields

`$inc` on a missing field creates it with the increment value:

```javascript
// Document: { name: "Alice" }

await collection.updateOne({ name: "Alice" }, { $inc: { score: 10 } });
// Result: { name: "Alice", score: 10 }
```

### $push on Non-Array Throws

```javascript
// Document: { name: "Alice" }

await collection.updateOne({ name: "Alice" }, { $push: { name: "Bob" } });
// Throws: "The field 'name' must be an array but is of type string"
```

### $addToSet Object Key Order

Objects with different key order are considered different:

```javascript
// Document: { items: [{ id: 1, name: "a" }] }

await collection.updateOne({}, { $addToSet: { items: { id: 1, name: "a" } } });
// No change - exact match exists

await collection.updateOne({}, { $addToSet: { items: { name: "a", id: 1 } } });
// ADDS the object! Different key order = different value
```

### Positional $ Requires Query Match

The `$` positional operator only works when the query matches an array element:

```javascript
// Document: { scores: [10, 20, 30] }

// Works - query matches an element
await collection.updateOne(
  { scores: 20 },
  { $set: { "scores.$": 25 } }
);

// Fails - query doesn't match array element
await collection.updateOne(
  { _id: someId },
  { $set: { "scores.$": 25 } }  // Error: no matching element
);
```

A condition on the whole array (`$ne`, `$nin`, `$size`, `$or`, an array equal to the whole array) matches the document but not an element, so it fails the same way. See [COMPATIBILITY.md](COMPATIBILITY.md#positional-updates) for which element is used when several conditions match.

---

## Sort Behavior

### BSON Type Ordering

MongoDB orders values by type first, then by value; the order is in the
[manual](https://www.mongodb.com/docs/manual/reference/bson-type-comparison-order/). MangoDB uses
that order for sort, indexes, `$gt`/`$gte`/`$lt`/`$lte`, `$min`/`$max` and the aggregation
comparison operators, through one comparison (`compare` in `src/bson-types.ts`). Its answers are
checked against a real MongoDB (8.2.4 and 8.3) for every BSON type. The differences that remain:

- Numbers of every class (JS number, `Int32`, `Double`, `Long`, `Decimal128`) are one bracket and
  compare by exact value, as on the server. `NaN` sorts before every number.
- Strings compare by UTF-8 byte (code point order), as on the server.
- Range operators (`$gt` and the like) are type-bracketed and match an array field when any
  element does, as on the server: `{ k: { $lt: 10 } }` does not match a `null` or missing `k`. The
  aggregation comparison operators (`$lt`, `$cmp`, `$eq`, `$in`, `$sortArray`) still differ on
  mixed types and arrays.
- Embedded documents are equal only with the same keys in the same order, in queries as on the
  server (`$jsonSchema` `enum` and `uniqueItems` ignore key order, as the server does).
- A `null`/missing document and an empty array sort as MongoDB does; an array sorts by its
  smallest (ascending) or largest (descending) element.

### Array Field Sorting

When sorting by an array field:
- **Ascending**: Uses minimum element
- **Descending**: Uses maximum element

```javascript
// Documents:
// { name: "A", scores: [10, 20, 30] }  <- min: 10, max: 30
// { name: "B", scores: [5, 15, 25] }   <- min: 5, max: 25

await collection.find({}).sort({ scores: 1 }).toArray();
// Order: B (min 5), A (min 10)

await collection.find({}).sort({ scores: -1 }).toArray();
// Order: A (max 30), B (max 25)
```

---

## Aggregation Behavior

### $toBool - Strings Are Always Truthy

All strings are truthy, including empty string:

```javascript
{ $toBool: "" }       // true (!)
{ $toBool: "false" }  // true (!)
{ $toBool: "0" }      // true (!)
{ $toBool: 0 }        // false
{ $toBool: null }     // null
```

### $toInt Truncates Toward Zero

Not the same as floor:

```javascript
{ $toInt: 3.9 }   // 3
{ $toInt: -3.9 }  // -3 (not -4)
```

### Date Operators Use UTC

All date operators return UTC values:

```javascript
// Date: 2023-06-15T14:30:00Z (UTC)

{ $hour: "$date" }       // 14 (UTC hour)
{ $dayOfWeek: "$date" }  // 5 (1=Sunday, 7=Saturday)
{ $month: "$date" }      // 6 (1-12, not 0-11)
```

### Variable Scoping in Expressions

`$map`, `$filter`, `$reduce` use `$$varName` syntax:

```javascript
{
  $filter: {
    input: "$scores",
    as: "s",
    cond: { $gte: ["$$s", 60] }  // Note: $$ prefix
  }
}
```

Default variable names:
- `$filter`, `$map`: `$$this`
- `$reduce`: `$$value` (accumulator), `$$this` (current)

---

## Index Behavior

### Indexes Narrow Some Queries

Indexes enforce constraints, and `find`, `findOne` and `countDocuments` use one to narrow some lookups; there is no cost-based planner. The rules are in [Index Types](./COMPATIBILITY.md#index-types).

### TTL Indexes Do Not Delete Anything

`expireAfterSeconds` is stored and never enforced, so an expired document stays; delete it yourself with `deleteMany`. See [Deviations](./COMPATIBILITY.md#deviations).

### Unique Index Allows One Null

A unique index allows one document with a null/missing value:

```javascript
await collection.createIndex({ email: 1 }, { unique: true });

await collection.insertOne({ name: "A" });  // OK - email missing
await collection.insertOne({ name: "B" });  // Error - duplicate null
```

### Unique Index Keys Each Array Element

A unique index on an array field keys every element, as MongoDB does, so two documents may not share one:

```javascript
await collection.createIndex({ tags: 1 }, { unique: true });

await collection.insertOne({ tags: ["a", "b"] });  // OK
await collection.insertOne({ tags: ["b", "c"] });  // Error 11000: dup key: { tags: "b" }
await collection.insertOne({ tags: ["x", "x"] });  // OK - a repeat inside one document is no conflict
```

An empty array is the key `undefined`, so two documents with `[]` clash (`dup key: { tags: undefined }`). A unique compound index cannot hold two arrays in one key (code 171). Data files written by an older version may hold documents that share an element; a write that touches one of those keys now fails. See [Deviations](./COMPATIBILITY.md#deviations) for the non-unique case.

### One Text Index Per Collection

A collection has one text index; a second one fails with code 67 (`only one text index per collection allowed`), or code 85 when it is the same index under another name or with other options. Put every field in one index: `createIndex({ title: "text", body: "text" })`.

### Cannot Drop _id Index

```javascript
await collection.dropIndex("_id_");
// Throws: "cannot drop _id index"
```

---

## JSON Storage Differences

MangoDB stores data as JSON, not BSON. A value keeps its BSON type through storage, and comes
back as **what the driver returns for the same insert**. That is not always the class that went
in, so the differences that remain are:

| Type | MongoDB (driver) | MangoDB |
|------|---------|---------|
| `undefined` | Stored explicitly | Stripped (treated as missing) |
| `NaN`, `Infinity`, `-Infinity`, `-0` | Stored as doubles | Kept (`{ $numberDouble }` in the file) |
| Binary data | Native BinData, read as `Binary` | `{ $binary: { base64, subType } }`, read back as `Binary` |
| Decimal128 | Read as `Decimal128` | Kept, read as `Decimal128`; **not** a JS number. `1.50` keeps its trailing zero |
| Long within ±2^53 | Read as a JS number | Same: a number (`$type` says `int` or `double` by JS shape, not `long`) |
| Long beyond ±2^53 | Read as `Long` | Same: `Long` |
| `Int32`, `Double` | Read as a JS number | Same: a number. `$type` of a stored `Int32(5)` or `Double(5)` is decided by the JS number, not by the class that was inserted |
| Timestamp, MinKey, MaxKey | Read as the bson class | Same |
| `BSONRegExp` and `RegExp` | Read as a native `RegExp` (driver flag mapping: `i`, `m`, and `s` becomes `g`; a JS `s`/dotAll, `u`, `y` flag is not stored) | Same |
| `$type: 'long'` and `$type: 'decimal'` | Match their own types | Match a stored `Long` beyond ±2^53 and a `Decimal128` |
| Arithmetic on `Long` and `Decimal128` (`$add` and the like) | Typed arithmetic | Not supported: those operators only know JS numbers |
| Ordering across `Long`, `Decimal128` and doubles | One numeric order | The same one numeric order (exact values): see [BSON Type Ordering](#bson-type-ordering) |

A value made by another copy of the `bson` package (the `mongodb` driver ships its own) is
recognised by its `_bsontype` tag, so an `ObjectId`, `Decimal128` or other bson value from the
driver's copy works anywhere one from MangoDB's copy does, and is read back as MangoDB's own
class.

### ObjectId Serialization

ObjectIds are serialized as extended JSON:

```javascript
// In file:
{ "_id": { "$oid": "507f1f77bcf86cd799439011" } }

// When queried, returns proper ObjectId instance
```

### Date Serialization

Dates are serialized as ISO strings:

```javascript
// In file:
{ "createdAt": { "$date": "2023-06-15T14:30:00.000Z" } }
```

### Other Typed Values

Every other BSON type is written in its MongoDB Extended JSON v2 canonical form, so the file
says what each value is. `$oid`, `$date` and `$binary` above are unchanged, so files written by
an earlier version read exactly as before.

```javascript
// In file:
{
  "price": { "$numberDecimal": "1.50" },
  "big": { "$numberLong": "9007199254740993" },
  "at": { "$timestamp": { "t": 1700000000, "i": 7 } },
  "re": { "$regularExpression": { "pattern": "ab+c", "options": "i" } },
  "lo": { "$minKey": 1 },
  "hi": { "$maxKey": 1 },
  "nan": { "$numberDouble": "NaN" }
}
```

### Binary Serialization

`Buffer`, `Uint8Array` and `Binary` values are serialized as extended JSON and read back as
a `Binary` (as the driver returns them):

```javascript
// In file:
{ "data": { "$binary": { "base64": "AQID", "subType": "00" } } }
```

Store file contents with `GridFSBucket` rather than in documents: collection files are
rewritten whole by every update, replace and delete, while GridFS bytes are plain files beside them.

---

## Large collections and cursor iteration

Each collection is one NDJSON file (the file-format row under
[Deviations](./COMPATIBILITY.md#deviations)). An `insertOne` or `insertMany`
appends to the end of it and loads no stored document, so its cost does not grow
with the collection once the process has its key state (the first insert in a
process scans the file once, and a collection over the key cap scans it on every
insert: see [TROUBLESHOOTING](./TROUBLESHOOTING.md#the-first-write-after-opening-a-large-collection-is-slow)).
An update, replace or delete rewrites the file with only the live documents, so
the whole collection is in memory whenever one of those runs. Reads can do
better.

### Which reads stream

A cursor that is **iterated** (`for await`, `next()`, `hasNext()`, `forEach()`,
`stream()`) reads the file as it goes, holding one document at a time, and
stops reading as soon as it has `skip + limit` matches. `findOne()` without a
`sort` does the same, stopping at the first match. `countDocuments()`,
`distinct()`, `estimatedDocumentCount()` and `collection.stats()` count or
collect without building the collection as an array.

These need the whole collection and load it, though iterating them still works
(the cursor runs the query once, then hands out the results):

- any `sort()`, and `hint({ $natural: -1 })`
- `$text` and `$near` / `$nearSphere`
- any filter an index can serve. `_id` is always indexed, so `findOne({ _id })`
  on a huge collection still loads it. The in-memory index is built from the
  whole collection; closing this needs a different storage format.
- `toArray()` always loads everything, as do `aggregate()` and every update,
  replace and delete. An upsert reads the file to match its filter, and an
  insert (`insertOne`, `insertMany`) does not.

Results are the same either way; only memory and early exit differ.

### An iterating cursor sees a snapshot

An iterating cursor holds no lock, so a slow consumer never blocks writes.
An update, replace or delete replaces the file by renaming a new one over it,
and an insert appends to the end of it; a cursor that has opened the file keeps
reading the version it opened either way. It sees the collection as of its
first read (the first `next()`), not as of `find()`, and never a half-written
file or later writes (an insert made after its first `next()` is not returned). MongoDB cursors are not snapshots in the
same way; a read that must see another call's write should start after it.

### Close what you abandon

Reaching the end, `break` out of `for await`, hitting the `limit`,
`close()` and destroying `stream()` all close the cursor and its file. A cursor
you stop reading without doing any of these keeps its file open until the
process exits, as an abandoned driver cursor holds its server cursor.

### Small deviations

- `toArray()` on a cursor that has not been iterated can be called again and
  returns the documents again; the driver returns `[]` the second time.
- After `close()`, a started cursor returns nothing more. The driver keeps
  handing out documents it had already received in its first batch.
- `sort`, `limit`, `skip` and `hint` throw `MongoCursorInUseError` (`Cursor is
  already initialized`) once reading has begun, as on the driver.

## Geospatial Gotchas

### Coordinate Order

GeoJSON uses `[longitude, latitude]`, not `[latitude, longitude]`:

```javascript
// Correct - New York City
{ type: "Point", coordinates: [-74.006, 40.7128] }

// Wrong - swapped coordinates give wrong results
{ type: "Point", coordinates: [40.7128, -74.006] }
```

### $near Requires Index

```javascript
// Throws without geo index
await collection.find({
  location: { $near: { $geometry: { type: "Point", coordinates: [0, 0] } } }
}).toArray();
// MongoServerError, code 291, message: unable to find index for $geoNear query
```

Match on `err.code === 291`, not on the text. The same error comes from MongoDB and MangoDB.

### $geoNear Must Be First Stage

```javascript
// Throws - not first stage
await collection.aggregate([
  { $match: { active: true } },
  { $geoNear: { near: { type: "Point", coordinates: [0, 0] }, distanceField: "dist" } }
]).toArray();
// MongoServerError, code 40603:
//   $geoNear was not the first stage in the pipeline after optimization. Is optimization disabled or inhibited?
```

An empty `$match: {}` in front is optimized away, so it does not count as a stage. With no geo index, a `$geoNear` that is first fails with code 27 (`$geoNear requires a 2d or 2dsphere index, but none were found`). Both codes, and the position-before-index order, are the same on MongoDB and MangoDB.

---

## Error Code Compatibility

MangoDB uses MongoDB's error codes and, for the errors users meet most (duplicate key 11000, index not found 27, cannot drop `_id` 72, `$text` without an index 27, the geo errors above), the same text. The table is in [COMPATIBILITY.md, Errors](./COMPATIBILITY.md#errors), the one place the codes are listed.

---

## GridFS: a file can be listed a moment before it can be read

An upload stores the file's row first and moves its bytes into place second, under the bucket lock. The row's unique `_id` is what refuses a second upload with the same id (code 11000) before anything on disk is touched, so the first file's bytes are never replaced or removed.

Between the two steps, which lasts one file move on the same disk, `find()` already lists the file but its bytes are not there yet. A download opened in that window fails with `FileNotFound: file <id> was not found` (`MongoRuntimeError`, `code: 'ENOENT'`), by id and by name, the same error as for a file that does not exist. It does not hang, return a short body or leak a raw `ENOENT`. A zero-length file has no bytes to wait for and downloads as empty.

Readers take no lock, so they are never blocked by the upload. A caller that learns of a file by listing it, from another request or stream, and gets `FileNotFound` can retry: the upload's `finish` event (or `await`ing its pipeline) is the point at which the bytes are readable. If the move fails, the row is deleted again and the upload fails with the move's error.

The window is tested in `test/integration/gridfs/commit-window.test.ts`.

---

## Concurrency Limitations

**One process per data directory.** A second process that writes to the same directory loses updates silently: each process keeps its own write queue, so two read-modify-write cycles can overlap, and the later one overwrites the earlier one. Often nothing throws and the loss shows only as a wrong count or a missing change; but two processes appending at once can also interleave their writes, and the next read then throws `Corrupt collection file <path>, line <n>: ...` (two processes inserting 150 documents each into one collection did this within one run). Recover from a backup; there is no repair.

```javascript
// DON'T: two processes on one data directory
// Process 1:
const client1 = new MangoClient('./data');

// Process 2:
const client2 = new MangoClient('./data');  // updates from either one can be lost
```

Inside one process there is no such limit. Every write to a collection queues behind every other write to its file, whichever `MangoClient`, database or collection object makes it, and whether it comes from `$merge`, `$out`, `rename` or `dropDatabase`. Two clients opened on the same directory in one process are safe. "The same directory" means the same path (any spelling of it: relative, absolute, a trailing slash, `..`); two different paths that reach one folder through a symlink do not share a queue.

For testing with parallel test runners, use isolated data directories per test file or process.
