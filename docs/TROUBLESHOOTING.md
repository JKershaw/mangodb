# Troubleshooting Guide

Common issues and their solutions when using MangoDB.

## Installation Issues

### "Cannot find module '@jkershaw/mangodb'"

**Cause**: Package not installed or wrong import path.

**Solution**:
```bash
npm install @jkershaw/mangodb
```

Verify installation:
```bash
npm ls @jkershaw/mangodb
```

### "This package requires Node.js >= 22.0.0"

**Cause**: Node.js version too old.

**Solution**:
```bash
# Check version
node --version

# Update Node.js
nvm install 22
nvm use 22
```

---

## Runtime Errors

### "ENOENT: no such file or directory"

**Cause**: Data directory doesn't exist or isn't writable.

**Solution**:
```typescript
import fs from 'node:fs';

const dataDir = './data';

// Ensure directory exists
fs.mkdirSync(dataDir, { recursive: true });

const client = new MangoClient(dataDir);
```

### "EACCES: permission denied"

**Cause**: No write permission to data directory.

**Solution**:
```bash
# Check permissions
ls -la ./data

# Fix permissions
chmod 755 ./data
```

### "E11000 duplicate key error"

**Cause**: Inserting a document that violates a unique index.

**Solution**:
```typescript
try {
  await collection.insertOne({ email: 'existing@example.com' });
} catch (err) {
  if (err.code === 11000) {
    // Handle duplicate - update instead or use different value
    console.log('Email already exists');
  }
}
```

Or use upsert:
```typescript
await collection.updateOne(
  { email: 'user@example.com' },
  { $set: { name: 'Updated Name' } },
  { upsert: true }
);
```

### `dropIndex` of a missing index does nothing

**Cause**: MangoDB follows MongoDB 8.3, where dropping an index that does not exist (by name or by key) returns without error. MongoDB before 8.3 throws `index not found with name [...]` (code 27) there, so code that must also run against an older server should check `await collection.indexes()` first. A collection that does not exist is still code 26.

### "cannot drop _id index"

**Cause**: Attempting to drop the default `_id_` index.

**Solution**: The `_id` index cannot be dropped. It's required for document identification.

### "unable to find index for $geoNear query" (code 291)

**Cause**: Using `$near` or `$nearSphere` without a geospatial index. The message is `unable to find index for $geoNear query` (MongoDB 8.3; 8.2 wrapped it in the planner's dump of the query); match on `err.code === 291`. See [Error Code Compatibility](./EDGE-CASES.md#error-code-compatibility).

**Solution**:
```typescript
// Create the index first
await collection.createIndex({ location: '2dsphere' });

// Then query
await collection.find({
  location: {
    $near: {
      $geometry: { type: 'Point', coordinates: [lng, lat] },
      $maxDistance: 1000
    }
  }
}).toArray();
```

### "text index required for $text query"

**Cause**: Using `$text` search without a text index.

**Solution**:
```typescript
// Create text index
await collection.createIndex({ content: 'text' });

// Then search
await collection.find({ $text: { $search: 'keywords' } }).toArray();
```

### "The field 'X' must be an array"

**Cause**: Using array operators (`$push`, `$pull`, etc.) on non-array fields.

**Solution**: Ensure the field is an array, or initialize it:
```typescript
// Initialize as array if needed
await collection.updateOne(
  { _id: docId },
  { $set: { tags: [] } }
);

// Then push
await collection.updateOne(
  { _id: docId },
  { $push: { tags: 'new-tag' } }
);
```

---

## Query Issues

### Query returns nothing but data exists

**Possible causes**:

1. **Type mismatch**: Query value type differs from stored value.
   ```typescript
   // Stored: { count: 5 } (number)
   await collection.find({ count: '5' });  // No match - string vs number
   await collection.find({ count: 5 });    // Match
   ```

2. **ObjectId not constructed**:
   ```typescript
   // Wrong - string comparison
   await collection.find({ _id: '507f1f77bcf86cd799439011' });

   // Correct - ObjectId comparison
   import { ObjectId } from 'bson';
   await collection.find({ _id: new ObjectId('507f1f77bcf86cd799439011') });
   ```

3. **Case sensitivity**:
   ```typescript
   // Stored: { name: 'Alice' }
   await collection.find({ name: 'alice' });  // No match

   // Use regex for case-insensitive
   await collection.find({ name: { $regex: /^alice$/i } });
   ```

### Query returns too many results

**Cause**: Overly broad filter or missing conditions.

**Solution**: Add more specific conditions:
```typescript
// Too broad
await collection.find({}).toArray();

// More specific
await collection.find({
  status: 'active',
  createdAt: { $gte: new Date('2024-01-01') }
}).toArray();
```

### Sorting doesn't work as expected

**Possible causes**:

1. **Mixed types in field**: See [Edge Cases - BSON Type Ordering](./EDGE-CASES.md#bson-type-ordering).

2. **Null/missing values**: Nulls and missing sort before all other values in ascending order.
   ```typescript
   // Filter out nulls if needed
   await collection.find({ field: { $ne: null } })
     .sort({ field: 1 })
     .toArray();
   ```

3. **Array fields**: Arrays use min element for ascending, max for descending.

---

## Performance Issues

### Operations are slow

**Cause**: Large dataset loaded into memory.

**Solution**: MangoDB is designed for small datasets. For large data:

1. **Reduce dataset size**:
   ```typescript
   // Add filters to reduce documents processed
   await collection.find({ status: 'active' })
     .limit(100)
     .toArray();
   ```

2. **Use MongoDB for large datasets**: Switch to real MongoDB for production workloads.

3. **Split data**: Use separate collections or databases for different data types.

### Warning: `Collection app.items holds 10,000 documents. MangoDB is meant for fewer than 10,000 documents per collection`

**Cause**: a collection reached 10,000 documents. This is a process warning (`MangoDBWarning`, code `MANGODB_COLLECTION_SIZE`), emitted once per collection per process, not an error: nothing failed. Past this size reads and writes slow down and memory grows with the collection.

**Solution**:

1. **Importing many documents?** Use `insertMany` (one append) instead of calling `insertOne` in a loop.
2. **Keep the collection small**: delete what you do not need, split data across collections, or use MongoDB for data this size.
3. **Expected, and you want it quiet** (a test that builds a big fixture): `new MangoClient(dir, { warnOnCollectionSize: false })`. `node --no-warnings` and a `process.on('warning')` filter on the code also work. See [Deviations](./COMPATIBILITY.md#deviations) for what it does and does not cover.

### The first write after opening a large collection is slow

**Cause**: an insert checks `_id` and unique keys against key state held in memory, and a process that has not written to the collection yet has none. Its first insert streams the whole file once to build the state (about 2.5 s for 500,000 small documents, an 81 MB file, with only the `_id` index, on one development machine; it grows with the file). Every later insert in that process is constant cost, not growing with the collection, until something changes the files from outside (the state is checked against the file's stamp and rebuilt on a mismatch).

**The limit**: at most 1,000,000 keys (summed over every unique index of every collection, `_id` included) stay in memory, least recently used out, at roughly 90 bytes a key for ObjectId keys (about 90 MB at the cap; longer keys cost more). A collection that does not fit is rebuilt from the file on every insert: still correct, but each insert then costs a scan of the file, as the first one does above. Persisting key sets on disk was left out on purpose; it is worth doing if a measured cold-open scan time hurts a real workload.

**Solution**: the state belongs to the process, not to a client, so a long-running process pays the scan once and a short script (a test run, a seed command) pays it every run. Past the cap, drop a unique index you do not need, split the data across collections, or use MongoDB for data this size.

### Test suite is slow

**Solution**:

1. **Use smaller test fixtures**:
   ```typescript
   // Instead of 1000 documents
   await collection.insertMany(Array(10).fill({ test: true }));
   ```

2. **Isolate tests with temp directories**:
   ```typescript
   const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'test-'));
   // Each test file gets fresh, empty database
   ```

3. **Parallel test isolation**: Ensure parallel tests use different data directories.

---

## Data Issues

### Data not persisting

**Cause**: Client not connected or closed prematurely.

**Solution**:
```typescript
const client = new MangoClient('./data');
await client.connect();  // Don't forget this!

// ... operations ...

// Don't close until done
await client.close();
```

### Data looks corrupted in files

**Symptom**: a read or write throws `Corrupt collection file <path>, line <n>: <what is wrong>`. MangoDB never skips a line it cannot account for, so it names the line.

**Cause**: a hand edit that broke the format, or a second process writing the same folder. The file is NDJSON (a header line, one document per line, and `["commit",n]` lines that close each batch; see the file-format row under [Deviations](./COMPATIBILITY.md#deviations)), and the reader checks the counts in it:

- a document added or removed without changing the `commit` count before it fails with `commit says 2 documents, the file holds 3`;
- a document edited inside an appended batch (a `["begin",bytes]` line, its documents, a `["commit",n]` line) fails with `the frame says 61 bytes ... it holds 65 bytes`, because `begin` carries the byte length of the documents after it. The batch between the header and the first `commit` line has no byte length, so an edit there that keeps the line valid JSON and the count right is read as it is;
- a write that was cut short (a crash mid-insert) is not corruption: the reader stops at the last `commit` line and ignores the rest, and the next write removes it.

**Solution**:

1. **Validate every line**: each line of the file is valid JSON, so `jq` stops with a parse error at the first break (its line number can be later than the bad line, because `jq` reads across lines; MangoDB's own error above names the exact line):
   ```bash
   jq -c . ./data/mydb/collection.json
   ```
   ```
   {"mangodb":"ndjson","v":1}
   {"name":"a","n":1,"_id":{"$oid":"6b29deae54b12e2650d629a4"}}
   ["commit",1]
   ["begin",61]
   {"name":"d","n":4,"_id":{"$oid":"6b29deae54b12e2650d629a7"}}
   ["commit",1]
   ```
   `jq -s .` gathers the same lines into one array, header and `commit` lines included. A JSON-array file (written by an older version) is checked with `jq . file`.

2. **To change data, change it through MangoDB** (`updateOne`, `deleteOne`, ...). A hand edit has to keep the counts above right.

3. **Restore from backup** or recreate data.

4. **Avoid concurrent writes**: MangoDB isn't safe for multiple processes writing simultaneously (see [Concurrency Limitations](./EDGE-CASES.md#concurrency-limitations)).

### ObjectIds look wrong in files

**Expected**: ObjectIds are stored as extended JSON:
```json
{ "_id": { "$oid": "507f1f77bcf86cd799439011" } }
```

This is correct and will be parsed back to ObjectId instances.

---

## Feature Not Working

### Operation X doesn't work

**Check compatibility**:

1. Review [COMPATIBILITY.md](./COMPATIBILITY.md) for feature support.
2. Check if the feature is a MongoDB-only feature (transactions, change streams, etc.).

### "x is not a function" on a client, database, collection or cursor

**Cause**: MangoDB does not have every method of the driver's classes (`createCollection`, `startSession`, `find().project()`, `aggregate().next()`, ...). If your client is cast to `MongoClient`, the code compiles and throws only when it runs on MangoDB.

**Solution**: Look the method up under [API surface](./COMPATIBILITY.md#api-surface), which lists every missing method and what to use instead.

### A TTL index does not delete documents

**Cause**: `expireAfterSeconds` is accepted and stored but never enforced. See [Deviations](./COMPATIBILITY.md#deviations).

**Solution**: Delete expired documents with `deleteMany`.

### A filter with `$where`, `$sampleRate` or `$alwaysTrue` returns nothing

**Cause**: As top-level filter keys these match nothing, with no error. See [Deviations](./COMPATIBILITY.md#deviations).

### Aggregation expression returns null

**Common causes**:

1. **Field path typo**: Check `$fieldName` spelling.
2. **Missing field**: Use `$ifNull` for defaults:
   ```javascript
   { $ifNull: ['$maybeNull', 0] }
   ```
3. **Null propagation**: Many operators return null for null input.

---

## Debugging Tips

### Inspect stored data

```typescript
import fs from 'node:fs';
import path from 'node:path';

function inspectCollection(dataDir: string, dbName: string, collName: string) {
  const filePath = path.join(dataDir, dbName, `${collName}.json`);
  const text = fs.readFileSync(filePath, 'utf-8');
  // A JSON array is a file an older version wrote; anything else is NDJSON:
  // line 1 is the header, lines starting with "[" are begin/commit lines, the rest are documents.
  const docs: unknown[] = text.trimStart().startsWith('[')
    ? JSON.parse(text)
    : text.split('\n').slice(1).filter((l) => l !== '' && !l.startsWith('[')).map((l) => JSON.parse(l));
  console.log(JSON.stringify(docs, null, 2));
}

inspectCollection('./data', 'myapp', 'users');
```

This reads the file as it is, including a batch a crash left uncommitted. To see what MangoDB would return, call `find().toArray()`.

### Log query results

```typescript
const results = await collection.find({ status: 'active' }).toArray();
console.log('Found:', results.length, 'documents');
console.log('First result:', JSON.stringify(results[0], null, 2));
```

### Verify index exists

```typescript
const indexes = await collection.indexes();
console.log('Indexes:', indexes.map(i => i.name));
```

### Compare with MongoDB

Run the same query against real MongoDB to verify expected behavior:

```bash
# Set MongoDB URI and run tests
MONGODB_URI=mongodb://localhost:27017 npm test
```

---

## Getting Help

If your issue isn't covered here:

1. Check the [Edge Cases](./EDGE-CASES.md) documentation
2. Review MongoDB documentation for expected behavior
3. Open an issue at https://github.com/JKershaw/mangodb/issues
