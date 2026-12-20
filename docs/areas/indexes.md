# Indexes

In-memory index data (`src/index-manager.ts`) and the planner that picks an index for a filter (`src/query-analyzer.ts`).

## Lessons

- **Index data is a cache of the files on disk, keyed by a stamp of them.** Other clients and processes write the same data folder, so a "built once" flag served stale rows. A query reads the documents together with a stamp of the data and index files (`readDocumentsWithStamp`) and only uses index data built from that same stamp, rebuilding otherwise. Own writes need no incremental updates: they change the stamp too (MAN-51).
- **Keep the check-then-lookup free of `await`.** Concurrent queries may rebuild index data for different stamps; `tryIndexLookup` checks `isBuiltFor(stamp)` and plans and looks up synchronously after it, against the metadata the data was built with (MAN-51).
- **A planner "equality" must be an exact value.** A regex (`/re/`, `BSONRegExp`, or inside `$in`) is a pattern match and must fall back to filtering; it once looked up an index key and found nothing (MAN-51). Arrays on an indexed field (multikey) are still keyed whole, so `{ tags: 'x' }` via an index misses `tags: ['x']` (open finding, MAN-51).
- **Test the index path against a scan.** Wrap the filter in `$and: [filter]`; the analyzer never plans `$`-keys, so it scans. `test/integration/indexes/index-correctness.test.ts` does this.
