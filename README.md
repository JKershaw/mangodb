# MangoDB 🥭

A file-based MongoDB drop-in replacement for TypeScript/Node.js.

**SQLite is to SQL as MangoDB is to MongoDB.**

MangoDB stores your data as plain-text files on disk while exposing the same API as the official MongoDB driver. Write your application once, develop locally without any database setup, then deploy to real MongoDB by changing a single environment variable.

## Why MangoDB?

Working with MongoDB during development often means running local instances, configuring Docker containers, or connecting to cloud databases just to run your tests. MangoDB removes that friction entirely - your data lives in plain-text JSON files (one document per line) that you can inspect, version control, or simply delete between test runs.

The best part: when you're ready for production, your code doesn't change. Just point to a real MongoDB instance and everything works.

## Installation

```bash
npm install @jkershaw/mangodb
```

Requires Node.js >= 22.0.0. MangoDB depends on [`bson`](https://www.npmjs.com/package/bson) `^6.10.4 || ^7`.

### Installing from GitHub

The npm package ships built. A GitHub install does not: `dist/` is not committed, so
`npm install github:JKershaw/mangodb#<ref>` builds the package on install (it runs the
`prepare` script, which needs the devDependencies and takes a few seconds). Pin `<ref>` to a
commit or tag.

## Quick Start

```typescript
import { MangoClient } from '@jkershaw/mangodb';

const client = new MangoClient('./data');
await client.connect();

const db = client.db('myapp');
const users = db.collection('users');

// Same API as MongoDB driver
await users.insertOne({ name: 'Alice', email: 'alice@example.com' });
const user = await users.findOne({ name: 'Alice' });

await client.close();
```

## Switching to MongoDB

The API is the driver's, for the operations in [COMPATIBILITY](./docs/COMPATIBILITY.md). Only initialization differs:

```typescript
import { MongoClient } from 'mongodb';
import { MangoClient } from '@jkershaw/mangodb';

// Environment-based switching. The cast gives the rest of your code one type.
const client = (
  process.env.MONGODB_URI
    ? new MongoClient(process.env.MONGODB_URI)
    : new MangoClient('./data')
) as unknown as MongoClient;

await client.connect();
// ... rest of your code works unchanged
```

Without the cast, `client.db('x').collection('y')` does not compile (TS2349: the two classes' `collection` signatures cannot be called as one). [MIGRATION](./docs/MIGRATION.md#environment-based-switching) explains it.

## Documentation

| Document | Description |
|----------|-------------|
| [Compatibility](./docs/COMPATIBILITY.md) | What's supported, what's not |
| [Migration](./docs/MIGRATION.md) | Switching between MangoDB and MongoDB |
| [Testing](./docs/TESTING.md) | Test patterns and best practices |
| [Edge Cases](./docs/EDGE-CASES.md) | Behavioral quirks and gotchas |
| [Examples](./docs/EXAMPLES.md) | Framework integration examples |
| [API Reference](./docs/API.md) | Quick reference for all operations |
| [Troubleshooting](./docs/TROUBLESHOOTING.md) | Common issues and solutions |

## What is supported

[COMPATIBILITY.md](./docs/COMPATIBILITY.md) is the one list of what is supported, what is not and where MangoDB behaves differently. Read its [Deviations](./docs/COMPATIBILITY.md#deviations) before you rely on TTL indexes, `dropIndexes`, `collection.stats()` or top-level `$where`.

## When to Use MangoDB

**Ideal for:**
- Local development without MongoDB setup
- Unit and integration testing
- CI/CD pipelines (no database service needed)
- Prototyping and learning
- Small datasets (< 10,000 documents; MangoDB emits a one-time warning when a collection reaches that, [how to silence it](./docs/COMPATIBILITY.md#deviations))

**Not recommended for:**
- Production deployments
- Large datasets
- More than one process on one data directory (a second process loses updates silently)
- Applications requiring transactions

## Running Tests

```bash
# Run against MangoDB
npm test

# Run against MongoDB (requires MongoDB instance); this takes minutes, so
# lower the fuzz tests' run count (see CLAUDE.md)
MONGODB_URI=mongodb://localhost:27017 FUZZ_RUNS=25 npm test
```

Both modes should pass for full compatibility.

## License

MIT
