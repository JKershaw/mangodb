# Migration Guide

This guide explains how to switch between MangoDB and MongoDB. The goal is zero code changes - only configuration differs.

## Basic Setup

### MangoDB (Development/Testing)

```typescript
import { MangoClient } from '@jkershaw/mangodb';

const client = new MangoClient('./data');
await client.connect();

const db = client.db('myapp');
const users = db.collection('users');
```

### MongoDB (Production)

```typescript
import { MongoClient } from 'mongodb';

const client = new MongoClient('mongodb://localhost:27017');
await client.connect();

const db = client.db('myapp');
const users = db.collection('users');
```

## Environment-Based Switching

The recommended pattern uses an environment variable to switch implementations. This is the one switching pattern in these docs; the other pages link here:

```typescript
import { MongoClient } from 'mongodb';
import { MangoClient } from '@jkershaw/mangodb';

// Declared as the driver's type: MangoClient has the same methods for everything
// listed in COMPATIBILITY.md, and the rest of the code sees one type.
function createClient(): MongoClient {
  if (process.env.MONGODB_URI) {
    return new MongoClient(process.env.MONGODB_URI);
  }
  return new MangoClient(process.env.DATA_DIR || './data') as unknown as MongoClient;
}

const client = createClient();
await client.connect();
```

**Why the cast.** The two classes are not the same type. A conditional such as `cond ? new MongoClient(uri) : new MangoClient(dir)` has the type `MongoClient | MangoClient`, and under `strict` TypeScript refuses to call anything generic on it:

```
error TS2349: This expression is not callable.
  Each member of the union type '(<TSchema extends Document = Document>(name: string, options?: CollectionOptions | undefined) => Collection<TSchema>) | (<T extends Document = Document>(name: string) => MangoCollection<...>)' has signatures, but none of those signatures are compatible with each other.
```

`client.db('x').collection('y')` is that call. Casting to the driver's `MongoClient` fixes it. The cast also means the compiler checks your code against the driver, not against MangoDB, so a method MangoDB lacks compiles and then throws `TypeError` (not a function) when you run on MangoDB. Those methods are listed under [API surface](./COMPATIBILITY.md#api-surface) (for example `createCollection`, `startSession` and `find().project()`); running your tests on both targets is what catches them. The project's own test harness casts the same way (`test/test-harness.ts`).

### Environment Files

**.env.development**
```bash
# No MONGODB_URI - uses MangoDB
DATA_DIR=./dev-data
```

**.env.production**
```bash
MONGODB_URI=mongodb+srv://user:pass@cluster.mongodb.net/myapp
```

**.env.test**
```bash
# No MONGODB_URI - uses MangoDB
DATA_DIR=./test-data
```

## TypeScript Types

Both clients have the same methods for what [COMPATIBILITY.md](./COMPATIBILITY.md) lists as supported, but they are different classes. Type your code against the driver's, and get the client from `createClient()` above:

```typescript
import type { MongoClient, Document } from 'mongodb';

async function getUsers(client: MongoClient): Promise<Document[]> {
  const users = client.db('myapp').collection('users');
  return users.find({}).toArray();
}
```

Do not write `type AppClient = MongoClient | MangoClient`: it fails with TS2349 on the first `collection()` call, as above.

## Factory Pattern

For dependency injection or more complex setups:

```typescript
import { MongoClient } from 'mongodb';
import { MangoClient } from '@jkershaw/mangodb';

interface DatabaseConfig {
  type: 'mongodb' | 'mangodb';
  uri?: string;
  dataDir?: string;
}

class DatabaseFactory {
  static create(config: DatabaseConfig): MongoClient {
    if (config.type === 'mongodb' && config.uri) {
      return new MongoClient(config.uri);
    }
    return new MangoClient(config.dataDir || './data') as unknown as MongoClient;
  }
}

// Usage
const config: DatabaseConfig = {
  type: process.env.MONGODB_URI ? 'mongodb' : 'mangodb',
  uri: process.env.MONGODB_URI,
  dataDir: './data'
};

const client = DatabaseFactory.create(config);
```

## Express/Fastify Integration

### Express Example

```typescript
import express from 'express';
import { MongoClient } from 'mongodb';
import { MangoClient } from '@jkershaw/mangodb';

const app = express();

const client = (
  process.env.MONGODB_URI
    ? new MongoClient(process.env.MONGODB_URI)
    : new MangoClient('./data')
) as unknown as MongoClient; // see "Environment-Based Switching"

app.locals.db = null;

app.use(async (req, res, next) => {
  if (!app.locals.db) {
    await client.connect();
    app.locals.db = client.db('myapp');
  }
  req.db = app.locals.db;
  next();
});

app.get('/users', async (req, res) => {
  const users = await req.db.collection('users').find({}).toArray();
  res.json(users);
});
```

### Fastify Example

```typescript
import Fastify from 'fastify';
import { MongoClient } from 'mongodb';
import { MangoClient } from '@jkershaw/mangodb';

const fastify = Fastify();

const client = (
  process.env.MONGODB_URI
    ? new MongoClient(process.env.MONGODB_URI)
    : new MangoClient('./data')
) as unknown as MongoClient; // see "Environment-Based Switching"

fastify.decorate('db', null);

fastify.addHook('onReady', async () => {
  await client.connect();
  fastify.db = client.db('myapp');
});

fastify.get('/users', async () => {
  return fastify.db.collection('users').find({}).toArray();
});
```

## CI/CD Configuration

### GitHub Actions

```yaml
name: Tests

on: [push, pull_request]

jobs:
  test-mangodb:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version: '22'
      - run: npm ci
      - run: npm test
        # No MONGODB_URI - runs against MangoDB

  test-mongodb:
    runs-on: ubuntu-latest
    services:
      mongodb:
        image: mongo:7
        ports:
          - 27017:27017
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version: '22'
      - run: npm ci
      - run: npm test
        env:
          MONGODB_URI: mongodb://localhost:27017
```

### Docker Compose

```yaml
# docker-compose.yml
version: '3.8'

services:
  app:
    build: .
    environment:
      - MONGODB_URI=mongodb://mongo:27017/myapp
    depends_on:
      - mongo

  mongo:
    image: mongo:7
    volumes:
      - mongo-data:/data/db

volumes:
  mongo-data:
```

```yaml
# docker-compose.dev.yml - No MongoDB needed
version: '3.8'

services:
  app:
    build: .
    volumes:
      - ./data:/app/data
    # No MONGODB_URI - uses MangoDB with ./data directory
```

## Data Directory Structure

When using MangoDB, data is stored as JSON files:

```
./data/
  myapp/                    # Database name
    users.json              # Collection data
    users.indexes.json      # Index metadata
    orders.json
    orders.indexes.json
    fs.files.json           # GridFSBucket file rows (bucket 'fs')
    fs/                     # GridFSBucket file bytes, one plain file per file id
      6578a1...e3           #   ObjectId ids use their hex string
```

Each collection file contains an array of documents. Index files contain index definitions.
Collection names that cannot be plain file names are escaped (`/` as `%2F`, `\` as `%5C`, the `.` of a trailing `.indexes` as `%2E`); see [Database and collection names](./COMPATIBILITY.md#database-and-collection-names). Use `listCollections()` rather than listing the folder to find names.
GridFS keeps file rows in an ordinary `<bucket>.files` collection and the bytes in a
`<bucket>/` folder beside it; there is no `<bucket>.chunks` collection.

## Migrating Existing Data

### Export from MongoDB

```bash
# Export a collection to JSON
mongoexport --uri="mongodb://localhost:27017/myapp" \
  --collection=users \
  --out=users.json \
  --jsonArray
```

### Import to MangoDB

Place the exported JSON file in the data directory:

```bash
mkdir -p ./data/myapp
mv users.json ./data/myapp/users.json
```

**Note**: Ensure ObjectIds are serialized as `{ "$oid": "..." }` format, which is the default mongoexport format.

### Export from MangoDB to MongoDB

```bash
# Import MangoDB JSON to MongoDB
mongoimport --uri="mongodb://localhost:27017/myapp" \
  --collection=users \
  --file=./data/myapp/users.json \
  --jsonArray
```

## Checklist Before Switching to Production

Before deploying with real MongoDB:

1. **Run tests against MongoDB** - Set `MONGODB_URI` and run your test suite
2. **Check feature usage** - Review [COMPATIBILITY.md](./COMPATIBILITY.md) for unsupported features
3. **Verify indexes** - Ensure required indexes exist in production MongoDB
4. **Test with real data volume** - MangoDB is optimized for small datasets
5. **Remove MangoDB from production dependencies** - It's only needed for dev/test
