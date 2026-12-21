/**
 * The one switching pattern the docs give (docs/MIGRATION.md, "Environment-Based Switching",
 * and the README): the driver's client or MangoDB's, cast to the driver's `MongoClient`.
 * MAN-67, finding-d1b25ece. The union `MongoClient | MangoClient` does not compile, because the
 * two `collection` signatures cannot be called as one (TS2349); `expectError` pins that, so the
 * docs' explanation of why the cast exists stays true.
 *
 * Run with: npm run test:types
 */

import { expectError, expectType } from 'tsd';
import { MongoClient } from 'mongodb';
import type { Collection, Db, Document } from 'mongodb';
import { MangoClient } from '@jkershaw/mangodb';

declare const uri: string | undefined;

// The pattern from the docs.
const client = (uri ? new MongoClient(uri) : new MangoClient('./data')) as unknown as MongoClient;

expectType<MongoClient>(client);
expectType<Db>(client.db('x'));
expectType<Collection<Document>>(client.db('x').collection('y'));

// Without the cast the call does not compile.
const uncast = uri ? new MongoClient(uri) : new MangoClient('./data');
expectError(uncast.db('x').collection('y'));
