export { MangoClient } from './client.ts';
export type { MangoClientOptions } from './size-warning.ts';
export { MangoDb } from './db.ts';
export { MangoCollection } from './collection.ts';
export type { IndexKeySpec, CreateIndexOptions, IndexInfo } from './collection.ts';
export { MangoCursor, IndexCursor } from './cursor.ts';
export { GridFSBucket, GridFSBucketReadStream, GridFSBucketWriteStream } from './gridfs.ts';
export type {
  GridFSFile,
  GridFSBucketOptions,
  GridFSBucketReadStreamOptions,
  GridFSBucketReadStreamOptionsWithRevision,
  GridFSBucketWriteStreamOptions,
} from './gridfs.ts';
export { AggregationCursor } from './aggregation/index.ts';
export {
  MongoServerError,
  UnsafeRegexError,
  UnsupportedOptionError,
  MongoBulkWriteError,
  DuplicateKeyError,
  IndexNotFoundError,
  CannotDropIdIndexError,
  TextIndexRequiredError,
  InvalidIndexOptionsError,
  BadHintError,
  NamespaceNotFoundError,
  TargetNamespaceExistsError,
  IllegalOperationError,
  InvalidNamespaceError,
  MongoAPIError,
  MongoInvalidArgumentError,
  MongoCursorInUseError,
  MongoRuntimeError,
  MongoGridFSStreamError,
} from './errors.ts';

// Aggregation pipeline types
export type {
  PipelineStage,
  MatchStage,
  ProjectStage,
  SortStage,
  LimitStage,
  SkipStage,
  CountStage,
  UnwindStage,
  UnwindOptions,
  AggregateOptions,
  NoEffectOptions,
  HintOption,
  CountDocumentsOptions,
  DistinctOptions,
  DeleteOptions,
  ReplaceOptions,
  InsertManyOptions,
  ProjectExpression,
} from './types.ts';
