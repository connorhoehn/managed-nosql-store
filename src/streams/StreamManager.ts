import { InMemoryChangeFeed, CursorEvictedError, type Mutation } from 'distributed-core';
import { Item, TableSchema } from '../types';
import { ShardIteratorManager, ShardIteratorType } from './ShardIteratorManager';
import { ChangeFeedEntry, EventName, projectStreamRecord, StreamRecord, StreamViewType } from './projections';
import { ResourceNotFoundException, ValidationException } from '../errors';

export { StreamViewType, CursorEvictedError };

export interface Stream {
  streamArn: string;
  tableName: string;
  streamLabel: string;
  streamStatus: 'ENABLING' | 'ENABLED' | 'DISABLING' | 'DISABLED';
  streamViewType: StreamViewType;
  creationRequestDateTime: number;
}

export interface Shard {
  shardId: string;
  sequenceNumberRange: {
    startingSequenceNumber: string;
    endingSequenceNumber?: string; // undefined if shard is open
  };
}

export interface DescribeStreamOutput {
  streamDescription: {
    streamArn: string;
    streamLabel: string;
    streamStatus: 'ENABLED' | 'DISABLED';
    streamViewType: StreamViewType;
    creationRequestDateTime: number;
    tableName: string;
    shards: Shard[];
  };
}

export interface GetShardIteratorInput {
  streamArn: string;
  shardId: string;
  shardIteratorType: ShardIteratorType;
  sequenceNumber?: string;
}

export interface GetRecordsInput {
  shardIterator: string;
  limit?: number;
}

export interface GetRecordsOutput {
  records: StreamRecord[];
  nextShardIterator?: string;
}

/**
 * StreamManager — DDB Streams facade backed by distributed-core's
 * `InMemoryChangeFeed` (one bounded ring per streamed table). Iterator
 * positions are the change feed's monotonic per-table seq, projected to
 * the DDB wire format as a 21-digit zero-padded decimal string.
 *
 * `appendToChangeFeed` is preserved as a public surface for tests and
 * for callers injecting pre-shaped entries (e.g. cross-DC replication).
 */
export class StreamManager {
  private streams = new Map<string, Stream>();
  private streamArnByTable = new Map<string, string>();
  private feedsByTable = new Map<string, InMemoryChangeFeed<string, ChangeFeedEntry>>();
  private schemasByTable = new Map<string, TableSchema>();
  private iteratorManager = new ShardIteratorManager();

  enableStream(tableName: string, schemaOrViewType?: TableSchema | StreamViewType, explicitViewType?: StreamViewType): string {
    let schema: TableSchema | undefined;
    let viewType: StreamViewType;
    if (typeof schemaOrViewType === 'string') {
      viewType = schemaOrViewType;
    } else {
      schema = schemaOrViewType;
      viewType = explicitViewType ?? (schema?.streamViewType as StreamViewType | undefined) ?? 'NEW_AND_OLD_IMAGES';
    }

    const streamArn = this.generateStreamArn(tableName);
    this.streams.set(streamArn, {
      streamArn,
      tableName,
      streamLabel: new Date().toISOString(),
      streamStatus: 'ENABLED',
      streamViewType: viewType,
      creationRequestDateTime: Date.now(),
    });
    this.streamArnByTable.set(tableName, streamArn);
    this.feedsByTable.set(tableName, new InMemoryChangeFeed<string, ChangeFeedEntry>(`stream:${tableName}`));
    if (schema) this.schemasByTable.set(tableName, schema);
    return streamArn;
  }

  getStreamArn(tableName: string): string | undefined {
    return this.streamArnByTable.get(tableName);
  }

  removeStream(tableName: string): void {
    const arn = this.streamArnByTable.get(tableName);
    if (arn) this.streams.delete(arn);
    this.streamArnByTable.delete(tableName);
    this.feedsByTable.delete(tableName);
    this.schemasByTable.delete(tableName);
  }

  listStreams(): Array<{ streamArn: string; tableName: string; streamLabel: string }> {
    return Array.from(this.streams.values()).map(s => ({
      streamArn: s.streamArn,
      tableName: s.tableName,
      streamLabel: s.streamLabel,
    }));
  }

  addRecord(
    tableName: string,
    schema: TableSchema,
    eventName: EventName,
    newItem?: Item,
    oldItem?: Item,
    /**
     * Optional metadata. `userIdentity` is set ONLY on TTL-evicted REMOVE
     * records (AWS convention: `{type:'Service', principalId:'dynamodb.amazonaws.com'}`);
     * user-driven DeleteItem must NOT pass it.
     */
    opts?: { userIdentity?: import('./projections').StreamUserIdentity },
  ): void {
    const feed = this.feedsByTable.get(tableName);
    if (!feed) return; // table has no stream — drop silently
    // Mint sequence number from the feed's latest cursor so the wire-level
    // SequenceNumber matches the cursor consumers later resume from.
    // `latestCursor()` returns the cursor of the most-recently-published
    // mutation (or '-1' on empty); +1 gives the seq the next publish will use.
    const seq = decodeCursorSeq(feed.latestCursor()) + 1;
    if (!this.schemasByTable.has(tableName)) this.schemasByTable.set(tableName, schema);
    this.appendToChangeFeed({
      tableName,
      eventName,
      newImage: newItem,
      oldImage: oldItem,
      sequenceNumber: String(seq).padStart(21, '0'),
      approximateCreationDateTime: Math.floor(Date.now() / 1000),
      userIdentity: opts?.userIdentity,
    });
  }

  /** Public surface preserved for tests and for callers injecting pre-shaped entries. */
  appendToChangeFeed(entry: ChangeFeedEntry): void {
    const feed = this.feedsByTable.get(entry.tableName);
    if (!feed) return;
    const mutation: Mutation<string, ChangeFeedEntry> = {
      type: entry.eventName === 'REMOVE' ? 'delete' : 'put',
      key: entry.sequenceNumber,
      value: entry,
      previousValue: undefined,
      timestamp: Date.now(),
    };
    feed.publish(mutation);
  }

  // ─── Snapshot / Restore (Phase 8 — full snapshots) ─────────────────────
  //
  // Capture the durable streams state needed for a fresh replica to bootstrap
  // from a Raft snapshot: per-stream metadata, per-table change-feed entries,
  // and the per-feed monotonic sequence counter.
  //
  // Iterators are NOT snapshotted — they're per-client/in-memory and rebuild
  // naturally as consumers re-issue GetShardIterator after restore.

  /** Iterate streams in a deterministic order (by stream ARN). */
  *iterateStreams(): IterableIterator<Stream> {
    const sorted = Array.from(this.streams.values()).sort((a, b) =>
      a.streamArn.localeCompare(b.streamArn)
    );
    for (const s of sorted) yield s;
  }

  /**
   * Iterate change-feed entries for a given table in append order. Drains
   * the entire retained buffer via `InMemoryChangeFeed.drain(null)`.
   */
  *iterateChangeFeed(tableName: string): IterableIterator<ChangeFeedEntry> {
    const feed = this.feedsByTable.get(tableName);
    if (!feed) return;
    // Drain from the oldest retained mutation. Use a large limit (the
    // in-memory feed caps at 10k by default — match that here).
    const { records } = feed.drain(null, 10_000);
    for (const r of records) {
      if (r.value !== undefined) yield r.value;
    }
  }

  /**
   * Returns a deterministic, monotonic counter representing the total seq
   * progress across all per-table feeds. Used for snapshot equality checks.
   * In the multi-feed model this is the sum of per-feed nextSeq values;
   * src and dst will agree iff both have the same set of feeds at the same
   * per-feed positions.
   */
  getSeqCounter(): number {
    let total = 0;
    for (const feed of this.feedsByTable.values()) {
      // latestCursor() returns the seq of the most-recently published
      // mutation (or -1 on empty). nextSeq is that + 1.
      total += decodeCursorSeq(feed.latestCursor()) + 1;
    }
    return total;
  }

  /**
   * Restore stream state from a snapshot. Replaces all in-memory state.
   * Schemas are NOT restored here — the caller (state machine) owns schema
   * registration via createTable / enableStream, which has already created
   * the per-table feeds. We then overlay the captured entries.
   */
  loadSnapshot(snap: {
    seqCounter: number;
    streams: Stream[];
    changeFeeds: Array<{ tableName: string; entries: ChangeFeedEntry[] }>;
  }): void {
    this.streams.clear();
    this.streamArnByTable.clear();
    this.feedsByTable.clear();
    this.iteratorManager = new ShardIteratorManager();

    for (const stream of snap.streams) {
      this.streams.set(stream.streamArn, stream);
      this.streamArnByTable.set(stream.tableName, stream.streamArn);
      // Recreate the per-table feed so subsequent reads/writes work.
      if (!this.feedsByTable.has(stream.tableName)) {
        this.feedsByTable.set(
          stream.tableName,
          new InMemoryChangeFeed<string, ChangeFeedEntry>(`stream:${stream.tableName}`),
        );
      }
    }
    for (const { tableName, entries } of snap.changeFeeds) {
      // Ensure feed exists even if no Stream object was registered (defensive).
      if (!this.feedsByTable.has(tableName)) {
        this.feedsByTable.set(
          tableName,
          new InMemoryChangeFeed<string, ChangeFeedEntry>(`stream:${tableName}`),
        );
      }
      for (const entry of entries) this.appendToChangeFeed(entry);
    }
  }

  describeStream(streamArn: string): DescribeStreamOutput {
    const stream = this.streams.get(streamArn);
    if (!stream) throw new ResourceNotFoundException(`Stream not found: ${streamArn}`);
    const feed = this.feedsByTable.get(stream.tableName);
    // `oldestCursor()` returns null iff the buffer is empty.
    const hasRecords = feed ? feed.oldestCursor() !== null : false;
    return {
      streamDescription: {
        streamArn: stream.streamArn,
        streamLabel: stream.streamLabel,
        streamStatus: stream.streamStatus === 'ENABLING' || stream.streamStatus === 'ENABLED' ? 'ENABLED' : 'DISABLED',
        streamViewType: stream.streamViewType,
        creationRequestDateTime: stream.creationRequestDateTime,
        tableName: stream.tableName,
        shards: [{
          shardId: `shardId-${stream.tableName}-0`,
          sequenceNumberRange: {
            startingSequenceNumber: '000000000000000000000',
            endingSequenceNumber: hasRecords ? undefined : '000000000000000000000',
          },
        }],
      },
    };
  }

  getShardIterator(input: GetShardIteratorInput): string;
  getShardIterator(streamArn: string, shardId: string, shardIteratorType: ShardIteratorType, sequenceNumber?: string): string;
  getShardIterator(arg1: GetShardIteratorInput | string, shardId?: string, shardIteratorType?: ShardIteratorType, sequenceNumber?: string): string {
    const input: GetShardIteratorInput = typeof arg1 === 'string'
      ? { streamArn: arg1, shardId: shardId!, shardIteratorType: shardIteratorType!, sequenceNumber }
      : arg1;
    const stream = this.streams.get(input.streamArn);
    if (!stream) throw new ResourceNotFoundException(`Stream not found: ${input.streamArn}`);
    const feed = this.feedsByTable.get(stream.tableName);
    // LATEST anchor = "next seq the publisher will assign" =
    // decode(latestCursor()) + 1. On empty: latestCursor() = '-1' → 0.
    const nextSeq = feed ? decodeCursorSeq(feed.latestCursor()) + 1 : 0;
    return this.iteratorManager.createIterator(
      stream.tableName, input.shardId, input.shardIteratorType, input.sequenceNumber,
      0, nextSeq,
    );
  }

  getRecords(input: GetRecordsInput, schema: TableSchema): GetRecordsOutput;
  getRecords(shardIterator: string, viewTypeOverride: StreamViewType, limit?: number): GetRecordsOutput;
  getRecords(arg1: GetRecordsInput | string, arg2: TableSchema | StreamViewType, arg3?: number): GetRecordsOutput {
    const shardIterator = typeof arg1 === 'string' ? arg1 : arg1.shardIterator;
    const limit = typeof arg1 === 'string' ? (arg3 ?? 1000) : (arg1.limit ?? 1000);
    const viewTypeOverride = typeof arg1 === 'string' ? (arg2 as StreamViewType) : undefined;
    const schemaArg = typeof arg1 === 'string' ? undefined : (arg2 as TableSchema);

    const iter = this.iteratorManager.getIterator(shardIterator);
    if (!iter) throw new ValidationException('Iterator expired or invalid');

    const stream = Array.from(this.streams.values()).find(s => s.tableName === iter.tableName);
    if (!stream) throw new ResourceNotFoundException(`Stream not found for table: ${iter.tableName}`);
    const effectiveSchema = schemaArg ?? this.schemasByTable.get(iter.tableName);
    if (!effectiveSchema) throw new ValidationException(`No schema stored for table: ${iter.tableName}`);
    const viewType = viewTypeOverride ?? stream.streamViewType;

    const feed = this.feedsByTable.get(iter.tableName);
    if (!feed) return { records: [], nextShardIterator: undefined };

    // Drain mutations from `iter.position` up to `limit`. The change-feed
    // cursor convention is "resume strictly AFTER fromCursor", so we encode
    // `iter.position - 1` to get records starting at iter.position.
    const fromCursor = iter.position === 0 ? null : encodeCursorSeq(iter.position - 1);
    const result = feed.drain(fromCursor, limit);

    // Eviction surface: DDB-style sync ValidationException (subscribe()
    // would throw CursorEvictedError, but its async iterator doesn't fit
    // the non-blocking GetRecords contract).
    if (result.evicted) {
      const oldest = feed.oldestCursor();
      const oldestSeq = oldest !== null ? decodeCursorSeq(oldest) : 'n/a';
      throw new ValidationException(
        `Shard iterator points to evicted data (cursor=${iter.position}, oldest=${oldestSeq})`,
      );
    }

    const recordsToReturn: ChangeFeedEntry[] = [];
    for (const r of result.records) {
      if (r.value !== undefined) recordsToReturn.push(r.value);
    }

    const records = recordsToReturn.map(e => projectStreamRecord(e, viewType, effectiveSchema));
    const nextShardIterator = recordsToReturn.length > 0
      ? this.iteratorManager.advanceIterator(shardIterator, recordsToReturn.length)
      : undefined;
    return { records, nextShardIterator };
  }

  private generateStreamArn(tableName: string): string {
    return `arn:aws:dynamodb:local:000000000000:table/${tableName}/stream/${new Date().toISOString()}`;
  }
}

// `InMemoryChangeFeed` cursors are decimal-string encodings of monotonic
// per-feed sequence numbers (documented in `InMemoryChangeFeed.ts`). The
// public API treats them as opaque, but for DDB Streams we need to convert
// them to/from numeric seq to mint wire SequenceNumbers and to use as
// iterator anchors. These two helpers concentrate that coupling.
function decodeCursorSeq(cursor: string): number {
  return Number.parseInt(cursor, 10);
}

function encodeCursorSeq(seq: number): string {
  return String(seq);
}
