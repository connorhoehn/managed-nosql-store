import { InMemoryChangeFeed } from 'distributed-core/dist/cluster/changefeed/InMemoryChangeFeed';
import { CursorEvictedError } from 'distributed-core/dist/cluster/changefeed/ChangeFeed';
import type { Mutation } from 'distributed-core/dist/cluster/changefeed/ChangeFeed';
import { Item, TableSchema } from '../types';
import { ShardIteratorManager, ShardIteratorType } from './ShardIteratorManager';
import { ChangeFeedEntry, EventName, projectStreamRecord, StreamRecord, StreamViewType } from './projections';
import { ResourceNotFoundException, ValidationException } from '../errors';
import {
  Shard,
  hashPartitionKey,
  initialShardLayout,
  findOwningShard,
  publishToShard,
  closeShard,
  formatShardId,
} from './Shard';

export { StreamViewType, CursorEvictedError };

export interface Stream {
  streamArn: string;
  tableName: string;
  streamLabel: string;
  streamStatus: 'ENABLING' | 'ENABLED' | 'DISABLING' | 'DISABLED';
  streamViewType: StreamViewType;
  creationRequestDateTime: number;
}

/**
 * Wire-shape of a Shard for DescribeStream responses. Mirrors DynamoDB's
 * `Shards[*]` entry exactly.
 */
export interface ShardDescription {
  shardId: string;
  sequenceNumberRange: {
    startingSequenceNumber: string;
    endingSequenceNumber?: string;
  };
  parentShardId?: string;
}

export interface DescribeStreamOutput {
  streamDescription: {
    streamArn: string;
    streamLabel: string;
    streamStatus: 'ENABLED' | 'DISABLED';
    streamViewType: StreamViewType;
    creationRequestDateTime: number;
    tableName: string;
    shards: ShardDescription[];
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
 * Per-table stream state: the table's stream metadata plus the sharded
 * change-feed infrastructure.
 *
 * Sequence numbers are stream-wide monotonic (AWS contract). A single
 * `seqCounter` per stream produces all wire SequenceNumbers; the routing
 * decision (which shard owns a write) is independent of the sequence
 * assignment. Within any single shard, sequence numbers are still
 * monotonic; across shards they may interleave.
 */
interface TableStreamState {
  arn: string;
  shards: Shard[];
  /**
   * Stream-wide monotonic counter (incremented on each addRecord). The
   * counter is shared across shards so a Lambda trigger ordering writes
   * by SequenceNumber sees an approximation of the global order.
   */
  seqCounter: number;
  /** Monotonic shard-id counter for naming split/merge children. */
  shardIdCounter: number;
  /** Stream id (random) — used to name shards and the stream ARN. */
  streamId: string;
}

/** Default number of initial shards per stream. */
export const DEFAULT_INITIAL_SHARDS = 4;

/** Records older than 24h are eligible for retention eviction. */
export const RETENTION_MS = 24 * 60 * 60 * 1000;

/**
 * StreamManager — DynamoDB Streams facade backed by distributed-core's
 * `InMemoryChangeFeed`, sharded across N shards per stream.
 *
 *   - Writes are routed by hash(partitionKey) into the owning open shard.
 *   - Each shard has its own change-feed buffer; readers fan out via
 *     GetShardIterator/GetRecords per shard.
 *   - DescribeStream returns the full shard set (open + closed-within-
 *     retention), with `ParentShardId` lineage on split/merge children.
 *   - 24h retention is enforced lazily on read paths and explicitly via
 *     `sweepRetention()` (callable by external timers).
 */
export class StreamManager {
  private streams = new Map<string, Stream>();
  private streamArnByTable = new Map<string, string>();
  private stateByTable = new Map<string, TableStreamState>();
  private schemasByTable = new Map<string, TableSchema>();
  private iteratorManager = new ShardIteratorManager();

  /**
   * Initial shard count for tables enabled via `enableStream`. Override
   * via the optional `initialShards` argument on enableStream. Defaults
   * to {@link DEFAULT_INITIAL_SHARDS}.
   */
  defaultInitialShards = DEFAULT_INITIAL_SHARDS;

  /**
   * Override the iterator HMAC secret. Clustered callers pass a
   * cluster-shared deterministic secret so iterators issued on any node
   * verify on any other node.
   */
  setIteratorSecret(secret: Buffer): void {
    this.iteratorManager.setSecret(secret);
  }

  enableStream(tableName: string, schemaOrViewType?: TableSchema | StreamViewType, explicitViewType?: StreamViewType, opts?: { initialShards?: number }): string {
    let schema: TableSchema | undefined;
    let viewType: StreamViewType;
    if (typeof schemaOrViewType === 'string') {
      viewType = schemaOrViewType;
    } else {
      schema = schemaOrViewType;
      viewType = explicitViewType ?? (schema?.streamViewType as StreamViewType | undefined) ?? 'NEW_AND_OLD_IMAGES';
    }

    const streamArn = this.generateStreamArn(tableName);
    const streamId = `${tableName}-${Date.now().toString(36)}`;
    this.streams.set(streamArn, {
      streamArn,
      tableName,
      streamLabel: new Date().toISOString(),
      streamStatus: 'ENABLED',
      streamViewType: viewType,
      creationRequestDateTime: Date.now(),
    });
    this.streamArnByTable.set(tableName, streamArn);

    const numShards = opts?.initialShards ?? this.defaultInitialShards;
    const shards = initialShardLayout(numShards, streamId);
    this.stateByTable.set(tableName, {
      arn: streamArn,
      shards,
      seqCounter: 0,
      shardIdCounter: numShards,
      streamId,
    });
    if (schema) this.schemasByTable.set(tableName, schema);
    return streamArn;
  }

  getStreamArn(tableName: string): string | undefined {
    return this.streamArnByTable.get(tableName);
  }

  getStreamLabel(tableName: string): string | undefined {
    const arn = this.streamArnByTable.get(tableName);
    return arn ? this.streams.get(arn)?.streamLabel : undefined;
  }

  removeStream(tableName: string): void {
    const arn = this.streamArnByTable.get(tableName);
    if (arn) this.streams.delete(arn);
    this.streamArnByTable.delete(tableName);
    this.stateByTable.delete(tableName);
    this.schemasByTable.delete(tableName);
  }

  listStreams(): Array<{ streamArn: string; tableName: string; streamLabel: string }> {
    return Array.from(this.streams.values()).map(s => ({
      streamArn: s.streamArn,
      tableName: s.tableName,
      streamLabel: s.streamLabel,
    }));
  }

  /**
   * Append a stream record routed to the shard that owns its partition
   * key. The wire SequenceNumber is the stream-wide monotonic counter,
   * not a per-shard value — matches AWS.
   *
   * If no open shard owns the partition key (e.g. between a manual
   * splitShard call and registering children — which the helpers do
   * atomically), the record is silently dropped. That state is unreachable
   * through the public API but defended against here.
   */
  addRecord(
    tableName: string,
    schema: TableSchema,
    eventName: EventName,
    newItem?: Item,
    oldItem?: Item,
    opts?: { userIdentity?: import('./projections').StreamUserIdentity },
  ): void {
    const state = this.stateByTable.get(tableName);
    if (!state) return; // table has no stream — drop silently
    if (!this.schemasByTable.has(tableName)) this.schemasByTable.set(tableName, schema);

    // Determine the partition-key value for routing.
    const partitionKeyName = schema.hashKey.name;
    const pkValue = (newItem ?? oldItem)?.[partitionKeyName];
    if (!pkValue) return; // can't route without a partition key — silent drop (defensive)
    const pkString = JSON.stringify(pkValue);
    const hash = hashPartitionKey(pkString);
    const shard = findOwningShard(state.shards, hash);
    if (!shard) return; // race window during split/merge — see doc above

    // Allocate the stream-wide monotonic sequence number. 21-digit
    // zero-padded decimal matches DynamoDB's wire format.
    state.seqCounter += 1;
    const seq = String(state.seqCounter).padStart(21, '0');

    const entry: ChangeFeedEntry = {
      tableName,
      eventName,
      newImage: newItem,
      oldImage: oldItem,
      sequenceNumber: seq,
      approximateCreationDateTime: Math.floor(Date.now() / 1000),
      userIdentity: opts?.userIdentity,
    };
    publishToShard(shard, entry);
  }

  /**
   * Public surface preserved for tests + cross-DC replication injection.
   * Caller supplies the entry shape including the sequenceNumber; routing
   * to a shard is by the partition key in newImage/oldImage. If neither
   * carries the partition key (e.g. test-injected pre-shaped records that
   * omit it), the record is appended to the first open shard so existing
   * tests don't regress.
   */
  appendToChangeFeed(entry: ChangeFeedEntry): void {
    const state = this.stateByTable.get(entry.tableName);
    if (!state) return;
    const schema = this.schemasByTable.get(entry.tableName);
    let shard: Shard | undefined;
    const pkName = schema?.hashKey.name;
    const pkValue = pkName ? (entry.newImage ?? entry.oldImage)?.[pkName] : undefined;
    if (pkValue) {
      shard = findOwningShard(state.shards, hashPartitionKey(JSON.stringify(pkValue)));
    }
    if (!shard) {
      // Fallback: first open shard. Keeps tests + cross-DC replication
      // (which may inject entries without re-deriving routing) working.
      shard = state.shards.find(s => s.endingSequenceNumber === undefined);
    }
    if (!shard) return;
    // Advance seqCounter to keep loadSnapshot+appendToChangeFeed in sync
    // when callers inject pre-shaped entries with already-assigned seq.
    const seqNum = parseInt(entry.sequenceNumber, 10);
    if (!isNaN(seqNum) && seqNum > state.seqCounter) state.seqCounter = seqNum;
    publishToShard(shard, entry);
  }

  // ─── Snapshot / Restore ────────────────────────────────────────────────

  *iterateStreams(): IterableIterator<Stream> {
    const sorted = Array.from(this.streams.values()).sort((a, b) =>
      a.streamArn.localeCompare(b.streamArn)
    );
    for (const s of sorted) yield s;
  }

  *iterateChangeFeed(tableName: string): IterableIterator<ChangeFeedEntry> {
    const state = this.stateByTable.get(tableName);
    if (!state) return;
    // Drain every shard's feed and merge in wire-seq order so the
    // snapshot output is deterministic and replayable.
    const all: ChangeFeedEntry[] = [];
    for (const shard of state.shards) {
      const { records } = shard.feed.drain(null, 10_000);
      for (const r of records) if (r.value !== undefined) all.push(r.value);
    }
    all.sort((a, b) => a.sequenceNumber.localeCompare(b.sequenceNumber));
    for (const entry of all) yield entry;
  }

  getSeqCounter(): number {
    let total = 0;
    for (const state of this.stateByTable.values()) total += state.seqCounter;
    return total;
  }

  loadSnapshot(snap: {
    seqCounter: number;
    streams: Stream[];
    changeFeeds: Array<{ tableName: string; entries: ChangeFeedEntry[] }>;
  }): void {
    this.streams.clear();
    this.streamArnByTable.clear();
    this.stateByTable.clear();
    // Don't reset the iterator manager here — its HMAC secret has been set
    // by the cluster server at startup and stateless tokens don't carry
    // server state across restarts anyway. Outstanding iterators issued
    // before the snapshot stay valid (they re-verify against the same
    // cluster-shared secret).

    for (const stream of snap.streams) {
      this.streams.set(stream.streamArn, stream);
      this.streamArnByTable.set(stream.tableName, stream.streamArn);
      // Recreate shards for the table — caller (state machine) is
      // expected to have called createTable/enableStream already for
      // table schema bookkeeping, but to be safe we set up a default
      // shard layout here if the table state is fresh.
      if (!this.stateByTable.has(stream.tableName)) {
        const streamId = `${stream.tableName}-restore-${Date.now().toString(36)}`;
        this.stateByTable.set(stream.tableName, {
          arn: stream.streamArn,
          shards: initialShardLayout(this.defaultInitialShards, streamId),
          seqCounter: 0,
          shardIdCounter: this.defaultInitialShards,
          streamId,
        });
      }
    }
    for (const { tableName, entries } of snap.changeFeeds) {
      if (!this.stateByTable.has(tableName)) {
        const streamId = `${tableName}-restore-${Date.now().toString(36)}`;
        this.stateByTable.set(tableName, {
          arn: this.streamArnByTable.get(tableName) ?? '',
          shards: initialShardLayout(this.defaultInitialShards, streamId),
          seqCounter: 0,
          shardIdCounter: this.defaultInitialShards,
          streamId,
        });
      }
      for (const entry of entries) this.appendToChangeFeed(entry);
    }
  }

  // ─── Describe / iterate ────────────────────────────────────────────────

  describeStream(streamArn: string): DescribeStreamOutput {
    const stream = this.streams.get(streamArn);
    if (!stream) throw new ResourceNotFoundException(`Stream not found: ${streamArn}`);
    const state = this.stateByTable.get(stream.tableName);
    const shards: ShardDescription[] = state
      ? state.shards.map(s => {
          const desc: ShardDescription = {
            shardId: s.shardId,
            sequenceNumberRange: {
              // AWS reports the first-written seq as StartingSequenceNumber;
              // empty shards show '0...0' as a placeholder.
              startingSequenceNumber: s.startingSequenceNumber || '000000000000000000000',
            },
          };
          if (s.endingSequenceNumber !== undefined) {
            desc.sequenceNumberRange.endingSequenceNumber = s.endingSequenceNumber;
          }
          if (s.parentShardId !== undefined) desc.parentShardId = s.parentShardId;
          return desc;
        })
      : [];
    return {
      streamDescription: {
        streamArn: stream.streamArn,
        streamLabel: stream.streamLabel,
        streamStatus: stream.streamStatus === 'ENABLING' || stream.streamStatus === 'ENABLED' ? 'ENABLED' : 'DISABLED',
        streamViewType: stream.streamViewType,
        creationRequestDateTime: stream.creationRequestDateTime,
        tableName: stream.tableName,
        shards,
      },
    };
  }

  // ─── Iterator + records ────────────────────────────────────────────────

  getShardIterator(input: GetShardIteratorInput): string;
  getShardIterator(streamArn: string, shardId: string, shardIteratorType: ShardIteratorType, sequenceNumber?: string): string;
  getShardIterator(arg1: GetShardIteratorInput | string, shardId?: string, shardIteratorType?: ShardIteratorType, sequenceNumber?: string): string {
    const input: GetShardIteratorInput = typeof arg1 === 'string'
      ? { streamArn: arg1, shardId: shardId!, shardIteratorType: shardIteratorType!, sequenceNumber }
      : arg1;
    const stream = this.streams.get(input.streamArn);
    if (!stream) throw new ResourceNotFoundException(`Stream not found: ${input.streamArn}`);
    const state = this.stateByTable.get(stream.tableName);
    if (!state) throw new ResourceNotFoundException(`Stream state missing for ${stream.tableName}`);
    const shard = state.shards.find(s => s.shardId === input.shardId);
    if (!shard) throw new ResourceNotFoundException(`Shard not found: ${input.shardId}`);

    // LATEST anchor = "next seq the publisher will assign" on this shard's
    // feed = decode(latestCursor()) + 1. Empty feed: '-1' → 0.
    const nextSeq = decodeCursorSeq(shard.feed.latestCursor()) + 1;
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

    const state = this.stateByTable.get(iter.tableName);
    if (!state) return { records: [], nextShardIterator: undefined };
    const shard = state.shards.find(s => s.shardId === iter.shardId);
    if (!shard) return { records: [], nextShardIterator: undefined };

    // Resume strictly AFTER fromCursor.
    const fromCursor = iter.position === 0 ? null : encodeCursorSeq(iter.position - 1);
    let result;
    try {
      result = shard.feed.drain(fromCursor, limit);
    } catch (e) {
      if (e instanceof CursorEvictedError) {
        const oldest = shard.feed.oldestCursor();
        const oldestSeq = oldest !== null ? decodeCursorSeq(oldest) : 'n/a';
        throw new ValidationException(
          `Shard iterator points to evicted data (cursor=${iter.position}, oldest=${oldestSeq})`,
        );
      }
      throw e;
    }
    if (result.evicted) {
      const oldest = shard.feed.oldestCursor();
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
    // NextShardIterator semantics:
    //   - If shard is CLOSED and we've drained every record (no more will
    //     come), return undefined so consumers know to move to children.
    //   - Otherwise return an advanced iterator.
    const advancedAfterDrain = shard.endingSequenceNumber !== undefined && recordsToReturn.length === 0;
    const nextShardIterator = advancedAfterDrain
      ? undefined
      : (recordsToReturn.length > 0
          ? this.iteratorManager.advanceIterator(shardIterator, recordsToReturn.length)
          : shardIterator);
    return { records, nextShardIterator };
  }

  // ─── Shard lifecycle: split / merge / retention ───────────────────────

  /**
   * Manually split a shard into two children. Closes the parent at its
   * current latest sequence, splits its hash range in half, and registers
   * two new open shards with `parentShardId = parent.shardId`.
   *
   * Returns the new children's shard ids. Throws if the parent doesn't
   * exist or is already closed.
   */
  splitShard(tableName: string, parentShardId: string): [string, string] {
    const state = this.stateByTable.get(tableName);
    if (!state) throw new ResourceNotFoundException(`No stream for table: ${tableName}`);
    const parent = state.shards.find(s => s.shardId === parentShardId);
    if (!parent) throw new ResourceNotFoundException(`Shard not found: ${parentShardId}`);
    if (parent.endingSequenceNumber !== undefined) {
      throw new ValidationException(`Shard ${parentShardId} is already closed`);
    }

    // Finalize parent at the most recent wire seq seen anywhere in the
    // stream — picks up any in-flight record. (Sequence numbers are
    // stream-wide monotonic so this stamps the parent with the last
    // assigned seq, not necessarily the parent's own last seq.)
    const finalSeq = String(state.seqCounter).padStart(21, '0');
    closeShard(parent, finalSeq);

    const mid = parent.hashRange.lo + Math.floor((parent.hashRange.hi - parent.hashRange.lo) / 2);
    const left: Shard = {
      shardId: formatShardId(state.streamId, state.shardIdCounter++),
      hashRange: { lo: parent.hashRange.lo, hi: mid },
      startingSequenceNumber: '',
      endingSequenceNumber: undefined,
      parentShardId,
      adjacentParentShardId: undefined,
      feed: new InMemoryChangeFeed<string, ChangeFeedEntry>(`stream:${state.streamId}:shard${state.shardIdCounter - 1}`),
      closedAtMs: undefined,
    };
    const right: Shard = {
      shardId: formatShardId(state.streamId, state.shardIdCounter++),
      hashRange: { lo: mid, hi: parent.hashRange.hi },
      startingSequenceNumber: '',
      endingSequenceNumber: undefined,
      parentShardId,
      adjacentParentShardId: undefined,
      feed: new InMemoryChangeFeed<string, ChangeFeedEntry>(`stream:${state.streamId}:shard${state.shardIdCounter - 1}`),
      closedAtMs: undefined,
    };
    state.shards.push(left, right);
    return [left.shardId, right.shardId];
  }

  /**
   * Manually merge two adjacent shards into one child. Both parents close
   * at the current seq; the child opens spanning their combined hash range.
   * Adjacency is enforced: shards must share a hash boundary.
   *
   * AWS only surfaces one `ParentShardId`; we still record the second
   * parent internally for retention bookkeeping.
   */
  mergeShards(tableName: string, parentAId: string, parentBId: string): string {
    const state = this.stateByTable.get(tableName);
    if (!state) throw new ResourceNotFoundException(`No stream for table: ${tableName}`);
    const a = state.shards.find(s => s.shardId === parentAId);
    const b = state.shards.find(s => s.shardId === parentBId);
    if (!a || !b) throw new ResourceNotFoundException(`Shard not found`);
    if (a.endingSequenceNumber !== undefined || b.endingSequenceNumber !== undefined) {
      throw new ValidationException(`Cannot merge a closed shard`);
    }
    // Adjacency: a.hi must equal b.lo OR b.hi must equal a.lo.
    let lo: number, hi: number, firstParent: Shard, secondParent: Shard;
    if (a.hashRange.hi === b.hashRange.lo) {
      lo = a.hashRange.lo; hi = b.hashRange.hi; firstParent = a; secondParent = b;
    } else if (b.hashRange.hi === a.hashRange.lo) {
      lo = b.hashRange.lo; hi = a.hashRange.hi; firstParent = b; secondParent = a;
    } else {
      throw new ValidationException(`Shards are not adjacent and cannot be merged`);
    }

    const finalSeq = String(state.seqCounter).padStart(21, '0');
    closeShard(a, finalSeq);
    closeShard(b, finalSeq);

    const child: Shard = {
      shardId: formatShardId(state.streamId, state.shardIdCounter++),
      hashRange: { lo, hi },
      startingSequenceNumber: '',
      endingSequenceNumber: undefined,
      parentShardId: firstParent.shardId,
      adjacentParentShardId: secondParent.shardId,
      feed: new InMemoryChangeFeed<string, ChangeFeedEntry>(`stream:${state.streamId}:shard${state.shardIdCounter - 1}`),
      closedAtMs: undefined,
    };
    state.shards.push(child);
    return child.shardId;
  }

  /**
   * Evict closed shards that are older than the 24h retention window and
   * have no records left. Returns the number of shards removed. Safe to
   * call repeatedly on a timer.
   */
  sweepRetention(nowMs: number = Date.now()): number {
    let removed = 0;
    for (const state of this.stateByTable.values()) {
      const before = state.shards.length;
      state.shards = state.shards.filter(s => {
        if (s.endingSequenceNumber === undefined) return true; // open
        const age = nowMs - (s.closedAtMs ?? 0);
        if (age < RETENTION_MS) return true; // within retention
        // Closed and over retention. Drop unconditionally — DynamoDB
        // honors the 24h ceiling and consumers are expected to keep
        // their iterator under that window.
        return false;
      });
      removed += before - state.shards.length;
    }
    return removed;
  }

  private generateStreamArn(tableName: string): string {
    return `arn:aws:dynamodb:local:000000000000:table/${tableName}/stream/${new Date().toISOString()}`;
  }
}

// `InMemoryChangeFeed` cursors are decimal-string encodings of monotonic
// per-feed sequence numbers (documented in `InMemoryChangeFeed.ts`).
function decodeCursorSeq(cursor: string): number {
  return Number.parseInt(cursor, 10);
}

function encodeCursorSeq(seq: number): string {
  return String(seq);
}
