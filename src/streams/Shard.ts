/**
 * Shard primitive for DynamoDB-style stream sharding.
 *
 * A stream is partitioned across N shards. Each item write is routed to a
 * shard by hashing its partition key. Each shard has its own InMemoryChangeFeed
 * so per-shard reads (via GetShardIterator/GetRecords) are independent —
 * KCL-style consumers can fan out across shards in parallel.
 *
 * Sequence numbers are stream-wide monotonic (AWS contract): a single
 * counter per stream produces all sequence numbers; the shard that owns
 * a given write records the (already-assigned) sequence number on its
 * own feed. Within a shard, sequence numbers are still monotonic; across
 * shards they may interleave.
 *
 * Shard lifecycle:
 *   - OPEN: actively receiving writes; sequenceNumberRange.endingSequenceNumber undefined.
 *   - CLOSED (after split or merge): no new writes; consumers may still read
 *     up to the endingSequenceNumber. Once empty AND older than retention,
 *     the parent shard is GC'd.
 *
 * Parent/child lineage:
 *   - splitShard: parent → 2 children, each with parentShardId = parent.shardId.
 *   - mergeShards: 2 parents → 1 child with parentShardId = first parent
 *     (DynamoDB exposes only one parent id; the merge fact is implicit in
 *     timing). The harness records both parents internally for retention.
 */
import { InMemoryChangeFeed } from 'distributed-core/dist/cluster/changefeed/InMemoryChangeFeed';
import type { Mutation } from 'distributed-core/dist/cluster/changefeed/ChangeFeed';
import { ChangeFeedEntry } from './projections';
import { createHash } from 'crypto';

/** Half-open hash range [lo, hi). Together all shards' ranges tile [0, 2^32). */
export interface HashRange {
  lo: number;
  hi: number;
}

export interface Shard {
  shardId: string;
  /** Half-open hash range owned by this shard. */
  hashRange: HashRange;
  /** First wire sequence number written to this shard. '' if shard is empty. */
  startingSequenceNumber: string;
  /** Final wire sequence number written to this shard, set on close. undefined while open. */
  endingSequenceNumber: string | undefined;
  /** Parent shard id (if this shard was created via split/merge). */
  parentShardId: string | undefined;
  /** Secondary parent id for shards created via merge. Internal use. */
  adjacentParentShardId: string | undefined;
  /** Per-shard append-only change feed. */
  feed: InMemoryChangeFeed<string, ChangeFeedEntry>;
  /** Unix epoch ms when this shard was closed (for retention bookkeeping). */
  closedAtMs: number | undefined;
}

/**
 * Hash a partition-key string to a uint32 in [0, 2^32). Uses SHA-1 trimmed
 * to 4 bytes — fast enough at our throughput and uniformly distributed
 * across the hash space. (CRC-32 would also work; SHA-1 doesn't require
 * a dependency.)
 */
export function hashPartitionKey(partitionKey: string): number {
  const digest = createHash('sha1').update(partitionKey).digest();
  // High 4 bytes as unsigned 32-bit integer.
  return digest.readUInt32BE(0);
}

/**
 * Initial shard layout for a fresh stream. N shards split [0, 2^32)
 * uniformly. Defaults to 4 — covers KCL-style consumer fan-out while
 * keeping per-shard memory cheap.
 */
export function initialShardLayout(numShards: number, streamId: string): Shard[] {
  if (numShards < 1) throw new Error(`numShards must be >= 1, got ${numShards}`);
  const SPACE = 0x100000000;
  const step = Math.floor(SPACE / numShards);
  const shards: Shard[] = [];
  for (let i = 0; i < numShards; i++) {
    const lo = i * step;
    const hi = i === numShards - 1 ? SPACE : (i + 1) * step;
    shards.push({
      shardId: formatShardId(streamId, i),
      hashRange: { lo, hi },
      startingSequenceNumber: '',
      endingSequenceNumber: undefined,
      parentShardId: undefined,
      adjacentParentShardId: undefined,
      feed: new InMemoryChangeFeed<string, ChangeFeedEntry>(`stream:${streamId}:shard${i}`),
      closedAtMs: undefined,
    });
  }
  return shards;
}

/**
 * Find the shard whose hash range contains the given hash value. Returns
 * undefined if no open shard owns the value (e.g., a write arrived after
 * the relevant shard was closed and before its children were registered;
 * the caller should retry on the children).
 */
export function findOwningShard(shards: Shard[], hash: number): Shard | undefined {
  for (const s of shards) {
    if (s.endingSequenceNumber !== undefined) continue; // closed shard doesn't accept writes
    if (hash >= s.hashRange.lo && hash < s.hashRange.hi) return s;
  }
  return undefined;
}

/**
 * Generate a shard id. Format: `shardId-{streamId}-{counter}`. Counter is
 * a monotonically increasing integer per stream so split-children get
 * distinguishable ids from their parent.
 */
export function formatShardId(streamId: string, counter: number): string {
  return `shardId-${streamId}-${counter.toString().padStart(8, '0')}`;
}

/**
 * Publish a ChangeFeedEntry to a shard's feed. Mutation type follows the
 * existing convention: REMOVE → 'delete', else 'put'.
 */
export function publishToShard(shard: Shard, entry: ChangeFeedEntry): void {
  const mutation: Mutation<string, ChangeFeedEntry> = {
    type: entry.eventName === 'REMOVE' ? 'delete' : 'put',
    key: entry.sequenceNumber,
    value: entry,
    previousValue: undefined,
    timestamp: Date.now(),
  };
  // Track first/last seq numbers seen for the shard. AWS sets
  // StartingSequenceNumber lazily on first write and EndingSequenceNumber
  // on close — we record StartingSequenceNumber here and EndingSequenceNumber
  // in closeShard().
  if (shard.startingSequenceNumber === '') shard.startingSequenceNumber = entry.sequenceNumber;
  shard.feed.publish(mutation);
}

/**
 * Close a shard. Records its final sequence number (the most recent write,
 * or the most recent at close time) and timestamps the close. Children
 * (when registered separately) inherit hashRange coverage.
 */
export function closeShard(shard: Shard, finalSequenceNumber: string): void {
  shard.endingSequenceNumber = finalSequenceNumber;
  shard.closedAtMs = Date.now();
}
