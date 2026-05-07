/**
 * LogReplicator — ships WAL entries to configured log replica endpoints for
 * additional durability beyond Raft consensus.
 *
 * Inspired by the 2022 DynamoDB paper's "log replicas": lightweight nodes
 * that only store the write-ahead log (not full B-tree/LSM state). They
 * provide an additional durability guarantee — if a storage node fails, log
 * replicas can supply recent writes for recovery.
 *
 * Design:
 * - Non-blocking on the write path (fire-and-forget with periodic sync checks)
 * - Tracks per-replica acknowledged sequence numbers
 * - Supports catch-up: if a replica falls behind, replays from local WAL
 */

import type { WalEntry } from '../backup/WalManager';

/**
 * Interface for shipping WAL entries to a log replica.
 * Abstractions allow in-memory (test) and network (production) implementations.
 */
export interface LogReplicaTransport {
  /**
   * Ship a batch of sequenced WAL entries to the replica.
   * Returns the highest sequence number acknowledged by the replica.
   */
  send(entries: SequencedWalEntry[]): Promise<number>;

  /**
   * Query the replica for its current highest acknowledged sequence number.
   */
  getAcknowledgedSeq(): Promise<number>;
}

export interface SequencedWalEntry {
  seq: number;
  entry: WalEntry;
}

export interface LogReplicatorConfig {
  /** Transports for each replica target */
  replicas: LogReplicaTransport[];
  /** Maximum entries to batch in a single send. Default: 100 */
  maxBatchSize?: number;
  /** Interval in ms for periodic sync checks. Default: 1000 */
  syncIntervalMs?: number;
  /** Maximum entries to buffer in memory before dropping oldest. Default: 10000 */
  maxBufferSize?: number;
}

/**
 * Ships WAL entries to one or more log replicas asynchronously.
 *
 * Usage:
 *   const replicator = new LogReplicator({ replicas: [transport1, transport2] });
 *   replicator.start();
 *   // After each write:
 *   replicator.enqueue(walEntry);
 *   // On shutdown:
 *   await replicator.stop();
 */
export class LogReplicator {
  private readonly replicas: LogReplicaTransport[];
  private readonly maxBatchSize: number;
  private readonly syncIntervalMs: number;
  private readonly maxBufferSize: number;

  /** In-memory buffer of entries awaiting replication */
  private buffer: SequencedWalEntry[] = [];
  /** Current sequence counter */
  private currentSeq = 0;
  /** Per-replica acknowledged sequence numbers */
  private replicaAckSeqs: Map<LogReplicaTransport, number> = new Map();
  /** Periodic sync timer handle */
  private syncTimer: ReturnType<typeof setInterval> | null = null;
  /** Whether the replicator is running */
  private running = false;
  /** Promise for in-flight flush operations (used to await in stop()) */
  private flushPromise: Promise<void> | null = null;

  constructor(config: LogReplicatorConfig) {
    this.replicas = config.replicas;
    this.maxBatchSize = config.maxBatchSize ?? 100;
    this.syncIntervalMs = config.syncIntervalMs ?? 1000;
    this.maxBufferSize = config.maxBufferSize ?? 10000;

    for (const replica of this.replicas) {
      this.replicaAckSeqs.set(replica, 0);
    }
  }

  /**
   * Start the replicator. Begins periodic sync checks.
   */
  start(): void {
    if (this.running) return;
    this.running = true;
    this.syncTimer = setInterval(() => {
      this.flushPromise = this.flush().catch(() => {});
    }, this.syncIntervalMs);
  }

  /**
   * Stop the replicator. Flushes remaining entries and cancels periodic syncs.
   */
  async stop(): Promise<void> {
    if (!this.running) return;
    this.running = false;
    if (this.syncTimer) {
      clearInterval(this.syncTimer);
      this.syncTimer = null;
    }
    // Final flush
    await this.flush();
    if (this.flushPromise) {
      await this.flushPromise;
    }
  }

  /**
   * Enqueue a WAL entry for replication. Non-blocking — returns immediately.
   * Assigns a monotonically increasing sequence number to the entry.
   */
  enqueue(entry: WalEntry): number {
    const seq = ++this.currentSeq;
    this.buffer.push({ seq, entry });

    // Evict oldest if buffer exceeds max
    if (this.buffer.length > this.maxBufferSize) {
      this.buffer = this.buffer.slice(this.buffer.length - this.maxBufferSize);
    }

    return seq;
  }

  /**
   * Get the current sequence number (highest assigned).
   */
  getCurrentSeq(): number {
    return this.currentSeq;
  }

  /**
   * Get the acknowledged sequence number for a specific replica.
   */
  getReplicaAckSeq(replica: LogReplicaTransport): number {
    return this.replicaAckSeqs.get(replica) ?? 0;
  }

  /**
   * Get the minimum acknowledged sequence across all replicas.
   * This represents the "durable" watermark — all entries up to this
   * sequence have been acknowledged by every replica.
   */
  getMinAckSeq(): number {
    if (this.replicas.length === 0) return this.currentSeq;
    let min = Infinity;
    for (const replica of this.replicas) {
      const ack = this.replicaAckSeqs.get(replica) ?? 0;
      if (ack < min) min = ack;
    }
    return min === Infinity ? 0 : min;
  }

  /**
   * Flush pending entries to all replicas. Sends unacknowledged entries
   * in batches up to maxBatchSize.
   */
  async flush(): Promise<void> {
    const promises = this.replicas.map(replica => this.flushToReplica(replica));
    await Promise.allSettled(promises);

    // Trim buffer: entries acknowledged by all replicas can be discarded
    const minAck = this.getMinAckSeq();
    if (minAck > 0) {
      this.buffer = this.buffer.filter(e => e.seq > minAck);
    }
  }

  /**
   * Perform catch-up for a specific replica using entries from the buffer.
   * If the replica is behind, sends all entries from its last ack to current.
   */
  async catchUpReplica(replica: LogReplicaTransport): Promise<void> {
    await this.flushToReplica(replica);
  }

  /**
   * Get entries from the buffer by sequence range (inclusive).
   * Used for catch-up scenarios.
   */
  getBufferedEntries(fromSeq: number, toSeq?: number): SequencedWalEntry[] {
    const end = toSeq ?? this.currentSeq;
    return this.buffer.filter(e => e.seq >= fromSeq && e.seq <= end);
  }

  /**
   * Load entries from an external source (e.g., reading from the local WAL)
   * into the buffer for catch-up replication. Entries must have sequence
   * numbers assigned.
   */
  loadForCatchUp(entries: SequencedWalEntry[]): void {
    // Merge with existing buffer, avoiding duplicates
    const existingSeqs = new Set(this.buffer.map(e => e.seq));
    for (const entry of entries) {
      if (!existingSeqs.has(entry.seq)) {
        this.buffer.push(entry);
      }
      if (entry.seq > this.currentSeq) {
        this.currentSeq = entry.seq;
      }
    }
    // Sort by seq
    this.buffer.sort((a, b) => a.seq - b.seq);
    // Enforce max buffer
    if (this.buffer.length > this.maxBufferSize) {
      this.buffer = this.buffer.slice(this.buffer.length - this.maxBufferSize);
    }
  }

  private async flushToReplica(replica: LogReplicaTransport): Promise<void> {
    const ackSeq = this.replicaAckSeqs.get(replica) ?? 0;
    const pending = this.buffer.filter(e => e.seq > ackSeq);
    if (pending.length === 0) return;

    // Send in batches
    for (let i = 0; i < pending.length; i += this.maxBatchSize) {
      const batch = pending.slice(i, i + this.maxBatchSize);
      try {
        const newAck = await replica.send(batch);
        const currentAck = this.replicaAckSeqs.get(replica) ?? 0;
        if (newAck > currentAck) {
          this.replicaAckSeqs.set(replica, newAck);
        }
      } catch {
        // Transport failure — will retry on next flush cycle
        break;
      }
    }
  }
}
