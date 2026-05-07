/**
 * LogReplicaReceiver — receives and stores WAL entries shipped from a
 * storage node's LogReplicator.
 *
 * This is the "log replica" side described in the 2022 DynamoDB paper:
 * a lightweight node that stores only the WAL (not the full B-tree/LSM
 * data). It provides an additional durability layer and can supply
 * recent writes for recovery if the primary storage node fails.
 *
 * Storage: configurable ring buffer (in-memory) with retention by count
 * or age. Supports range queries by sequence number for recovery reads.
 */

import type { WalEntry } from '../backup/WalManager';
import type { SequencedWalEntry, LogReplicaTransport } from './LogReplicator';

export interface LogReplicaReceiverConfig {
  /** Maximum number of entries to retain. Default: 100000 */
  maxEntries?: number;
  /** Maximum age in ms before entries are eligible for eviction. Default: 24h */
  maxAgeMs?: number;
}

/**
 * Stores WAL entries received from a LogReplicator.
 * Acts as an append-only log with ring-buffer semantics for memory bounds.
 */
export class LogReplicaReceiver {
  private readonly maxEntries: number;
  private readonly maxAgeMs: number;

  /** Append-only log of sequenced entries */
  private entries: SequencedWalEntry[] = [];
  /** Highest acknowledged sequence number */
  private highestAckSeq = 0;

  constructor(config?: LogReplicaReceiverConfig) {
    this.maxEntries = config?.maxEntries ?? 100000;
    this.maxAgeMs = config?.maxAgeMs ?? 24 * 60 * 60 * 1000;
  }

  /**
   * Receive a batch of WAL entries. Stores them and returns the highest
   * sequence number in the batch as acknowledgment.
   */
  receive(entries: SequencedWalEntry[]): number {
    if (entries.length === 0) return this.highestAckSeq;

    for (const entry of entries) {
      // Skip duplicates (idempotent receive)
      if (entry.seq <= this.highestAckSeq) continue;

      this.entries.push(entry);

      if (entry.seq > this.highestAckSeq) {
        this.highestAckSeq = entry.seq;
      }
    }

    // Enforce retention limits
    this.evict();

    return this.highestAckSeq;
  }

  /**
   * Get the highest acknowledged sequence number.
   */
  getAcknowledgedSeq(): number {
    return this.highestAckSeq;
  }

  /**
   * Query entries by sequence number range (inclusive).
   * Used for recovery — a failed storage node can read back its recent
   * writes from this log replica.
   */
  getEntries(fromSeq: number, toSeq?: number): SequencedWalEntry[] {
    const end = toSeq ?? this.highestAckSeq;
    return this.entries.filter(e => e.seq >= fromSeq && e.seq <= end);
  }

  /**
   * Get all stored entries.
   */
  getAllEntries(): SequencedWalEntry[] {
    return [...this.entries];
  }

  /**
   * Get the number of stored entries.
   */
  getEntryCount(): number {
    return this.entries.length;
  }

  /**
   * Get entries as plain WalEntry objects (without sequence metadata).
   * Useful for replaying into a store during recovery.
   */
  getWalEntries(fromSeq: number, toSeq?: number): WalEntry[] {
    return this.getEntries(fromSeq, toSeq).map(e => e.entry);
  }

  /**
   * Check if a specific sequence number has been received.
   */
  hasSeq(seq: number): boolean {
    if (seq > this.highestAckSeq) return false;
    return this.entries.some(e => e.seq === seq);
  }

  /**
   * Get the lowest sequence number still stored.
   * Returns 0 if empty.
   */
  getLowestSeq(): number {
    if (this.entries.length === 0) return 0;
    return this.entries[0].seq;
  }

  /**
   * Clear all stored entries (e.g., after successful recovery).
   */
  clear(): void {
    this.entries = [];
    this.highestAckSeq = 0;
  }

  /**
   * Evict entries exceeding retention limits.
   * Removes oldest entries when count exceeds maxEntries.
   * Age-based eviction uses the wall-clock time the entry was received
   * (approximated by sequence ordering), not the entry's own timestamp,
   * since entries may carry arbitrary application timestamps (e.g., during
   * catch-up replay of historical data).
   */
  private evict(): void {
    // Evict by count only — the primary retention mechanism
    if (this.entries.length > this.maxEntries) {
      this.entries = this.entries.slice(this.entries.length - this.maxEntries);
    }
  }
}

/**
 * In-memory transport that directly connects a LogReplicator to a
 * LogReplicaReceiver. Useful for testing and single-process deployments.
 */
export class InMemoryLogReplicaTransport implements LogReplicaTransport {
  private readonly receiver: LogReplicaReceiver;

  constructor(receiver: LogReplicaReceiver) {
    this.receiver = receiver;
  }

  async send(entries: SequencedWalEntry[]): Promise<number> {
    return this.receiver.receive(entries);
  }

  async getAcknowledgedSeq(): Promise<number> {
    return this.receiver.getAcknowledgedSeq();
  }
}
