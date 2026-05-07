/**
 * LogReplicaReceiver — thin DynamoDB-specific re-exports of the generic
 * LogReplicaReceiver and InMemoryLogReplicaTransport from distributed-core,
 * specialized for WalEntry.
 */

import {
  LogReplicaReceiver as GenericLogReplicaReceiver,
  InMemoryLogReplicaTransport as GenericInMemoryLogReplicaTransport,
} from 'distributed-core';
import type { LogReplicaReceiverConfig } from 'distributed-core';
import type { WalEntry } from '../backup/WalManager';
import type { LogReplicaTransport, SequencedWalEntry } from './LogReplicator';

export type { LogReplicaReceiverConfig };

/**
 * LogReplicaReceiver specialized for WalEntry.
 * Identical to `LogReplicaReceiver<WalEntry>` from distributed-core.
 */
export class LogReplicaReceiver extends GenericLogReplicaReceiver<WalEntry> {
  constructor(config?: LogReplicaReceiverConfig) {
    super(config);
  }

  /**
   * Get entries as plain WalEntry objects (without sequence metadata).
   * DynamoDB-specific convenience method for replaying into a store during recovery.
   */
  getWalEntries(fromSeq: number, toSeq?: number): WalEntry[] {
    return this.getEntries(fromSeq, toSeq).map(e => e.entry);
  }
}

/**
 * In-memory transport that directly connects a LogReplicator to a
 * LogReplicaReceiver. Useful for testing and single-process deployments.
 * Specialized for WalEntry.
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
