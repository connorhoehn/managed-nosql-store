/**
 * LogReplicator — thin DynamoDB-specific re-exports of the generic
 * LogReplicator from distributed-core, specialized for WalEntry.
 */

import { LogReplicator as GenericLogReplicator } from 'distributed-core';
import type {
  LogReplicaTransport as GenericLogReplicaTransport,
  LogReplicatorConfig as GenericLogReplicatorConfig,
  SequencedEntry,
} from 'distributed-core';
import type { WalEntry } from '../backup/WalManager';

// ─── WalEntry-specific type aliases ─────────────────────────────────────────

export type LogReplicaTransport = GenericLogReplicaTransport<WalEntry>;
export type SequencedWalEntry = SequencedEntry<WalEntry>;
export type LogReplicatorConfig = GenericLogReplicatorConfig<WalEntry>;

// ─── Re-export the class with WalEntry specialization ───────────────────────

/**
 * LogReplicator specialized for WalEntry.
 * Identical to `LogReplicator<WalEntry>` from distributed-core.
 */
export class LogReplicator extends GenericLogReplicator<WalEntry> {
  constructor(config: LogReplicatorConfig) {
    super(config);
  }
}
