/**
 * DynamoDB Raft State Machine — applies DynamoDB commands from the Raft log
 * to a local DurableItemStore.
 *
 * This is the bridge between distributed-core's Raft consensus engine and
 * managed-nosql-store's storage layer. Each committed log entry contains a
 * DynamoDB operation that is deterministically applied to the local store.
 *
 * Snapshots (Phase 8 — roadmap item 12)
 * ─────────────────────────────────────
 * Snapshots capture the *full* state of the local store so a brand-new replica
 * can bootstrap from snapshot + tail-of-WAL once older WAL segments have been
 * truncated. The snapshot envelope is versioned:
 *
 *   v1 (legacy): { tables: [{ schema, items: [{key, item}] }] }
 *   v2 (current): { version: 2, tables: [...with full schema (TTL,
 *                  streamEnabled, streamViewType)...], streams: { seqCounter,
 *                  streams[], changeFeeds[] } }
 *
 * The reader accepts both v1 and v2 for backward compatibility during rolling
 * upgrades. New writers always emit v2.
 *
 * GSIs are NOT serialized — they are deterministically rebuilt on import via
 * putItem. Tradeoff: smaller snapshots and zero risk of GSI drift, in exchange
 * for O(N * G) restore time where G = number of GSIs. For our cluster sizes
 * (≤ 20 GSIs/table, ≤ 1M items/table) this is acceptable.
 *
 * Streaming serialization
 * ───────────────────────
 * `exportSnapshotChunks()` yields the snapshot in table-sized chunks suitable
 * for streaming transfer (e.g., over an InstallSnapshot RPC) without loading
 * the entire dataset into memory at once. The synchronous `exportUserState()`
 * still returns one in-memory object because that's the contract of
 * `RaftStateMachineBase.exportSnapshot()`; it builds the envelope by collecting
 * chunks so the two paths can't drift.
 */

import { createHash } from 'crypto';
import { RaftStateMachineBase } from 'distributed-core';
import type { RaftLogEntry, RaftClusterConfig } from 'distributed-core';
import type { Item, Key, TableSchema, GSISchema, AttributeValue } from '../../types';
import type { ChangeFeedEntry } from '../../streams/projections';
import type { Stream } from '../../streams/StreamManager';
import { ItemStore } from '../../store/ItemStore';
import type { CreateTableInput } from '../../operations/create-table';
import { updateItem } from '../../operations/update-item';
import type { UpdateItemOutput } from '../../operations/update-item';
import { transactWriteItems } from '../../operations/transact';
import type { TransactWriteRequest } from '../../operations/transact';
import { evaluateCondition } from '../../expressions/condition';
import { withLegacyNumbers } from '../../expressions/decimal';
import { TransactionCanceledException, ConditionalCheckFailedException, IdempotentParameterMismatchException } from '../../errors';


/** Current snapshot format version emitted by this state machine. */
export const SNAPSHOT_FORMAT_VERSION = 2;

/** Condition of a put or delete, evaluated when the entry is applied. */
export interface WriteCondition {
  conditionExpression: string;
  expressionAttributeNames?: Record<string, string>;
  expressionAttributeValues?: Record<string, AttributeValue>;
}

/**
 * Since 2, entries carry numbers in canonical spelling and 1 and 1.0 name the
 * same key. Entries without `numberFormat` were written by 0.13.4 or earlier.
 */
export const CURRENT_NUMBER_FORMAT = 2;

/** How long a ClientRequestToken is remembered, as in DynamoDB. */
const TRANSACT_TOKEN_TTL_MS = 10 * 60 * 1000;

/** A transaction that was applied under a ClientRequestToken. */
interface TransactToken {
  /** Hash of the transaction's items. */
  hash: string;
  /** Proposal time (ms) carried by the entry. */
  at: number;
}

/**
 * Commands that can be proposed through the Raft log.
 */
export type DynamoCommand = { numberFormat?: number } & (
  | ({ type: 'put'; tableName: string; item: Item; originRegion?: string } & Partial<WriteCondition>)
  | ({
      type: 'delete';
      tableName: string;
      key: Key;
      originRegion?: string;
      /**
       * Provenance marker for the resulting REMOVE stream event. When set
       * to 'ttl' the StreamManager attaches the `principalId: dynamodb.amazonaws.com`
       * userIdentity that AWS SDKs use to distinguish background TTL
       * eviction from user-initiated deletes. Proposed by the leader's
       * TTLSweeper; never by direct user requests.
       */
      deletedBy?: 'ttl';
    } & Partial<WriteCondition>)
  | { type: 'create-table'; input: CreateTableInput }
  | { type: 'delete-table'; tableName: string }
  /**
   * Set or clear a table's TTL attribute. Routed through Raft so every
   * replica's schema (and thus the TTLSweeper's index) converges.
   * `attributeName: undefined` disables TTL.
   */
  | { type: 'set-ttl-attribute'; tableName: string; attributeName: string | undefined }
  // ─── Global Tables admin (Raft-coordinated registry) ────────────────────
  // These commands flow through Raft so every node in the local cluster
  // ends up with the same view of which tables are global and which
  // regions are peers. The state machine applies them by calling the
  // (optional) GlobalTablesRegistry attached to the local node.
  | {
      type: 'register-global-table';
      globalTableName: string;
      replicationGroup: Array<{ regionName: string; endpoint?: string }>;
      localRegionId: string;
    }
  | {
      type: 'add-global-table-replica';
      globalTableName: string;
      regionName: string;
      endpoint?: string;
    }
  | {
      type: 'remove-global-table-replica';
      globalTableName: string;
      regionName: string;
    }
  // ─── Backups + PITR admin (Raft-coordinated registry) ───────────────────
  // Payload carries everything the registry needs; no snapshot I/O —
  // the leader already wrote the file before proposing.
  | {
      type: 'create-backup';
      backupId: string;
      backupArn: string;
      backupName: string;
      tableName: string;
      creationDateTime: number;
      backupSizeBytes: number;
      itemCount: number;
      status: 'AVAILABLE';
      backupType: 'USER';
      snapshotId: string;
    }
  | { type: 'delete-backup'; backupArn: string }
  | { type: 'set-pitr'; tableName: string; enabled: boolean }
  // ─── UpdateTable sub-operations (Raft-coordinated schema mutations) ──────
  // A single `update-table` command carries the full delta so every node
  // applies the same set of changes atomically in one log entry. The leader
  // validates and computes the delta before proposing; followers just apply.
  | {
      type: 'update-table';
      tableName: string;
      /** Add a new GSI. Mutually exclusive with deleteGSI in a single command. */
      addGSI?: {
        indexName: string;
        hashKey: { name: string; type: 'S' | 'N' | 'B' };
        sortKey?: { name: string; type: 'S' | 'N' | 'B' };
        projection?: 'ALL' | 'KEYS_ONLY' | { INCLUDE: string[] };
      };
      /** Drop a GSI by name. */
      deleteGSI?: string;
      /** New billing mode (PROVISIONED | PAY_PER_REQUEST). */
      billingMode?: import('../../types').BillingMode;
      provisionedThroughput?: import('../../types').ProvisionedThroughput;
      /** Stream enable/disable toggle. `undefined` means no change. */
      streamEnabled?: boolean;
      streamViewType?: 'NEW_IMAGE' | 'OLD_IMAGE' | 'KEYS_ONLY' | 'NEW_AND_OLD_IMAGES';
      /** Deletion-protection flag. `undefined` means no change. */
      deletionProtectionEnabled?: boolean;
      /** Table storage class. `undefined` means no change. */
      tableClass?: import('../../types').TableClass;
      /** SSE settings update. `undefined` means no change. */
      sseSpecification?: import('../../types').SSESpecification;
    }
  // ─── UpdateItem (Raft-coordinated so every replica applies the same update) ─
  // The apply phase on every node runs the deterministic update expression
  // against local state and writes the result. No clock reads, no random.
  | {
      type: 'update-item';
      tableName: string;
      key: Key;
      updateExpression: string;
      conditionExpression?: string;
      expressionAttributeNames?: Record<string, string>;
      expressionAttributeValues?: Record<string, AttributeValue>;
      returnValues?: 'NONE' | 'ALL_OLD' | 'ALL_NEW' | 'UPDATED_OLD' | 'UPDATED_NEW';
      returnValuesOnConditionCheckFailure?: 'NONE' | 'ALL_OLD';
    }
  // ─── TransactWriteItems (Raft-coordinated atomic transaction) ─────────────
  // Phase 1 (conditions) and Phase 2 (writes) both happen in applyCommand so
  // every replica's apply either commits all writes or rejects the whole
  // transaction with TransactionCanceledException. Determinism preserved.
  | {
      type: 'transact-write';
      items: TransactWriteRequest[];
      clientRequestToken?: string;
      /**
       * Leader's clock (ms) when the entry was proposed. Absent in entries
       * written by 0.13.4 or earlier, whose token is ignored as it was then.
       */
      proposedAt?: number;
    }
  // ─── Tag mutations (Raft-coordinated so every replica converges) ─────────
  // Each tag key-value pair is applied atomically on every node. The leader
  // validates table existence before proposing; apply is idempotent on replay.
  | {
      type: 'tag-resource';
      tableName: string;
      tags: Array<{ key: string; value: string }>;
    }
  | {
      type: 'untag-resource';
      tableName: string;
      tagKeys: string[];
    }
);

/**
 * Result of applying a command.
 */
export type DynamoCommandResult =
  | { type: 'put'; previousItem?: Item; error?: Error }
  | { type: 'delete'; previousItem?: Item; error?: Error }
  | { type: 'create-table' }
  | { type: 'delete-table' }
  | { type: 'set-ttl-attribute' }
  | { type: 'register-global-table' }
  | { type: 'add-global-table-replica' }
  | { type: 'remove-global-table-replica' }
  | { type: 'create-backup' }
  | { type: 'delete-backup' }
  | { type: 'set-pitr' }
  | { type: 'update-table' }
  | { type: 'update-item'; output: UpdateItemOutput; error?: Error }
  | { type: 'transact-write'; error?: Error }
  | { type: 'tag-resource' }
  | { type: 'untag-resource' };

/** A single table block in a snapshot. */
export interface SnapshotTable {
  schema: TableSchema;
  items: Array<{ key: string; item: Item }>;
}

/** Streams sub-state in a snapshot. */
export interface SnapshotStreamsState {
  seqCounter: number;
  streams: Stream[];
  changeFeeds: Array<{ tableName: string; entries: ChangeFeedEntry[] }>;
}

/**
 * v2 snapshot envelope. v1 is the same shape minus `version` and `streams`.
 * The reader accepts both.
 */
export interface DynamoSnapshotState {
  version?: number;
  tables: SnapshotTable[];
  streams?: SnapshotStreamsState;
  /** Remembered ClientRequestTokens, oldest first. Absent when there are none. */
  transactTokens?: Array<[token: string, record: TransactToken]>;
}

/**
 * A streamed snapshot chunk. The producer emits chunks in this order:
 *   1. one 'header' chunk
 *   2. one 'table' chunk per table (with its full item set)
 *   3. one 'streams' chunk with the StreamManager state
 *   4. one 'transact-tokens' chunk, if any ClientRequestToken is remembered
 *   5. one 'footer' chunk
 *
 * Consumers that don't need streaming can collect all chunks and pass them to
 * {@link assembleSnapshotFromChunks} to rebuild the in-memory envelope.
 */
export type SnapshotChunk =
  | { kind: 'header'; version: number; tableCount: number }
  | { kind: 'table'; table: SnapshotTable }
  | { kind: 'streams'; streams: SnapshotStreamsState }
  | { kind: 'transact-tokens'; tokens: Array<[token: string, record: TransactToken]> }
  | { kind: 'footer' };

/**
 * Re-assemble a chunked snapshot stream into a single envelope. Useful when
 * the consumer is happy to materialize everything in memory.
 */
export function assembleSnapshotFromChunks(chunks: Iterable<SnapshotChunk>): DynamoSnapshotState {
  const tables: SnapshotTable[] = [];
  let version = SNAPSHOT_FORMAT_VERSION;
  let streams: SnapshotStreamsState | undefined;
  let transactTokens: DynamoSnapshotState['transactTokens'];
  for (const c of chunks) {
    switch (c.kind) {
      case 'header':
        version = c.version;
        break;
      case 'table':
        tables.push(c.table);
        break;
      case 'streams':
        streams = c.streams;
        break;
      case 'transact-tokens':
        transactTokens = c.tokens;
        break;
      case 'footer':
        break;
    }
  }
  return { version, tables, streams, ...(transactTokens ? { transactTokens } : {}) };
}

/** Hash of a transaction's content, independent of attribute order. */
function hashTransactItems(items: TransactWriteRequest[]): string {
  const json = JSON.stringify(items, (_k, v) =>
    v && typeof v === 'object' && !Array.isArray(v)
      ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1)))
      : v);
  return createHash('sha256').update(json).digest('base64');
}

/**
 * The Raft state machine for DynamoDB operations. Extends distributed-core's
 * RaftStateMachineBase to handle built-in Raft commands (noop, config-change)
 * automatically while routing DynamoDB commands through the local ItemStore.
 */
export class DynamoStateMachine extends RaftStateMachineBase<DynamoCommand, DynamoCommandResult> {
  private readonly store: ItemStore;
  /** ClientRequestTokens applied in the last 10 minutes of log time, oldest first. */
  private transactTokens = new Map<string, TransactToken>();
  /** `at` of the last entry of `transactTokens`. */
  private newestTokenAt = 0;
  /**
   * Optional GlobalTablesRegistry attached by the cluster harness. When
   * present, register-/add-/remove-global-table-replica commands route to
   * it so every cluster node converges on the same registry view via Raft.
   * Single-region single-node deployments leave this undefined.
   */
  private globalTablesRegistry: import('../../global-tables/GlobalTablesRegistry').GlobalTablesRegistry | undefined;
  /** Optional BackupsRegistry — mirrors globalTablesRegistry pattern. */
  private backupsRegistry: import('../../backup/BackupsRegistry').BackupsRegistry | undefined;

  constructor(clusterConfig: RaftClusterConfig) {
    super(clusterConfig);
    this.store = new ItemStore();
  }

  /**
   * Attach a GlobalTablesRegistry. The registry's state will be updated on
   * every Raft-committed register/add/remove-global-table-replica command.
   * Caller is responsible for constructing the registry against the same
   * ItemStore that this state machine wraps.
   */
  attachGlobalTablesRegistry(reg: import('../../global-tables/GlobalTablesRegistry').GlobalTablesRegistry): void {
    this.globalTablesRegistry = reg;
  }

  /** Attach a BackupsRegistry — mirrors attachGlobalTablesRegistry pattern. */
  attachBackupsRegistry(reg: import('../../backup/BackupsRegistry').BackupsRegistry): void {
    this.backupsRegistry = reg;
  }

  // ─── Entity-level stubs ─────────────────────────────────────────────────
  // The RaftEntityRegistry calls these methods on the state machine when nodes
  // join/leave the cluster. Our custom state machine doesn't use entities,
  // so we provide no-op stubs to prevent runtime errors.

  getEntity(_id: string): null { return null; }
  getEntityHost(_id: string): null { return null; }
  getAllKnownEntities(): any[] { return []; }
  getLocalEntities(): any[] { return []; }
  getEntitiesByNode(_nodeId: string): any[] { return []; }
  getEntitiesByPrefix(_prefix: string): any[] { return []; }

  /**
   * Get the underlying ItemStore for direct reads.
   */
  getStore(): ItemStore {
    return this.store;
  }

  /**
   * Apply a DynamoDB command to the local store. Called by the Raft engine
   * when a log entry is committed. Must be deterministic.
   */
  protected applyCommand(command: DynamoCommand, _entry: RaftLogEntry<DynamoCommand>): DynamoCommandResult {
    return withLegacyNumbers(command.numberFormat === undefined, () => this.applyDynamoCommand(command));
  }

  /** Throws unless the command has no condition, or its condition holds. */
  private checkCondition(command: { tableName: string } & Partial<WriteCondition>, key: Key): void {
    if (!command.conditionExpression) return;
    const existing = this.store.get(command.tableName, key);
    if (!evaluateCondition(command.conditionExpression, existing ?? {}, command)) {
      throw new ConditionalCheckFailedException(existing);
    }
  }

  /**
   * True if this transaction was already applied under its token. The clock is
   * the newest proposal time seen, so it never runs backwards when leadership
   * moves to a node whose clock is behind, and is the same on every replica.
   */
  private isRepeatedTransaction(token: string, hash: string, proposedAt: number): boolean {
    const seen = this.transactTokens.get(token);
    if (!seen || seen.at + TRANSACT_TOKEN_TTL_MS <= this.tokenClock(proposedAt)) return false;
    if (seen.hash !== hash) throw new IdempotentParameterMismatchException();
    return true;
  }

  private rememberTransaction(token: string, hash: string, proposedAt: number): void {
    const at = this.tokenClock(proposedAt);
    for (const [old, record] of this.transactTokens) {
      if (record.at + TRANSACT_TOKEN_TTL_MS > at) break;
      this.transactTokens.delete(old);
    }
    this.transactTokens.set(token, { hash, at });
    this.newestTokenAt = at;
  }

  private tokenClock(proposedAt: number): number {
    return Math.max(this.newestTokenAt, proposedAt);
  }

  private applyDynamoCommand(command: DynamoCommand): DynamoCommandResult {
    switch (command.type) {
      // As in update-item below, errors are returned: a throw here would leave
      // the apply loop stuck on this entry.
      case 'put': {
        try {
          this.checkCondition(command, command.item);
          return { type: 'put', previousItem: this.store.put(command.tableName, command.item) };
        } catch (err: any) {
          return { type: 'put', error: err };
        }
      }

      case 'delete': {
        try {
          this.checkCondition(command, command.key);
          const opts = command.deletedBy ? { deletedBy: command.deletedBy } : undefined;
          return { type: 'delete', previousItem: this.store.delete(command.tableName, command.key, opts) };
        } catch (err: any) {
          return { type: 'delete', error: err };
        }
      }

      case 'create-table': {
        try {
          this.store.createTable({
            tableName: command.input.tableName,
            hashKey: command.input.hashKey,
            sortKey: command.input.sortKey,
            gsis: command.input.gsis?.map(g => ({
              indexName: g.indexName,
              hashKey: g.hashKey,
              sortKey: g.sortKey,
              projection: typeof g.projection === 'string'
                ? { type: g.projection as 'ALL' | 'KEYS_ONLY', nonKeyAttributes: undefined }
                : { type: 'INCLUDE' as const, nonKeyAttributes: (g.projection as any).INCLUDE },
            })),
            lsis: command.input.lsis?.map(l => ({
              indexName: l.indexName,
              sortKey: l.sortKey,
              projection: typeof l.projection === 'string'
                ? { type: l.projection as 'ALL' | 'KEYS_ONLY', nonKeyAttributes: undefined }
                : { type: 'INCLUDE' as const, nonKeyAttributes: (l.projection as any).INCLUDE },
            })),
            ttlAttribute: command.input.ttlAttribute,
            streamEnabled: command.input.streamEnabled,
            streamViewType: command.input.streamViewType,
            billingMode: command.input.billingMode,
            provisionedThroughput: command.input.provisionedThroughput,
            // Bug 3 fix: propagate all optional CreateTable fields so every
            // node applies the same schema. Previously these were silently
            // dropped in the Raft apply path.
            deletionProtectionEnabled: command.input.deletionProtectionEnabled,
            tableClass: command.input.tableClass,
            sseDescription: command.input.sseSpecification?.enabled
              ? {
                  status: 'ENABLED' as const,
                  sseType: command.input.sseSpecification.sseType ?? 'AES256',
                  ...(command.input.sseSpecification.kmsMasterKeyId
                    ? { kmsMasterKeyArn: command.input.sseSpecification.kmsMasterKeyId }
                    : {}),
                }
              : undefined,
          });
          // Apply tags idempotently after table creation (same as create-table.ts).
          if (command.input.tags && command.input.tags.length > 0) {
            for (const t of command.input.tags) {
              this.store.addTag(command.input.tableName, t.Key, t.Value);
            }
          }
        } catch (err: any) {
          // Table already exists — idempotent (replay safety)
          if (err?.name !== 'ResourceInUseException') throw err;
        }
        return { type: 'create-table' };
      }

      case 'delete-table': {
        try {
          this.store.deleteTable(command.tableName);
        } catch (err: any) {
          // Table not found — idempotent (replay safety)
          if (err?.name !== 'ResourceNotFoundException') throw err;
        }
        return { type: 'delete-table' };
      }

      case 'set-ttl-attribute': {
        try {
          this.store.setTtlAttribute(command.tableName, command.attributeName);
        } catch (err: any) {
          // Table not found — idempotent (replay safety).
          if (err?.name !== 'ResourceNotFoundException') throw err;
        }
        return { type: 'set-ttl-attribute' };
      }

      // ─── Global Tables admin commands (Raft-coordinated) ──────────────
      // All three are idempotent: re-applying after restart/snapshot
      // restore must reach the same state.

      case 'register-global-table': {
        if (this.globalTablesRegistry) {
          try {
            // createGlobalTable is async only because it used to await
            // replicator startup; the new ItemStore-unified registry is
            // sync but keeps the Promise interface for compat. Awaiting
            // here would block applyCommand; the registry's update is
            // effectively synchronous, so fire-and-forget is safe.
            void this.globalTablesRegistry.createGlobalTable({
              globalTableName: command.globalTableName,
              replicationGroup: command.replicationGroup,
              localRegionId: command.localRegionId,
            }).catch((err) => {
              // Idempotent: a re-apply after replay sees ResourceInUse.
              if (err?.name !== 'ResourceInUseException') throw err;
            });
          } catch (err: any) {
            if (err?.name !== 'ResourceInUseException') throw err;
          }
        }
        return { type: 'register-global-table' };
      }

      case 'add-global-table-replica': {
        if (this.globalTablesRegistry) {
          void this.globalTablesRegistry.addReplica({
            globalTableName: command.globalTableName,
            regionName: command.regionName,
            endpoint: command.endpoint,
          }).catch((err) => {
            if (err?.name !== 'ResourceInUseException' && err?.name !== 'ResourceNotFoundException') throw err;
          });
        }
        return { type: 'add-global-table-replica' };
      }

      case 'remove-global-table-replica': {
        if (this.globalTablesRegistry) {
          void this.globalTablesRegistry.removeReplica({
            globalTableName: command.globalTableName,
            regionName: command.regionName,
          }).catch((err) => {
            if (err?.name !== 'ResourceNotFoundException') throw err;
          });
        }
        return { type: 'remove-global-table-replica' };
      }

      // ─── Backups + PITR admin commands (Raft-coordinated) ────────────────
      // All three are idempotent: re-applying after restart/snapshot restore
      // must reach the same state. No snapshot I/O — leader pre-computed
      // everything and embedded it in the payload before proposing.

      case 'create-backup': {
        if (this.backupsRegistry) {
          this.backupsRegistry.recordBackup({
            backupId: command.backupId,
            backupArn: command.backupArn,
            backupName: command.backupName,
            tableName: command.tableName,
            creationDateTime: command.creationDateTime,
            backupSizeBytes: command.backupSizeBytes,
            itemCount: command.itemCount,
            status: command.status,
            backupType: command.backupType,
            snapshotId: command.snapshotId,
          });
        }
        return { type: 'create-backup' };
      }

      case 'delete-backup': {
        if (this.backupsRegistry) {
          this.backupsRegistry.recordBackupDeletion(command.backupArn);
        }
        return { type: 'delete-backup' };
      }

      case 'set-pitr': {
        if (this.backupsRegistry) {
          this.backupsRegistry.recordPitrChange(command.tableName, command.enabled);
        }
        return { type: 'set-pitr' };
      }

      // ─── UpdateTable schema-mutation commands (Raft-coordinated) ────────
      // Apply each sub-field independently so partial updates are safe. The
      // leader pre-validated the payload and computed the delta; we just apply.
      // All branches are idempotent on replay (setting the same value twice is
      // a no-op at the ItemStore level).

      case 'update-table': {
        try {
          if (command.addGSI) {
            const gsi: GSISchema = {
              indexName: command.addGSI.indexName,
              hashKey: command.addGSI.hashKey,
              sortKey: command.addGSI.sortKey,
              projection: typeof command.addGSI.projection === 'string'
                ? { type: command.addGSI.projection ?? 'ALL' }
                : command.addGSI.projection
                  ? { type: 'INCLUDE', nonKeyAttributes: (command.addGSI.projection as { INCLUDE: string[] }).INCLUDE }
                  : { type: 'ALL' },
            };
            this.store.addGSI(command.tableName, gsi);
          }
          if (command.deleteGSI) {
            this.store.removeGSI(command.tableName, command.deleteGSI);
          }
          if (command.billingMode !== undefined || command.provisionedThroughput !== undefined) {
            this.store.updateBillingMode(command.tableName, command.billingMode, command.provisionedThroughput);
          }
          if (command.streamEnabled === true) {
            this.store.enableStream(command.tableName, command.streamViewType);
          } else if (command.streamEnabled === false) {
            this.store.disableStream(command.tableName);
          }
          if (typeof command.deletionProtectionEnabled === 'boolean') {
            this.store.setDeletionProtection(command.tableName, command.deletionProtectionEnabled);
          }
          if (command.tableClass !== undefined) {
            this.store.setTableClass(command.tableName, command.tableClass);
          }
          if (command.sseSpecification !== undefined) {
            this.store.setSSEDescription(command.tableName, command.sseSpecification);
          }
        } catch (err: any) {
          // Table not found on replay (e.g., delete-table proposed before apply
          // ordering was guaranteed). Idempotent: skip silently.
          if (err?.name !== 'ResourceNotFoundException') throw err;
        }
        return { type: 'update-table' };
      }

      case 'update-item': {
        // Deterministic apply: every node runs the same update expression against
        // its local (Raft-converged) state. Expression evaluation involves no
        // clock reads or random — convergence is guaranteed.
        //
        // IMPORTANT: applyCommand must NOT throw — the Raft engine's applyCommitted
        // loop has no catch around the apply call; an uncaught exception becomes an
        // unhandled rejection that corrupts the apply loop. Instead we capture any
        // ConditionalCheckFailedException in the result and re-throw it in
        // DistributedRaftNode.updateItem() after the propose() resolves.
        //
        // The fast-fail check in proposeWrite only saves a log entry. This is
        // the check that decides: a write can be applied between the two.
        try {
          const output = updateItem(this.store, {
            tableName: command.tableName,
            key: command.key,
            updateExpression: command.updateExpression,
            conditionExpression: command.conditionExpression,
            returnValues: command.returnValues,
            returnValuesOnConditionCheckFailure: command.returnValuesOnConditionCheckFailure,
            expressionAttributeNames: command.expressionAttributeNames,
            expressionAttributeValues: command.expressionAttributeValues as Record<string, Item[string]> | undefined,
          });
          return { type: 'update-item', output };
        } catch (err: any) {
          // IMPORTANT: applyCommand must never throw. Capture ALL errors so the
          // Raft apply loop stays healthy. The leader re-throws after propose()
          // resolves; followers discard the error (no pending proposal).
          return { type: 'update-item', output: {}, error: err instanceof ConditionalCheckFailedException ? err : err };
        }
      }

      case 'transact-write': {
        // Atomic apply: Phase 1 evaluates all conditions; Phase 2 applies all
        // writes. If any condition fails, TransactionCanceledException is thrown
        // and propagated back through the propose Promise — no partial writes.
        // Every replica applies identically (or throws at the same point).
        //
        // IMPORTANT: applyCommand must NOT throw — same reason as update-item.
        // Capture TransactionCanceledException in the result and re-throw in
        // DistributedRaftNode.transactWrite() after propose() resolves.
        try {
          // A client that lost the response sends the transaction again, as a
          // new log entry. The token record is part of this state machine (and
          // its snapshot), so every replica skips the same entries. A cancelled
          // transaction is not recorded: a retry evaluates it again.
          const { clientRequestToken: token, proposedAt } = command;
          const remember = token !== undefined && proposedAt !== undefined;
          const hash = remember ? hashTransactItems(command.items) : '';
          if (remember && this.isRepeatedTransaction(token, hash, proposedAt)) {
            return { type: 'transact-write' };
          }
          // Do NOT pass the token on: transactWriteItems keeps tokens in a
          // process-wide cache, which replicas in one process would share.
          transactWriteItems(this.store, { transactItems: command.items });
          if (remember) this.rememberTransaction(token, hash, proposedAt);
          return { type: 'transact-write' };
        } catch (err: any) {
          // IMPORTANT: applyCommand must never throw. Capture ALL errors as a
          // result so the Raft apply loop stays healthy. The leader re-throws the
          // error after propose() resolves; followers discard it (no pending proposal).
          if (err instanceof TransactionCanceledException || err instanceof ConditionalCheckFailedException) {
            return { type: 'transact-write', error: err };
          }
          // For non-DDB errors (ValidationException, etc.), wrap in a generic
          // cancellation so the leader can surface a 500 and followers don't crash.
          return { type: 'transact-write', error: err };
        }
      }

      case 'tag-resource': {
        try {
          for (const { key, value } of command.tags) {
            this.store.addTag(command.tableName, key, value);
          }
        } catch (err: any) {
          if (err?.name !== 'ResourceNotFoundException') throw err;
        }
        return { type: 'tag-resource' };
      }

      case 'untag-resource': {
        try {
          for (const key of command.tagKeys) {
            this.store.removeTag(command.tableName, key);
          }
        } catch (err: any) {
          if (err?.name !== 'ResourceNotFoundException') throw err;
        }
        return { type: 'untag-resource' };
      }

      default:
        throw new Error(`Unknown DynamoCommand type: ${(command as any).type}`);
    }
  }

  /**
   * Stream the snapshot as a sequence of chunks. Each table is emitted as its
   * own chunk so callers can pipe them to disk or socket without buffering the
   * whole dataset. Order is deterministic (sorted by table name).
   */
  *exportSnapshotChunks(): Generator<SnapshotChunk, void, void> {
    const tableNames = [...this.store.listTables()].sort();
    yield { kind: 'header', version: SNAPSHOT_FORMAT_VERSION, tableCount: tableNames.length };
    for (const tableName of tableNames) {
      yield { kind: 'table', table: this.snapshotTable(tableName) };
    }
    yield { kind: 'streams', streams: this.snapshotStreams() };
    if (this.transactTokens.size > 0) {
      yield { kind: 'transact-tokens', tokens: [...this.transactTokens] };
    }
    yield { kind: 'footer' };
  }

  /**
   * Export the full store state as a single in-memory snapshot envelope.
   *
   * For very large stores prefer {@link exportSnapshotChunks} which yields
   * one table at a time. This method is required by RaftStateMachineBase and
   * is what distributed-core's snapshot manager calls today; it builds the
   * envelope by collecting chunks so the two paths stay in lock-step.
   */
  protected exportUserState(): DynamoSnapshotState {
    return assembleSnapshotFromChunks(this.exportSnapshotChunks());
  }

  /**
   * Import state from a snapshot, replacing all local data. Accepts both v1
   * (schemas + items only) and v2 (full state with streams) envelopes for
   * backward-compatible rolling upgrades.
   */
  protected importUserState(state: unknown): void {
    const snap = state as DynamoSnapshotState | null | undefined;
    if (!snap || !Array.isArray(snap.tables)) return;

    this.transactTokens = new Map(snap.transactTokens ?? []);
    this.newestTokenAt = Math.max(0, ...[...this.transactTokens.values()].slice(-1).map(t => t.at));

    // Clear existing tables (and stream state — recreated below)
    for (const tableName of [...this.store.listTables()]) {
      this.store.deleteTable(tableName);
    }

    // Recreate tables. createTable with streamEnabled re-enables the stream
    // on this.store.streams; we then overlay the captured cursor + records.
    for (const tableData of snap.tables) {
      this.recreateTable(tableData);
    }

    // Recreating tables above re-enables streams and may have appended
    // spurious change-feed records via putItem. Always overlay the captured
    // streams state so snapshot+restore is deterministic.
    //
    // For v1 snapshots (no `streams` field), reset to a clean baseline: the
    // cluster either didn't have stream consumers at snapshot time, or it was
    // taken before v2 captured this state. Either way, swallowing the
    // restore-time INSERT records is the right call — they aren't real
    // application events.
    const streamsState: SnapshotStreamsState = snap.streams ?? {
      seqCounter: 0,
      streams: this.collectFreshStreams(snap.tables),
      changeFeeds: [],
    };
    this.store.streams.loadSnapshot(streamsState);
  }

  /**
   * Collect Stream metadata for any tables that have streams enabled. Used
   * when importing a v1 snapshot so we keep the streams registered (matching
   * pre-snapshot behavior) but with empty change feeds and a zero cursor.
   */
  private collectFreshStreams(tables: SnapshotTable[]): Stream[] {
    const out: Stream[] = [];
    for (const t of tables) {
      if (!t.schema.streamEnabled) continue;
      // After recreate, streams.enableStream was called by createTable.
      const arn = this.store.streams.getStreamArn(t.schema.tableName);
      if (!arn) continue;
      const all = Array.from(this.store.streams.iterateStreams());
      const stream = all.find(s => s.streamArn === arn);
      if (stream) out.push({ ...stream });
    }
    return out;
  }

  // ─── Internal: snapshot helpers ─────────────────────────────────────────

  private snapshotTable(tableName: string): SnapshotTable {
    const schema = this.store.getSchema(tableName);
    // Build items list with deterministic ordering by extracted key string
    const rawItems = this.store.scan(tableName).map(item => ({
      key: JSON.stringify(this.extractKeyForOrder(schema, item)),
      item,
    }));
    rawItems.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    return { schema, items: rawItems };
  }

  private extractKeyForOrder(schema: TableSchema, item: Item): unknown[] {
    const parts: unknown[] = [item[schema.hashKey.name]];
    if (schema.sortKey) parts.push(item[schema.sortKey.name]);
    return parts;
  }

  private snapshotStreams(): SnapshotStreamsState {
    const streams: Stream[] = [];
    for (const s of this.store.streams.iterateStreams()) {
      streams.push({ ...s });
    }
    const changeFeeds: SnapshotStreamsState['changeFeeds'] = [];
    for (const tableName of this.store.listTables()) {
      const entries: ChangeFeedEntry[] = [];
      for (const e of this.store.streams.iterateChangeFeed(tableName)) {
        entries.push({ ...e });
      }
      if (entries.length > 0) {
        changeFeeds.push({ tableName, entries });
      }
    }
    return {
      seqCounter: this.store.streams.getSeqCounter(),
      streams,
      changeFeeds,
    };
  }

  private recreateTable(tableData: SnapshotTable): void {
    const schema = tableData.schema;
    // Preserve absence of gsis/lsis (undefined vs []) — createTable behaves
    // differently and the schema round-trip must be byte-equal.
    const gsis = schema.gsis?.map(g => ({
      indexName: g.indexName,
      hashKey: g.hashKey,
      sortKey: g.sortKey,
      projection: g.projection.type === 'INCLUDE'
        ? { INCLUDE: g.projection.nonKeyAttributes ?? [] } as const
        : g.projection.type as 'ALL' | 'KEYS_ONLY',
    }));
    const lsis = schema.lsis?.map(l => ({
      indexName: l.indexName,
      sortKey: l.sortKey,
      projection: l.projection.type === 'INCLUDE'
        ? { INCLUDE: l.projection.nonKeyAttributes ?? [] } as const
        : l.projection.type as 'ALL' | 'KEYS_ONLY',
    }));

    this.store.createTable({
      tableName: schema.tableName,
      tableId: schema.tableId,
      hashKey: schema.hashKey,
      sortKey: schema.sortKey,
      gsis: gsis?.map(g => ({
        indexName: g.indexName,
        hashKey: g.hashKey,
        sortKey: g.sortKey,
        projection: typeof g.projection === 'string'
          ? { type: g.projection as 'ALL' | 'KEYS_ONLY', nonKeyAttributes: undefined }
          : { type: 'INCLUDE' as const, nonKeyAttributes: (g.projection as any).INCLUDE },
      })),
      lsis: lsis?.map(l => ({
        indexName: l.indexName,
        sortKey: l.sortKey,
        projection: typeof l.projection === 'string'
          ? { type: l.projection as 'ALL' | 'KEYS_ONLY', nonKeyAttributes: undefined }
          : { type: 'INCLUDE' as const, nonKeyAttributes: (l.projection as any).INCLUDE },
      })),
      ttlAttribute: schema.ttlAttribute,
      streamEnabled: schema.streamEnabled,
      streamViewType: schema.streamViewType,
      billingMode: schema.billingMode,
      provisionedThroughput: schema.provisionedThroughput,
      createdAt: schema.createdAt,
    });

    // Re-insert items directly so GSIs are deterministically rebuilt.
    for (const { item } of tableData.items) {
      this.store.restore(schema.tableName, item);
    }
  }
}
