/**
 * Cross-Partition Transaction Coordinator — integration layer between
 * DynamoDB TransactWriteItems and distributed-core's Calvin-style
 * TransactionCoordinator.
 *
 * When a TransactWriteItems request spans multiple partitions (different
 * hash keys that map to different nodes), this coordinator ensures
 * deterministic application across all partitions via the Calvin protocol:
 *   1. A LocalSequencer assigns a global order to the transaction.
 *   2. Each operation is routed to its owning partition.
 *   3. The executor applies operations in deterministic order.
 *
 * For single-partition transactions, the coordinator is bypassed and the
 * local transactWriteItems function handles everything directly.
 */

import { TransactionCoordinator, LocalSequencer } from 'distributed-core/dist/cluster/transaction/index';
import type { TransactionExecutor } from 'distributed-core/dist/cluster/transaction/index';
import type { TransactionStepResult, PartitionId } from 'distributed-core/dist/cluster/transaction/types';
import { ItemStore } from '../store/ItemStore';
import { Item, Key } from '../types';
import { transactWriteItems, TransactWriteRequest } from '../operations/transact';

/**
 * A single operation within a cross-partition transaction.
 */
export interface TransactOp {
  /** The partition (table + hash key) this op targets. */
  partitionKey: string;
  /** The original TransactWriteRequest item. */
  request: TransactWriteRequest;
}

/**
 * Configuration for the CrossPartitionTransactionCoordinator.
 */
export interface CrossPartitionCoordinatorConfig {
  /**
   * Function to determine the partition ID for a given table + hash key.
   * Defaults to `tableName:hashKeyJSON` which creates a partition per unique hash key.
   */
  partitionResolver?: (tableName: string, keyOrItem: Item | Key) => PartitionId;
}

/**
 * Executor that applies transaction operations on the local store.
 * In a distributed deployment, this would route to partition-specific Raft groups.
 */
class LocalTransactionExecutor implements TransactionExecutor<TransactOp> {
  constructor(private store: ItemStore) {}

  async apply(partitionId: PartitionId, op: TransactOp, _txOrder: number): Promise<TransactionStepResult> {
    try {
      // Apply the single operation as part of the transaction.
      // In the Calvin model, each step is applied deterministically.
      transactWriteItems(this.store, { transactItems: [op.request] });
      return { partitionId, status: 'ok' };
    } catch (err) {
      return { partitionId, status: 'failed', error: err instanceof Error ? err : new Error(String(err)) };
    }
  }
}

/**
 * CrossPartitionTransactionCoordinator — wraps distributed-core's
 * TransactionCoordinator for use with DynamoDB TransactWriteItems.
 *
 * Usage:
 *   - Call `needsCrossPartition(transactItems)` to check if 2+ partitions are involved.
 *   - If true, call `execute(transactItems)` which uses the Calvin coordinator.
 *   - If false, fall through to the local `transactWriteItems`.
 */
export class CrossPartitionTransactionCoordinator {
  private coordinator: TransactionCoordinator<TransactOp>;
  private partitionResolver: (tableName: string, keyOrItem: Item | Key) => PartitionId;
  private txCounter = 0;

  constructor(store: ItemStore, config?: CrossPartitionCoordinatorConfig) {
    const sequencer = new LocalSequencer();
    const executor = new LocalTransactionExecutor(store);

    this.partitionResolver = config?.partitionResolver ?? defaultPartitionResolver;

    this.coordinator = new TransactionCoordinator<TransactOp>({
      sequencer,
      executor,
      partitionsFor: (tx) => {
        const partitions = new Set<PartitionId>();
        for (const op of tx.ops) {
          partitions.add(op.partitionKey);
        }
        return Array.from(partitions);
      },
      partitionForOp: (op) => op.partitionKey,
    });
  }

  /**
   * Determine whether a set of transact items spans multiple partitions.
   */
  needsCrossPartition(transactItems: TransactWriteRequest[]): boolean {
    const partitions = new Set<PartitionId>();
    for (const item of transactItems) {
      const { tableName, keyOrItem } = extractTableAndKey(item);
      partitions.add(this.partitionResolver(tableName, keyOrItem));
      if (partitions.size > 1) return true;
    }
    return false;
  }

  /**
   * Execute a cross-partition transaction using the Calvin coordinator.
   * Throws TransactionCanceledException if any step fails.
   */
  async execute(transactItems: TransactWriteRequest[]): Promise<void> {
    const ops: TransactOp[] = transactItems.map(item => {
      const { tableName, keyOrItem } = extractTableAndKey(item);
      return {
        partitionKey: this.partitionResolver(tableName, keyOrItem),
        request: item,
      };
    });

    const txId = `tx-${Date.now()}-${this.txCounter++}`;
    const result = await this.coordinator.submit({ id: txId, ops });

    if (result.status === 'aborted') {
      const firstError = result.steps.find(s => s.status === 'failed');
      const err = firstError?.error;
      if (err) throw err;
      throw new Error('Cross-partition transaction aborted');
    }
  }
}

/**
 * Default partition resolver: uses tableName + JSON-stringified hash key value.
 */
function defaultPartitionResolver(tableName: string, keyOrItem: Item | Key): PartitionId {
  // Use the first attribute value as a simple partition discriminant.
  // In production, this would use the table schema to extract the hash key.
  const firstKey = Object.keys(keyOrItem)[0];
  const firstVal = firstKey ? JSON.stringify(keyOrItem[firstKey]) : '__empty__';
  return `${tableName}:${firstVal}`;
}

/**
 * Extract table name and key/item from a TransactWriteRequest.
 */
function extractTableAndKey(req: TransactWriteRequest): { tableName: string; keyOrItem: Item | Key } {
  if ('Put' in req) return { tableName: req.Put.tableName, keyOrItem: req.Put.item };
  if ('Update' in req) return { tableName: req.Update.tableName, keyOrItem: req.Update.key };
  if ('Delete' in req) return { tableName: req.Delete.tableName, keyOrItem: req.Delete.key };
  if ('ConditionCheck' in req) return { tableName: req.ConditionCheck.tableName, keyOrItem: req.ConditionCheck.key };
  throw new Error('Invalid TransactWriteRequest');
}
