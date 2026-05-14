import { ValidationException } from '../errors';

export type ShardIteratorType =
  | 'TRIM_HORIZON'   // Start from oldest available record
  | 'LATEST'         // Start from newest record (after current timestamp)
  | 'AT_SEQUENCE_NUMBER'     // Start at specific sequence number
  | 'AFTER_SEQUENCE_NUMBER'; // Start after specific sequence number

export interface ShardIterator {
  id: string;
  shardId: string;
  tableName: string;
  position: number; // Index into ChangeFeed entries
  createdAt: number; // Unix epoch ms
  expiresAt: number; // Unix epoch ms (15 minutes after creation per DDB spec)
}

export class ShardIteratorManager {
  private iterators = new Map<string, ShardIterator>();
  private nextId = 1;
  private readonly EXPIRY_MS = 15 * 60 * 1000; // 15 minutes

  createIterator(
    tableName: string,
    shardId: string,
    iteratorType: ShardIteratorType,
    sequenceNumber?: string,
    currentPosition: number = 0,
    maxPosition: number = 0
  ): string {
    let position: number;

    switch (iteratorType) {
      case 'TRIM_HORIZON':
        position = 0; // Start from oldest
        break;
      case 'LATEST':
        position = maxPosition; // Start from newest (after current records)
        break;
      case 'AT_SEQUENCE_NUMBER':
        if (!sequenceNumber) {
          throw new ValidationException('AT_SEQUENCE_NUMBER requires sequenceNumber');
        }
        position = this.sequenceToPosition(sequenceNumber);
        break;
      case 'AFTER_SEQUENCE_NUMBER':
        if (!sequenceNumber) {
          throw new ValidationException('AFTER_SEQUENCE_NUMBER requires sequenceNumber');
        }
        position = this.sequenceToPosition(sequenceNumber) + 1;
        break;
      default:
        throw new ValidationException(`Unknown iterator type: ${iteratorType}`);
    }

    const now = Date.now();
    const iterator: ShardIterator = {
      id: `iter-${this.nextId++}`,
      shardId,
      tableName,
      position,
      createdAt: now,
      expiresAt: now + this.EXPIRY_MS,
    };

    this.iterators.set(iterator.id, iterator);
    return iterator.id;
  }

  getIterator(iteratorId: string): ShardIterator | undefined {
    const iter = this.iterators.get(iteratorId);
    if (!iter) return undefined;

    // Check expiry
    if (Date.now() > iter.expiresAt) {
      this.iterators.delete(iteratorId);
      return undefined;
    }

    return iter;
  }

  advanceIterator(iteratorId: string, count: number): string | undefined {
    const iter = this.getIterator(iteratorId);
    if (!iter) return undefined;

    // Create new iterator at advanced position
    const now = Date.now();
    const newIter: ShardIterator = {
      id: `iter-${this.nextId++}`,
      shardId: iter.shardId,
      tableName: iter.tableName,
      position: iter.position + count,
      createdAt: now,
      expiresAt: now + this.EXPIRY_MS,
    };

    this.iterators.set(newIter.id, newIter);
    return newIter.id;
  }

  private sequenceToPosition(sequenceNumber: string): number {
    // Wire SequenceNumber is 1-indexed (stream-wide monotonic counter
    // assigned by StreamManager.addRecord). Internal feed cursors are
    // 0-indexed. Subtract 1 to map.
    //
    // Multi-shard caveat: when a stream has >1 shard, wire seqs are
    // assigned globally but feed cursors are per-shard. The 1:1
    // wire-seq→cursor mapping is only accurate in single-shard mode.
    // AT/AFTER_SEQUENCE_NUMBER iterators with multi-shard streams may
    // return imprecise positions; consumers that need exact resume
    // should use TRIM_HORIZON or AFTER on a previously-returned record's
    // SequenceNumber within the same shard (where positions still line
    // up because per-shard records are still in publish order).
    return Math.max(0, parseInt(sequenceNumber, 10) - 1);
  }

  // Cleanup expired iterators (optional maintenance)
  cleanup(): number {
    const now = Date.now();
    let removed = 0;
    for (const [id, iter] of this.iterators.entries()) {
      if (now > iter.expiresAt) {
        this.iterators.delete(id);
        removed++;
      }
    }
    return removed;
  }
}
