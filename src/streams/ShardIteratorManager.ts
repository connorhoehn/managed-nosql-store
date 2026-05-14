/**
 * Shard iterator issuance + verification.
 *
 * Tokens are stateless and signed — a token issued on node A is valid on
 * node B in the same cluster (because every node derives the same HMAC
 * secret from cluster identity). Pre-cluster this was an in-memory map
 * keyed by `iter-N` ids, which broke cross-node GetRecords.
 *
 * External API kept stable so callers (StreamManager) and tests don't
 * change:
 *   - `createIterator(...)` returns an opaque string
 *   - `getIterator(token)` returns a `ShardIterator` snapshot or undefined
 *   - `advanceIterator(token, count)` returns a new token with position+count
 *
 * `cleanup()` is preserved for back-compat but is a no-op (and returns 0)
 * since stateless tokens have nothing to evict. Memory is now O(1) per
 * issued iterator regardless of caller count.
 */
import * as crypto from 'crypto';
import { ValidationException } from '../errors';
import {
  encodeIteratorToken,
  decodeIteratorToken,
  IteratorPayload,
} from './SignedShardIterator';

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
  private readonly EXPIRY_MS = 15 * 60 * 1000; // 15 minutes
  /**
   * HMAC secret. Defaults to a process-random buffer (good enough for
   * standalone — tokens are only meaningful within one process). Cluster
   * callers replace it post-construct via `setSecret` with a
   * deterministic cluster-shared value so cross-node tokens validate.
   */
  private secret: Buffer = crypto.randomBytes(32);

  /**
   * Override the HMAC secret. Intended for clustered deployments — call
   * this once at startup with `deriveClusterIteratorSecret(clusterId)`.
   * Rotating the secret invalidates every outstanding iterator, which
   * is the right behavior: a key change is a trust break.
   */
  setSecret(secret: Buffer): void {
    this.secret = Buffer.from(secret);
  }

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
    const payload: IteratorPayload = {
      t: tableName,
      s: shardId,
      p: position,
      c: now,
      e: now + this.EXPIRY_MS,
    };
    return encodeIteratorToken(payload, this.secret);
  }

  getIterator(iteratorId: string): ShardIterator | undefined {
    const payload = decodeIteratorToken(iteratorId, this.secret);
    if (!payload) return undefined;
    return {
      id: iteratorId,
      shardId: payload.s,
      tableName: payload.t,
      position: payload.p,
      createdAt: payload.c,
      expiresAt: payload.e,
    };
  }

  advanceIterator(iteratorId: string, count: number): string | undefined {
    const payload = decodeIteratorToken(iteratorId, this.secret);
    if (!payload) return undefined;
    // Advance position; refresh expiry off the new issue time. This
    // matches the legacy in-memory behavior where each advance issued
    // a fresh 15-minute iterator.
    const now = Date.now();
    const next: IteratorPayload = {
      t: payload.t,
      s: payload.s,
      p: payload.p + count,
      c: now,
      e: now + this.EXPIRY_MS,
    };
    return encodeIteratorToken(next, this.secret);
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

  /**
   * No-op: stateless tokens have nothing to clean up. Kept for
   * back-compat with the legacy in-memory-map signature.
   */
  cleanup(): number {
    return 0;
  }
}
