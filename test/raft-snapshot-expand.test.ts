/**
 * Phase 8 / roadmap item 12: Raft snapshots include full item data, not just
 * schemas. These tests verify:
 *   1. A snapshot taken from a populated state machine restores byte-equivalent
 *      state on a fresh node (tables, items, GSIs, TTL, streams).
 *   2. The streaming chunk export reassembles to the same envelope as the
 *      single-shot export.
 *   3. Backward compatibility: a v1 (legacy, no streams field) snapshot loads
 *      cleanly into a v2 reader.
 *   4. Property test: random sequences of put/delete/create-table operations
 *      survive snapshot+restore round-trips with byte-equal stores.
 */

import { describe, it, expect } from 'vitest';
import {
  DynamoStateMachine,
  SNAPSHOT_FORMAT_VERSION,
  assembleSnapshotFromChunks,
  type DynamoCommand,
  type DynamoSnapshotState,
  type SnapshotChunk,
} from '../src/cluster/raft/DynamoStateMachine';
import { ItemStore } from '../src/store/ItemStore';
import type { Item } from '../src/types';

function makeMachine(members: string[] = ['n0']): DynamoStateMachine {
  return new DynamoStateMachine({ members });
}

/**
 * Apply a command via the public Raft `apply()` plumbing — that's how
 * production traffic reaches the state machine, so it's what the snapshot
 * tests should exercise.
 */
function apply(sm: DynamoStateMachine, cmd: DynamoCommand, index = 1, term = 1) {
  return sm.apply({
    index,
    term,
    timestamp: Date.now(),
    command: cmd,
  } as any);
}

/** Compare two stores by full-table scan; throws on mismatch. */
function expectStoresEqual(a: ItemStore, b: ItemStore) {
  const tablesA = [...a.listTables()].sort();
  const tablesB = [...b.listTables()].sort();
  expect(tablesB).toEqual(tablesA);
  for (const t of tablesA) {
    expect(b.getSchema(t)).toEqual(a.getSchema(t));
    const itemsA = a.scan(t).map(i => JSON.stringify(sortKeys(i))).sort();
    const itemsB = b.scan(t).map(i => JSON.stringify(sortKeys(i))).sort();
    expect(itemsB).toEqual(itemsA);
  }
}

function sortKeys(item: Item): Record<string, unknown> {
  const sorted: Record<string, unknown> = {};
  for (const k of Object.keys(item).sort()) sorted[k] = item[k];
  return sorted;
}

describe('Raft snapshot — full item data (Phase 8 roadmap item 12)', () => {
  describe('round-trip with populated state', () => {
    it('captures items, GSIs, TTL, streams across restore', () => {
      const src = makeMachine();

      // Two tables: one streamed with TTL + GSI, one plain.
      apply(src, {
        type: 'create-table',
        input: {
          tableName: 'orders',
          hashKey: { name: 'orderId', type: 'S' },
          sortKey: { name: 'sk', type: 'S' },
          ttlAttribute: 'expiresAt',
          streamEnabled: true,
          streamViewType: 'NEW_AND_OLD_IMAGES',
          gsis: [
            {
              indexName: 'by-customer',
              hashKey: { name: 'customerId', type: 'S' },
              sortKey: { name: 'orderDate', type: 'S' },
              projection: 'ALL',
            },
          ],
        },
      }, 1);
      apply(src, {
        type: 'create-table',
        input: {
          tableName: 'plain',
          hashKey: { name: 'id', type: 'S' },
        },
      }, 2);

      for (let i = 0; i < 50; i++) {
        apply(src, {
          type: 'put',
          tableName: 'orders',
          item: {
            orderId: { S: `o-${i}` },
            sk: { S: 'meta' },
            customerId: { S: `c-${i % 10}` },
            orderDate: { S: `2025-05-${String((i % 30) + 1).padStart(2, '0')}` },
            expiresAt: { N: String(2_000_000_000 + i) },
            payload: { S: `body-${i}` },
          },
        }, 3 + i);
      }
      for (let i = 0; i < 20; i++) {
        apply(src, {
          type: 'put',
          tableName: 'plain',
          item: { id: { S: `p-${i}` }, val: { N: String(i) } },
        }, 100 + i);
      }
      // Delete a couple to make sure tombstones don't leak.
      apply(src, { type: 'delete', tableName: 'orders', key: { orderId: { S: 'o-7' }, sk: { S: 'meta' } } }, 200);
      apply(src, { type: 'delete', tableName: 'plain', key: { id: { S: 'p-3' } } }, 201);

      // Take snapshot via the public Raft envelope.
      const snap = src.exportRaftSnapshot();
      expect((snap.state as DynamoSnapshotState).version).toBe(SNAPSHOT_FORMAT_VERSION);

      // Fresh machine, restore.
      const dst = makeMachine();
      dst.importSnapshot(snap);

      // Schemas + items match exactly.
      expectStoresEqual(src.getStore(), dst.getStore());

      // GSI query matches on both stores (rebuilt deterministically).
      const srcGSI = src.getStore().queryGSI('orders', 'by-customer', { S: 'c-1' });
      const dstGSI = dst.getStore().queryGSI('orders', 'by-customer', { S: 'c-1' });
      expect(dstGSI).toEqual(srcGSI);

      // TTL attribute survives.
      expect(dst.getStore().getSchema('orders').ttlAttribute).toBe('expiresAt');

      // Stream cursor + ARN survive — and no spurious INSERT events leaked
      // from the rebuild (count must equal source).
      const srcArn = src.getStore().streams.getStreamArn('orders')!;
      const dstArn = dst.getStore().streams.getStreamArn('orders')!;
      expect(dstArn).toBe(srcArn);
      const srcSeq = src.getStore().streams.getSeqCounter();
      const dstSeq = dst.getStore().streams.getSeqCounter();
      expect(dstSeq).toBe(srcSeq);
    });
  });

  describe('chunked streaming export', () => {
    it('assembles to the same envelope as exportUserState', () => {
      const sm = makeMachine();
      apply(sm, {
        type: 'create-table',
        input: { tableName: 'a', hashKey: { name: 'pk', type: 'S' } },
      }, 1);
      apply(sm, {
        type: 'create-table',
        input: { tableName: 'b', hashKey: { name: 'pk', type: 'S' } },
      }, 2);
      for (let i = 0; i < 10; i++) {
        apply(sm, { type: 'put', tableName: 'a', item: { pk: { S: `a-${i}` } } }, 3 + i);
        apply(sm, { type: 'put', tableName: 'b', item: { pk: { S: `b-${i}` } } }, 13 + i);
      }

      const chunks: SnapshotChunk[] = [...sm.exportSnapshotChunks()];
      // header + 2 tables + streams + footer = 5
      expect(chunks.length).toBe(5);
      expect(chunks[0]).toMatchObject({ kind: 'header', version: SNAPSHOT_FORMAT_VERSION, tableCount: 2 });
      expect(chunks[chunks.length - 1]).toMatchObject({ kind: 'footer' });

      const assembled = assembleSnapshotFromChunks(chunks);
      const direct = sm.exportSnapshot() as DynamoSnapshotState;
      // Same JSON (deterministic ordering — we sort tables by name + items by key).
      expect(JSON.stringify(assembled)).toBe(JSON.stringify(direct));
    });
  });

  describe('format version compatibility', () => {
    it('reads a v1 (legacy) snapshot envelope without streams field', () => {
      const sm = makeMachine();
      // A v1 snapshot — tables only, no `version` and no `streams` block.
      const v1State: DynamoSnapshotState = {
        tables: [
          {
            schema: {
              tableName: 't',
              hashKey: { name: 'pk', type: 'S' },
            },
            items: [
              { key: '["a"]', item: { pk: { S: 'a' }, n: { N: '1' } } },
              { key: '["b"]', item: { pk: { S: 'b' }, n: { N: '2' } } },
            ],
          },
        ],
      };

      sm.importSnapshot({
        lastIncludedIndex: 5,
        lastIncludedTerm: 1,
        clusterConfig: { members: ['n0'] },
        sessions: {},
        state: v1State,
      } as any);

      expect(sm.getStore().listTables()).toEqual(['t']);
      expect(sm.getStore().scan('t')).toHaveLength(2);
      expect(sm.getStore().streams.getSeqCounter()).toBe(0);
    });

    it('writer always emits v2', () => {
      const sm = makeMachine();
      apply(sm, {
        type: 'create-table',
        input: { tableName: 'x', hashKey: { name: 'pk', type: 'S' } },
      }, 1);
      const snap = sm.exportSnapshot() as DynamoSnapshotState;
      expect(snap.version).toBe(SNAPSHOT_FORMAT_VERSION);
      expect(snap.streams).toBeDefined();
    });
  });

  describe('property test: random ops survive snapshot/restore', () => {
    function rng(seed: number): () => number {
      // Mulberry32 — small, deterministic.
      let s = seed >>> 0;
      return () => {
        s = (s + 0x6D2B79F5) | 0;
        let t = s;
        t = Math.imul(t ^ (t >>> 15), t | 1);
        t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
      };
    }

    it('30 random schedules each round-trip to identical state', () => {
      for (let trial = 0; trial < 30; trial++) {
        const rand = rng(0xCAFE0000 + trial);

        const src = makeMachine();
        // Two tables, one with sort key + GSI.
        apply(src, {
          type: 'create-table',
          input: {
            tableName: 't1',
            hashKey: { name: 'pk', type: 'S' },
            sortKey: { name: 'sk', type: 'S' },
            gsis: [{
              indexName: 'g',
              hashKey: { name: 'gpk', type: 'S' },
              projection: 'ALL',
            }],
          },
        }, 1);
        apply(src, {
          type: 'create-table',
          input: { tableName: 't2', hashKey: { name: 'id', type: 'S' } },
        }, 2);

        let logIndex = 3;
        const opCount = 20 + Math.floor(rand() * 50);
        for (let k = 0; k < opCount; k++) {
          const op = rand();
          if (op < 0.7) {
            // put
            const useT1 = rand() < 0.5;
            if (useT1) {
              const pk = `p${Math.floor(rand() * 5)}`;
              const sk = `s${Math.floor(rand() * 5)}`;
              apply(src, {
                type: 'put',
                tableName: 't1',
                item: {
                  pk: { S: pk },
                  sk: { S: sk },
                  gpk: { S: `g${Math.floor(rand() * 3)}` },
                  v: { N: String(Math.floor(rand() * 1000)) },
                },
              }, logIndex++);
            } else {
              apply(src, {
                type: 'put',
                tableName: 't2',
                item: {
                  id: { S: `i${Math.floor(rand() * 8)}` },
                  v: { S: `val-${Math.floor(rand() * 100)}` },
                },
              }, logIndex++);
            }
          } else {
            // delete
            const useT1 = rand() < 0.5;
            if (useT1) {
              apply(src, {
                type: 'delete',
                tableName: 't1',
                key: {
                  pk: { S: `p${Math.floor(rand() * 5)}` },
                  sk: { S: `s${Math.floor(rand() * 5)}` },
                },
              }, logIndex++);
            } else {
              apply(src, {
                type: 'delete',
                tableName: 't2',
                key: { id: { S: `i${Math.floor(rand() * 8)}` } },
              }, logIndex++);
            }
          }
        }

        const snap = src.exportRaftSnapshot();
        const dst = makeMachine();
        dst.importSnapshot(snap);

        expectStoresEqual(src.getStore(), dst.getStore());

        // Idempotency: re-importing the same snapshot must be a no-op.
        dst.importSnapshot(snap);
        expectStoresEqual(src.getStore(), dst.getStore());
      }
    });
  });

  describe('snapshot-then-tail-of-WAL bootstrap simulation', () => {
    it('fresh node restores from snapshot then applies more commands', () => {
      const src = makeMachine();
      apply(src, {
        type: 'create-table',
        input: { tableName: 'log', hashKey: { name: 'pk', type: 'S' } },
      }, 1);
      for (let i = 0; i < 20; i++) {
        apply(src, {
          type: 'put',
          tableName: 'log',
          item: { pk: { S: `pre-${i}` }, v: { N: String(i) } },
        }, 2 + i);
      }
      const snap = src.exportRaftSnapshot();

      // Simulate WAL tail after snapshot.
      const tail: Array<{ index: number; cmd: DynamoCommand }> = [];
      for (let i = 0; i < 10; i++) {
        const cmd: DynamoCommand = {
          type: 'put',
          tableName: 'log',
          item: { pk: { S: `tail-${i}` }, v: { N: String(100 + i) } },
        };
        apply(src, cmd, 100 + i);
        tail.push({ index: 100 + i, cmd });
      }

      // Fresh node bootstraps from snapshot then replays tail.
      const dst = makeMachine();
      dst.importSnapshot(snap);
      for (const { index, cmd } of tail) apply(dst, cmd, index);

      expectStoresEqual(src.getStore(), dst.getStore());
    });
  });
});
