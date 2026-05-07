/**
 * Tests for RaftIntegration (Stream A — strong consistency path).
 *
 * Tests the DynamoRaftStateMachine apply logic and RaftReplicationLayer
 * configuration. Full multi-node Raft tests are in distributed-raft.test.ts;
 * these tests focus on the integration layer's correctness.
 */

import { describe, it, expect } from 'vitest';
import {
  DynamoRaftStateMachine,
  RaftReplicationLayer,
} from '../src/cluster/RaftIntegration';
import type { RaftDynamoCommand, RaftDynamoResult } from '../src/cluster/RaftIntegration';
import type { RaftClusterConfig, RaftLogEntry } from 'distributed-core';

// ─── DynamoRaftStateMachine Tests ────────────────────────────────────────────

describe('DynamoRaftStateMachine', () => {
  function createStateMachine(): DynamoRaftStateMachine {
    const config: RaftClusterConfig = { members: ['node-0', 'node-1', 'node-2'] };
    return new DynamoRaftStateMachine(config);
  }

  function buildEntry(command: RaftDynamoCommand, index: number): RaftLogEntry<any> {
    return { index, term: 1, command };
  }

  describe('applyCommand — put', () => {
    it('should apply a put command and return previous item (undefined for new)', () => {
      const sm = createStateMachine();
      // First, create the table
      sm.apply(buildEntry({ type: 'create-table', input: { tableName: 'test', hashKey: { name: 'pk', type: 'S' } } }, 1));

      // Apply a put
      const result = sm.apply(buildEntry({
        type: 'put',
        tableName: 'test',
        item: { pk: { S: 'key1' }, value: { S: 'hello' } },
      }, 2)) as RaftDynamoResult;

      expect(result).toBeDefined();
      expect(result!.type).toBe('put');
      expect((result as any).previousItem).toBeUndefined();
    });

    it('should return previous item on overwrite', () => {
      const sm = createStateMachine();
      sm.apply(buildEntry({ type: 'create-table', input: { tableName: 'test', hashKey: { name: 'pk', type: 'S' } } }, 1));

      // First put
      sm.apply(buildEntry({
        type: 'put',
        tableName: 'test',
        item: { pk: { S: 'key1' }, value: { S: 'v1' } },
      }, 2));

      // Overwrite
      const result = sm.apply(buildEntry({
        type: 'put',
        tableName: 'test',
        item: { pk: { S: 'key1' }, value: { S: 'v2' } },
      }, 3)) as RaftDynamoResult;

      expect(result!.type).toBe('put');
      expect((result as any).previousItem).toBeDefined();
      expect((result as any).previousItem.value).toEqual({ S: 'v1' });
    });
  });

  describe('applyCommand — delete', () => {
    it('should delete an existing item and return it', () => {
      const sm = createStateMachine();
      sm.apply(buildEntry({ type: 'create-table', input: { tableName: 'test', hashKey: { name: 'pk', type: 'S' } } }, 1));
      sm.apply(buildEntry({
        type: 'put',
        tableName: 'test',
        item: { pk: { S: 'key1' }, value: { S: 'v1' } },
      }, 2));

      const result = sm.apply(buildEntry({
        type: 'delete',
        tableName: 'test',
        key: { pk: { S: 'key1' } },
      }, 3)) as RaftDynamoResult;

      expect(result!.type).toBe('delete');
      expect((result as any).previousItem).toBeDefined();
      expect((result as any).previousItem.value).toEqual({ S: 'v1' });
    });

    it('should return undefined previous item for missing key', () => {
      const sm = createStateMachine();
      sm.apply(buildEntry({ type: 'create-table', input: { tableName: 'test', hashKey: { name: 'pk', type: 'S' } } }, 1));

      const result = sm.apply(buildEntry({
        type: 'delete',
        tableName: 'test',
        key: { pk: { S: 'nonexistent' } },
      }, 2)) as RaftDynamoResult;

      expect(result!.type).toBe('delete');
      expect((result as any).previousItem).toBeUndefined();
    });
  });

  describe('applyCommand — create-table', () => {
    it('should create a table successfully', () => {
      const sm = createStateMachine();
      const result = sm.apply(buildEntry({
        type: 'create-table',
        input: { tableName: 'new-table', hashKey: { name: 'id', type: 'S' } },
      }, 1)) as RaftDynamoResult;

      expect(result!.type).toBe('create-table');
    });

    it('should be idempotent (no error on duplicate create)', () => {
      const sm = createStateMachine();
      sm.apply(buildEntry({
        type: 'create-table',
        input: { tableName: 'dup', hashKey: { name: 'id', type: 'S' } },
      }, 1));

      // Second create should not throw (idempotent for replay safety)
      const result = sm.apply(buildEntry({
        type: 'create-table',
        input: { tableName: 'dup', hashKey: { name: 'id', type: 'S' } },
      }, 2)) as RaftDynamoResult;

      expect(result!.type).toBe('create-table');
    });
  });

  describe('applyCommand — delete-table', () => {
    it('should delete an existing table', () => {
      const sm = createStateMachine();
      sm.apply(buildEntry({
        type: 'create-table',
        input: { tableName: 'to-delete', hashKey: { name: 'id', type: 'S' } },
      }, 1));

      const result = sm.apply(buildEntry({
        type: 'delete-table',
        tableName: 'to-delete',
      }, 2)) as RaftDynamoResult;

      expect(result!.type).toBe('delete-table');
    });

    it('should be idempotent (no error on delete of non-existent table)', () => {
      const sm = createStateMachine();
      const result = sm.apply(buildEntry({
        type: 'delete-table',
        tableName: 'nonexistent',
      }, 1)) as RaftDynamoResult;

      expect(result!.type).toBe('delete-table');
    });
  });

  describe('snapshot export/import', () => {
    it('should export and import user state correctly', () => {
      const sm = createStateMachine();
      sm.apply(buildEntry({
        type: 'create-table',
        input: { tableName: 'snap-test', hashKey: { name: 'pk', type: 'S' } },
      }, 1));
      sm.apply(buildEntry({
        type: 'put',
        tableName: 'snap-test',
        item: { pk: { S: 'k1' }, data: { S: 'snapshot-data' } },
      }, 2));

      const exported = sm.exportSnapshot();
      expect(exported).toBeDefined();

      // Create a new state machine and import
      const sm2 = createStateMachine();
      sm2.importSnapshot({
        lastIncludedIndex: 2,
        lastIncludedTerm: 1,
        state: exported,
        clusterConfig: { members: ['node-0', 'node-1', 'node-2'] },
        sessions: {},
      });

      // Verify data survived
      const store = sm2.getStore();
      const tables = Array.from((store as any).tables.keys());
      expect(tables).toContain('snap-test');
    });
  });

  describe('entity stubs', () => {
    it('should return null/empty for entity lookups', () => {
      const sm = createStateMachine();
      expect(sm.getEntity('foo')).toBeNull();
      expect(sm.getEntityHost('foo')).toBeNull();
      expect(sm.getAllKnownEntities()).toEqual([]);
      expect(sm.getLocalEntities()).toEqual([]);
      expect(sm.getEntitiesByNode('node-0')).toEqual([]);
      expect(sm.getEntitiesByPrefix('pre')).toEqual([]);
    });
  });

  describe('lastApplied tracking', () => {
    it('should track lastAppliedIndex and lastAppliedTerm', () => {
      const sm = createStateMachine();
      expect(sm.lastAppliedIndex).toBe(0);
      expect(sm.lastAppliedTerm).toBe(0);

      sm.apply(buildEntry({
        type: 'create-table',
        input: { tableName: 'tracking', hashKey: { name: 'id', type: 'S' } },
      }, 5));

      expect(sm.lastAppliedIndex).toBe(5);
      expect(sm.lastAppliedTerm).toBe(1);
    });
  });
});

// ─── RaftReplicationLayer Tests ─────────────────────────────────────────────

describe('RaftReplicationLayer', () => {
  it('should throw when operations are called before start()', async () => {
    const layer = new RaftReplicationLayer({
      nodeId: 'node-0',
      peers: ['node-1', 'node-2'],
      useInMemoryTransport: true,
    });

    await expect(
      layer.put('test-table', { pk: { S: 'key' } })
    ).rejects.toThrow('not started');

    await expect(
      layer.get('test-table', { pk: { S: 'key' } })
    ).rejects.toThrow('not started');

    await expect(
      layer.createTable({ tableName: 'test', hashKey: { name: 'pk', type: 'S' } })
    ).rejects.toThrow('not started');
  });

  it('should report follower role when not started', () => {
    const layer = new RaftReplicationLayer({
      nodeId: 'node-0',
      peers: ['node-1', 'node-2'],
    });

    expect(layer.isLeader()).toBe(false);
    expect(layer.getLeaderId()).toBeNull();
    expect(layer.getRole()).toBe('follower');
    expect(layer.getCurrentTerm()).toBe(0);
  });

  it('should throw when getting store before start()', () => {
    const layer = new RaftReplicationLayer({
      nodeId: 'node-0',
      peers: [],
    });

    expect(() => layer.getStore()).toThrow('not started');
  });

  it('should default to sensible configuration', () => {
    const layer = new RaftReplicationLayer({
      nodeId: 'test-node',
      peers: ['peer-1'],
    });
    // Just verify it doesn't throw on construction
    expect(layer).toBeDefined();
  });
});
