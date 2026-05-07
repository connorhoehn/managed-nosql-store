import { describe, it, expect, beforeEach } from 'vitest';
import { InProcessMetadataService } from '../src/metadata/InProcessMetadataService';
import type { TableMetadata, PartitionInfo, StorageNode } from '../src/metadata/MetadataService';
import type { TableSchema } from '../src/types';

describe('InProcessMetadataService', () => {
  let service: InProcessMetadataService;

  const testSchema: TableSchema = {
    tableName: 'users',
    hashKey: { name: 'userId', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  };

  const testMetadata: TableMetadata = {
    schema: testSchema,
    createdAt: Date.now(),
    status: 'ACTIVE',
    partitionCount: 1,
  };

  beforeEach(async () => {
    service = new InProcessMetadataService({
      nodeId: 'node-0',
      address: '127.0.0.1:8000',
    });
    await service.start();
  });

  describe('lifecycle', () => {
    it('starts and stops without errors', async () => {
      const svc = new InProcessMetadataService({
        nodeId: 'test-node',
        address: '127.0.0.1:9999',
      });
      await svc.start();
      await svc.stop();
    });

    it('registers self as a storage node on start', async () => {
      const nodes = await service.getStorageNodeRegistry();
      expect(nodes).toHaveLength(1);
      expect(nodes[0].nodeId).toBe('node-0');
      expect(nodes[0].address).toBe('127.0.0.1:8000');
      expect(nodes[0].status).toBe('ACTIVE');
    });
  });

  describe('table registration', () => {
    it('registers a table', async () => {
      await service.registerTable(testMetadata);
      const result = await service.lookupTable('users');
      expect(result).toBeDefined();
      expect(result!.schema.tableName).toBe('users');
      expect(result!.status).toBe('ACTIVE');
    });

    it('throws on duplicate table registration', async () => {
      await service.registerTable(testMetadata);
      await expect(service.registerTable(testMetadata)).rejects.toThrow();
    });

    it('deregisters a table', async () => {
      await service.registerTable(testMetadata);
      await service.deregisterTable('users');
      const result = await service.lookupTable('users');
      expect(result).toBeUndefined();
    });

    it('throws when deregistering non-existent table', async () => {
      await expect(service.deregisterTable('nonexistent')).rejects.toThrow();
    });

    it('lists registered tables', async () => {
      await service.registerTable(testMetadata);
      await service.registerTable({
        ...testMetadata,
        schema: { ...testSchema, tableName: 'orders' },
      });
      const tables = await service.listTables();
      expect(tables).toContain('users');
      expect(tables).toContain('orders');
      expect(tables).toHaveLength(2);
    });
  });

  describe('partition lookup', () => {
    it('creates a single partition on table registration', async () => {
      await service.registerTable(testMetadata);
      const pmap = await service.getPartitionMap('users');
      expect(pmap.size).toBe(1);

      const partition = pmap.values().next().value!;
      expect(partition.tableName).toBe('users');
      expect(partition.rangeStart).toBe('00000000');
      expect(partition.rangeEnd).toBe('ffffffff');
      expect(partition.replicas).toHaveLength(1);
      expect(partition.replicas[0].nodeId).toBe('node-0');
    });

    it('lookupPartition returns the partition for a key', async () => {
      await service.registerTable(testMetadata);
      const partition = await service.lookupPartition('users', { S: 'user-123' });
      expect(partition).toBeDefined();
      expect(partition.tableName).toBe('users');
      expect(partition.replicas[0].nodeId).toBe('node-0');
    });

    it('getStorageNodes returns nodes for a key', async () => {
      await service.registerTable(testMetadata);
      const nodes = await service.getStorageNodes('users', { S: 'user-123' });
      expect(nodes).toHaveLength(1);
      expect(nodes[0].nodeId).toBe('node-0');
    });

    it('throws when looking up partition for non-existent table', async () => {
      await expect(
        service.lookupPartition('nonexistent', { S: 'key' }),
      ).rejects.toThrow();
    });
  });

  describe('routing', () => {
    it('routeWrite returns the local node', async () => {
      await service.registerTable(testMetadata);
      const node = await service.routeWrite('users', { userId: { S: 'user-1' }, sk: { S: 'profile' } });
      expect(node.nodeId).toBe('node-0');
      expect(node.address).toBe('127.0.0.1:8000');
    });

    it('routeRead with consistentRead returns primary', async () => {
      await service.registerTable(testMetadata);
      const node = await service.routeRead('users', { userId: { S: 'user-1' }, sk: { S: 'profile' } }, true);
      expect(node.nodeId).toBe('node-0');
    });

    it('routeRead without consistentRead returns an active node', async () => {
      await service.registerTable(testMetadata);
      const node = await service.routeRead('users', { userId: { S: 'user-1' }, sk: { S: 'profile' } }, false);
      expect(node.nodeId).toBe('node-0');
      expect(node.status).toBe('ACTIVE');
    });

    it('throws when routing to non-existent table', async () => {
      await expect(
        service.routeWrite('nonexistent', { pk: { S: 'key' } }),
      ).rejects.toThrow();
    });
  });

  describe('partition map management', () => {
    it('updates the partition map', async () => {
      await service.registerTable(testMetadata);

      const newPartitions: Map<string, PartitionInfo> = new Map([
        ['users-p0', {
          partitionId: 'users-p0',
          tableName: 'users',
          rangeStart: '00000000',
          rangeEnd: '7fffffff',
          replicas: [{ nodeId: 'node-0', address: '127.0.0.1:8000', status: 'ACTIVE', lastHeartbeat: Date.now() }],
        }],
        ['users-p1', {
          partitionId: 'users-p1',
          tableName: 'users',
          rangeStart: '80000000',
          rangeEnd: 'ffffffff',
          replicas: [{ nodeId: 'node-1', address: '127.0.0.1:8001', status: 'ACTIVE', lastHeartbeat: Date.now() }],
        }],
      ]);

      await service.updatePartitionMap('users', newPartitions);
      const pmap = await service.getPartitionMap('users');
      expect(pmap.size).toBe(2);

      // Table metadata partition count should be updated
      const meta = await service.lookupTable('users');
      expect(meta!.partitionCount).toBe(2);
    });

    it('throws when updating partition map for non-existent table', async () => {
      await expect(
        service.updatePartitionMap('nonexistent', new Map()),
      ).rejects.toThrow();
    });
  });

  describe('storage node management', () => {
    it('registers a new storage node', async () => {
      const newNode: StorageNode = {
        nodeId: 'node-1',
        address: '127.0.0.1:8001',
        status: 'ACTIVE',
        lastHeartbeat: Date.now(),
      };
      await service.registerStorageNode(newNode);
      const nodes = await service.getStorageNodeRegistry();
      expect(nodes).toHaveLength(2); // self + new node
      expect(nodes.find(n => n.nodeId === 'node-1')).toBeDefined();
    });

    it('deregisters a storage node', async () => {
      await service.registerStorageNode({
        nodeId: 'node-1',
        address: '127.0.0.1:8001',
        status: 'ACTIVE',
        lastHeartbeat: Date.now(),
      });
      await service.deregisterStorageNode('node-1');
      const nodes = await service.getStorageNodeRegistry();
      expect(nodes.find(n => n.nodeId === 'node-1')).toBeUndefined();
    });

    it('processes heartbeats from known nodes', async () => {
      await service.registerStorageNode({
        nodeId: 'node-1',
        address: '127.0.0.1:8001',
        status: 'ACTIVE',
        lastHeartbeat: 1000,
      });

      await service.heartbeat({
        nodeId: 'node-1',
        address: '127.0.0.1:8001',
        hostedPartitions: [],
        timestamp: 2000,
      });

      const nodes = await service.getStorageNodeRegistry();
      const node1 = nodes.find(n => n.nodeId === 'node-1')!;
      expect(node1.lastHeartbeat).toBe(2000);
    });

    it('auto-registers unknown nodes on heartbeat', async () => {
      await service.heartbeat({
        nodeId: 'node-2',
        address: '127.0.0.1:8002',
        hostedPartitions: ['p1', 'p2'],
        timestamp: Date.now(),
      });

      const nodes = await service.getStorageNodeRegistry();
      expect(nodes.find(n => n.nodeId === 'node-2')).toBeDefined();
    });
  });

  describe('locality checks', () => {
    it('getLocalNode returns the configured local node', () => {
      const local = service.getLocalNode();
      expect(local.nodeId).toBe('node-0');
      expect(local.address).toBe('127.0.0.1:8000');
    });

    it('isLocalNode correctly identifies local node', () => {
      expect(service.isLocalNode({ nodeId: 'node-0', address: '127.0.0.1:8000', status: 'ACTIVE', lastHeartbeat: 0 })).toBe(true);
      expect(service.isLocalNode({ nodeId: 'node-1', address: '127.0.0.1:8001', status: 'ACTIVE', lastHeartbeat: 0 })).toBe(false);
    });
  });
});
