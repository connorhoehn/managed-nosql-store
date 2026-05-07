import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { MetadataServer } from '../src/metadata/MetadataServer';
import { RemoteMetadataService } from '../src/metadata/RemoteMetadataService';
import type { TableMetadata, StorageNode } from '../src/metadata/MetadataService';
import type { TableSchema } from '../src/types';

describe('MetadataServer + RemoteMetadataService integration', () => {
  let server: MetadataServer;
  let client: RemoteMetadataService;
  let serverPort: number;

  const testSchema: TableSchema = {
    tableName: 'products',
    hashKey: { name: 'productId', type: 'S' },
  };

  const testMetadata: TableMetadata = {
    schema: testSchema,
    createdAt: Date.now(),
    status: 'ACTIVE',
    partitionCount: 1,
  };

  beforeEach(async () => {
    server = new MetadataServer({
      port: 0, // random available port
      nodeId: 'metadata-0',
      host: '127.0.0.1',
    });
    await server.start();
    serverPort = server.getPort();

    client = new RemoteMetadataService({
      url: `http://127.0.0.1:${serverPort}`,
      timeoutMs: 5000,
      maxRetries: 1,
      circuitBreakerThreshold: 10, // High threshold for tests
      heartbeatIntervalMs: 60000, // Don't run background heartbeat in tests
    });
    await client.start();
  });

  afterEach(async () => {
    await client.stop();
    await server.stop();
  });

  describe('health check', () => {
    it('responds to health check', async () => {
      const response = await fetch(`http://127.0.0.1:${serverPort}/health`);
      expect(response.status).toBe(200);
      const body = await response.json();
      expect(body.status).toBe('healthy');
      expect(body.nodeId).toBe('metadata-0');
    });
  });

  describe('table lifecycle', () => {
    it('registers and looks up a table', async () => {
      await client.registerTable(testMetadata);
      const result = await client.lookupTable('products');
      expect(result).toBeDefined();
      expect(result!.schema.tableName).toBe('products');
      expect(result!.status).toBe('ACTIVE');
    });

    it('returns undefined for non-existent table', async () => {
      const result = await client.lookupTable('nonexistent');
      expect(result).toBeUndefined();
    });

    it('lists tables', async () => {
      await client.registerTable(testMetadata);
      await client.registerTable({
        ...testMetadata,
        schema: { ...testSchema, tableName: 'orders' },
      });
      const tables = await client.listTables();
      expect(tables).toContain('products');
      expect(tables).toContain('orders');
    });

    it('deregisters a table', async () => {
      await client.registerTable(testMetadata);
      await client.deregisterTable('products');
      const result = await client.lookupTable('products');
      expect(result).toBeUndefined();
    });

    it('throws on duplicate registration', async () => {
      await client.registerTable(testMetadata);
      await expect(client.registerTable(testMetadata)).rejects.toThrow();
    });
  });

  describe('partition operations', () => {
    it('looks up partition for a key', async () => {
      await client.registerTable(testMetadata);
      const partition = await client.lookupPartition('products', { S: 'prod-123' });
      expect(partition).toBeDefined();
      expect(partition.tableName).toBe('products');
      expect(partition.replicas.length).toBeGreaterThan(0);
    });

    it('gets storage nodes for a key', async () => {
      await client.registerTable(testMetadata);
      const nodes = await client.getStorageNodes('products', { S: 'prod-456' });
      expect(nodes).toHaveLength(1);
      expect(nodes[0].nodeId).toBe('metadata-0');
    });

    it('gets and updates partition map', async () => {
      await client.registerTable(testMetadata);

      // Get initial partition map
      const initialMap = await client.getPartitionMap('products');
      expect(initialMap.size).toBe(1);

      // Update partition map
      const newMap = new Map([
        ['products-p0', {
          partitionId: 'products-p0',
          tableName: 'products',
          rangeStart: '00000000',
          rangeEnd: '7fffffff',
          replicas: [{ nodeId: 'node-0', address: '127.0.0.1:8000', status: 'ACTIVE' as const, lastHeartbeat: Date.now() }],
        }],
        ['products-p1', {
          partitionId: 'products-p1',
          tableName: 'products',
          rangeStart: '80000000',
          rangeEnd: 'ffffffff',
          replicas: [{ nodeId: 'node-1', address: '127.0.0.1:8001', status: 'ACTIVE' as const, lastHeartbeat: Date.now() }],
        }],
      ]);

      await client.updatePartitionMap('products', newMap);
      const updatedMap = await client.getPartitionMap('products');
      expect(updatedMap.size).toBe(2);
    });
  });

  describe('routing', () => {
    it('routes a write to the primary replica', async () => {
      await client.registerTable(testMetadata);
      const node = await client.routeWrite('products', { productId: { S: 'prod-1' } });
      expect(node).toBeDefined();
      expect(node.nodeId).toBe('metadata-0');
    });

    it('routes a consistent read to the primary', async () => {
      await client.registerTable(testMetadata);
      const node = await client.routeRead('products', { productId: { S: 'prod-1' } }, true);
      expect(node).toBeDefined();
      expect(node.nodeId).toBe('metadata-0');
    });

    it('routes an eventual read to an active node', async () => {
      await client.registerTable(testMetadata);
      const node = await client.routeRead('products', { productId: { S: 'prod-1' } }, false);
      expect(node).toBeDefined();
      expect(node.status).toBe('ACTIVE');
    });
  });

  describe('storage node management', () => {
    it('registers and lists storage nodes', async () => {
      const newNode: StorageNode = {
        nodeId: 'storage-1',
        address: '192.168.1.10:8000',
        status: 'ACTIVE',
        lastHeartbeat: Date.now(),
      };
      await client.registerStorageNode(newNode);
      const nodes = await client.getStorageNodeRegistry();
      expect(nodes.find(n => n.nodeId === 'storage-1')).toBeDefined();
    });

    it('deregisters a storage node', async () => {
      await client.registerStorageNode({
        nodeId: 'storage-2',
        address: '192.168.1.11:8000',
        status: 'ACTIVE',
        lastHeartbeat: Date.now(),
      });
      await client.deregisterStorageNode('storage-2');
      const nodes = await client.getStorageNodeRegistry();
      expect(nodes.find(n => n.nodeId === 'storage-2')).toBeUndefined();
    });

    it('processes heartbeats', async () => {
      await client.registerStorageNode({
        nodeId: 'storage-3',
        address: '192.168.1.12:8000',
        status: 'ACTIVE',
        lastHeartbeat: 1000,
      });

      await client.heartbeat({
        nodeId: 'storage-3',
        address: '192.168.1.12:8000',
        hostedPartitions: ['p1'],
        timestamp: 5000,
      });

      const nodes = await client.getStorageNodeRegistry();
      const node = nodes.find(n => n.nodeId === 'storage-3')!;
      expect(node.lastHeartbeat).toBe(5000);
    });
  });

  describe('circuit breaker', () => {
    it('reports circuit breaker state', () => {
      const state = client.getCircuitBreakerState();
      expect(state.state).toBe('CLOSED');
      expect(state.failures).toBe(0);
    });

    it('opens circuit breaker after repeated failures', async () => {
      await client.stop();
      await server.stop();

      // Create a client pointing to a dead server
      const deadClient = new RemoteMetadataService({
        url: `http://127.0.0.1:${serverPort}`,
        timeoutMs: 100,
        maxRetries: 0,
        circuitBreakerThreshold: 2,
        circuitBreakerResetMs: 60000,
      });

      // Trigger enough failures to open the circuit breaker
      for (let i = 0; i < 3; i++) {
        try { await deadClient.listTables(); } catch { /* expected */ }
      }

      const state = deadClient.getCircuitBreakerState();
      expect(state.state).toBe('OPEN');
      expect(state.failures).toBeGreaterThanOrEqual(2);

      // Further requests should fail fast with circuit breaker error
      await expect(deadClient.listTables()).rejects.toThrow(/[Cc]ircuit breaker/);
    });
  });
});
