/**
 * InProcessMetadataService — in-process implementation of MetadataService.
 *
 * Wraps the existing single-process behavior:
 *   - Table registry (currently held in ItemStore.tables)
 *   - Partition routing (currently in PartitionRouter / HashPlacement)
 *
 * Everything is kept in memory, same as today. This preserves backward
 * compatibility: the default "in-process" mode behaves identically to the
 * pre-metadata-service architecture.
 *
 * This implementation is always single-partition per table (one partition that
 * covers the full hash range), matching the current behavior where all data
 * lives on a single node.
 */

import { HashPlacement } from 'distributed-core';

import type {
  MetadataService,
  TableMetadata,
  PartitionInfo,
  StorageNode,
  PartitionMap,
  StorageNodeHeartbeat,
} from './MetadataService';
import type { TableSchema, Key, AttributeValue } from '../types';
import { ResourceNotFoundException, ResourceInUseException } from '../errors';

/** Full hash range represented as hex strings. */
const HASH_RANGE_START = '00000000';
const HASH_RANGE_END = 'ffffffff';

export interface InProcessMetadataServiceConfig {
  /** Local node ID. */
  nodeId: string;
  /** Local node address (host:port). */
  address: string;
  /** Virtual nodes for consistent hashing (default: 150). */
  virtualNodes?: number;
}

export class InProcessMetadataService implements MetadataService {
  private readonly localNode: StorageNode;
  private readonly tables = new Map<string, TableMetadata>();
  private readonly partitionMaps = new Map<string, PartitionMap>();
  private readonly storageNodes = new Map<string, StorageNode>();
  private readonly placement: HashPlacement;
  private started = false;

  constructor(config: InProcessMetadataServiceConfig) {
    this.localNode = {
      nodeId: config.nodeId,
      address: config.address,
      status: 'ACTIVE',
      lastHeartbeat: Date.now(),
    };
    this.placement = new HashPlacement(config.virtualNodes ?? 150);
  }

  // ─── Table metadata ────────────────────────────────────────────────────────

  async lookupTable(tableName: string): Promise<TableMetadata | undefined> {
    return this.tables.get(tableName);
  }

  async lookupPartition(tableName: string, _partitionKey: AttributeValue): Promise<PartitionInfo> {
    const meta = this.tables.get(tableName);
    if (!meta) {
      throw new ResourceNotFoundException(tableName);
    }

    // In single-node mode, there's only one partition per table.
    const pmap = this.partitionMaps.get(tableName);
    if (!pmap || pmap.size === 0) {
      throw new ResourceNotFoundException(`No partitions for table: ${tableName}`);
    }

    // If multiple partitions exist, use consistent hashing to pick one.
    if (pmap.size === 1) {
      return pmap.values().next().value!;
    }

    // Multi-partition: hash the key to find the owning partition.
    const keyStr = JSON.stringify(_partitionKey);
    const partitionIds = Array.from(pmap.keys());
    const selectedId = this.placement.selectNode(keyStr, partitionIds[0], partitionIds);
    const partition = pmap.get(selectedId);
    if (!partition) {
      // Fallback to first partition if hash ring returns unknown ID
      return pmap.values().next().value!;
    }
    return partition;
  }

  async getStorageNodes(tableName: string, partitionKey: AttributeValue): Promise<StorageNode[]> {
    const partition = await this.lookupPartition(tableName, partitionKey);
    return partition.replicas;
  }

  // ─── Routing ───────────────────────────────────────────────────────────────

  async routeWrite(tableName: string, key: Key): Promise<StorageNode> {
    // Extract partition key (first attribute in the key)
    const partitionKey = this.extractPartitionKeyValue(tableName, key);
    const partition = await this.lookupPartition(tableName, partitionKey);
    // Writes go to the primary replica (first in the list).
    return partition.replicas[0];
  }

  async routeRead(tableName: string, key: Key, consistentRead: boolean): Promise<StorageNode> {
    const partitionKey = this.extractPartitionKeyValue(tableName, key);
    const partition = await this.lookupPartition(tableName, partitionKey);

    if (consistentRead) {
      // Consistent reads go to the primary.
      return partition.replicas[0];
    }

    // Eventual reads can go to any healthy replica.
    const healthy = partition.replicas.filter(n => n.status === 'ACTIVE');
    if (healthy.length === 0) {
      // Fall back to primary even if it's not healthy
      return partition.replicas[0];
    }

    // Simple round-robin among healthy replicas (stateless — random pick)
    return healthy[Math.floor(Math.random() * healthy.length)];
  }

  // ─── Table lifecycle ───────────────────────────────────────────────────────

  async registerTable(metadata: TableMetadata): Promise<void> {
    if (this.tables.has(metadata.schema.tableName)) {
      throw new ResourceInUseException(metadata.schema.tableName);
    }

    this.tables.set(metadata.schema.tableName, metadata);

    // Create a single partition that covers the full hash range,
    // assigned to the local node. This matches the current single-node behavior.
    const partitionId = `${metadata.schema.tableName}-p0`;
    const partition: PartitionInfo = {
      partitionId,
      tableName: metadata.schema.tableName,
      rangeStart: HASH_RANGE_START,
      rangeEnd: HASH_RANGE_END,
      replicas: [this.localNode],
    };
    const pmap: PartitionMap = new Map([[partitionId, partition]]);
    this.partitionMaps.set(metadata.schema.tableName, pmap);
  }

  async deregisterTable(tableName: string): Promise<void> {
    if (!this.tables.has(tableName)) {
      throw new ResourceNotFoundException(tableName);
    }
    this.tables.delete(tableName);
    this.partitionMaps.delete(tableName);
  }

  async listTables(): Promise<string[]> {
    return Array.from(this.tables.keys());
  }

  // ─── Partition management ──────────────────────────────────────────────────

  async updatePartitionMap(tableName: string, partitions: PartitionMap): Promise<void> {
    if (!this.tables.has(tableName)) {
      throw new ResourceNotFoundException(tableName);
    }
    this.partitionMaps.set(tableName, partitions);

    // Update table metadata partition count
    const meta = this.tables.get(tableName)!;
    this.tables.set(tableName, { ...meta, partitionCount: partitions.size });
  }

  async getPartitionMap(tableName: string): Promise<PartitionMap> {
    if (!this.tables.has(tableName)) {
      throw new ResourceNotFoundException(tableName);
    }
    return this.partitionMaps.get(tableName) ?? new Map();
  }

  // ─── Storage node management ───────────────────────────────────────────────

  async registerStorageNode(node: StorageNode): Promise<void> {
    this.storageNodes.set(node.nodeId, node);
  }

  async deregisterStorageNode(nodeId: string): Promise<void> {
    this.storageNodes.delete(nodeId);
  }

  async heartbeat(hb: StorageNodeHeartbeat): Promise<void> {
    const existing = this.storageNodes.get(hb.nodeId);
    if (existing) {
      existing.lastHeartbeat = hb.timestamp;
      existing.address = hb.address;
      existing.status = 'ACTIVE';
    } else {
      // Auto-register on first heartbeat
      this.storageNodes.set(hb.nodeId, {
        nodeId: hb.nodeId,
        address: hb.address,
        status: 'ACTIVE',
        lastHeartbeat: hb.timestamp,
      });
    }
  }

  async getStorageNodeRegistry(): Promise<StorageNode[]> {
    return Array.from(this.storageNodes.values());
  }

  // ─── Lifecycle ─────────────────────────────────────────────────────────────

  async start(): Promise<void> {
    if (this.started) return;
    // Register self as a storage node
    this.storageNodes.set(this.localNode.nodeId, this.localNode);
    this.started = true;
  }

  async stop(): Promise<void> {
    this.started = false;
  }

  // ─── Helpers ───────────────────────────────────────────────────────────────

  /**
   * Extract the partition key value from a composite key.
   * Uses the table schema to determine which attribute is the hash key.
   */
  private extractPartitionKeyValue(tableName: string, key: Key): AttributeValue {
    const meta = this.tables.get(tableName);
    if (!meta) {
      throw new ResourceNotFoundException(tableName);
    }
    const hashKeyName = meta.schema.hashKey.name;
    const value = key[hashKeyName];
    if (!value) {
      throw new Error(`Missing hash key attribute: ${hashKeyName}`);
    }
    return value;
  }

  /**
   * Get the local node. Useful for callers that need to check locality.
   */
  getLocalNode(): StorageNode {
    return this.localNode;
  }

  /**
   * Check if a routing decision points to the local node.
   */
  isLocalNode(node: StorageNode): boolean {
    return node.nodeId === this.localNode.nodeId;
  }
}
