/**
 * MetadataService — interface for the metadata tier (MemDS-equivalent).
 *
 * Decouples routing and table metadata from the storage tier. Real DynamoDB
 * separates metadata (partition-to-storage-node mapping, table schemas, index
 * definitions) from storage. Their metadata tier (MemDS) is replicated,
 * in-memory, and independently scaled. Storage nodes talk to MemDS for routing
 * decisions.
 *
 * Two implementations:
 *   1. InProcessMetadataService — wraps the existing in-process behavior
 *      (PartitionRouter + ItemStore table registry). Zero network hops.
 *   2. RemoteMetadataService — HTTP client that talks to a standalone
 *      MetadataServer process (Raft-replicated).
 *
 * The interface is intentionally async to support both modes transparently.
 */

import type { TableSchema, Key, AttributeValue } from '../types';

// ─── Domain types ────────────────────────────────────────────────────────────

/**
 * Metadata about a registered table — schema plus partition configuration.
 */
export interface TableMetadata {
  schema: TableSchema;
  /** When the table was created (epoch ms). */
  createdAt: number;
  /** Current table status. */
  status: 'CREATING' | 'ACTIVE' | 'DELETING' | 'UPDATING';
  /** Total number of partitions the table is split across. */
  partitionCount: number;
}

/**
 * A single partition's metadata. Maps a key-range slice to storage nodes.
 */
export interface PartitionInfo {
  /** Opaque partition identifier. */
  partitionId: string;
  /** Table this partition belongs to. */
  tableName: string;
  /** Inclusive lower bound of the hash range (hex string). */
  rangeStart: string;
  /** Exclusive upper bound of the hash range (hex string). */
  rangeEnd: string;
  /** Ordered list of storage nodes hosting replicas of this partition.
   *  First element is the primary (leader). */
  replicas: StorageNode[];
}

/**
 * A storage node that can host partition data.
 */
export interface StorageNode {
  /** Unique node identifier (e.g., 'node-0'). */
  nodeId: string;
  /** Network address for data-plane traffic (host:port). */
  address: string;
  /** Node status as seen by the metadata service. */
  status: 'ACTIVE' | 'DRAINING' | 'DEAD';
  /** Last heartbeat received (epoch ms). */
  lastHeartbeat: number;
}

/**
 * Map of partitionId -> PartitionInfo for a table.
 */
export type PartitionMap = Map<string, PartitionInfo>;

/**
 * Health/heartbeat payload sent by storage nodes.
 */
export interface StorageNodeHeartbeat {
  nodeId: string;
  address: string;
  /** Partition IDs this node currently hosts. */
  hostedPartitions: string[];
  /** Timestamp of this heartbeat (epoch ms). */
  timestamp: number;
  /** Load metrics for placement decisions. */
  load?: {
    cpuPercent: number;
    memoryPercent: number;
    diskPercent: number;
    requestsPerSecond: number;
  };
}

// ─── Interface ───────────────────────────────────────────────────────────────

export interface MetadataService {
  // ─── Table metadata ──────────────────────────────────────────────────────

  /**
   * Look up full metadata for a table. Returns undefined if the table does
   * not exist.
   */
  lookupTable(tableName: string): Promise<TableMetadata | undefined>;

  /**
   * Look up the partition that owns a given key within a table.
   * Uses consistent hashing to determine the owning partition.
   */
  lookupPartition(tableName: string, partitionKey: AttributeValue): Promise<PartitionInfo>;

  /**
   * Get the storage nodes that host replicas of the partition owning a key.
   * Convenience method equivalent to:
   *   (await lookupPartition(table, pk)).replicas
   */
  getStorageNodes(tableName: string, partitionKey: AttributeValue): Promise<StorageNode[]>;

  // ─── Routing ─────────────────────────────────────────────────────────────

  /**
   * Route a write to the primary (leader) storage node for the given key.
   * Writes always go to the primary replica.
   */
  routeWrite(tableName: string, key: Key): Promise<StorageNode>;

  /**
   * Route a read to an appropriate storage node.
   *
   * - consistentRead=true  → routes to the primary (leader) replica.
   * - consistentRead=false → may route to any healthy replica (allows
   *   read scaling). Default implementation returns the primary for
   *   simplicity; remote implementation can load-balance across replicas.
   */
  routeRead(tableName: string, key: Key, consistentRead: boolean): Promise<StorageNode>;

  // ─── Table lifecycle ─────────────────────────────────────────────────────

  /**
   * Register a new table in the metadata store. Creates default partition
   * assignments. Throws if the table already exists.
   */
  registerTable(metadata: TableMetadata): Promise<void>;

  /**
   * Remove a table from the metadata store.
   * Throws if the table does not exist.
   */
  deregisterTable(tableName: string): Promise<void>;

  /**
   * List all registered table names.
   */
  listTables(): Promise<string[]>;

  // ─── Partition management ────────────────────────────────────────────────

  /**
   * Replace the partition map for a table (used during splits, merges, or
   * rebalancing). The new map must cover the full hash range without gaps.
   */
  updatePartitionMap(tableName: string, partitions: PartitionMap): Promise<void>;

  /**
   * Get the current partition map for a table.
   */
  getPartitionMap(tableName: string): Promise<PartitionMap>;

  // ─── Storage node management ─────────────────────────────────────────────

  /**
   * Register a storage node (or update its status). Called on startup and
   * periodically via heartbeats.
   */
  registerStorageNode(node: StorageNode): Promise<void>;

  /**
   * Remove a storage node (graceful decommission).
   */
  deregisterStorageNode(nodeId: string): Promise<void>;

  /**
   * Process a heartbeat from a storage node. Updates liveness tracking.
   */
  heartbeat(hb: StorageNodeHeartbeat): Promise<void>;

  /**
   * Get all known storage nodes.
   */
  getStorageNodeRegistry(): Promise<StorageNode[]>;

  // ─── Lifecycle ───────────────────────────────────────────────────────────

  /**
   * Start the metadata service (connect, initialize caches, etc.).
   */
  start(): Promise<void>;

  /**
   * Stop the metadata service (disconnect, flush, etc.).
   */
  stop(): Promise<void>;
}
