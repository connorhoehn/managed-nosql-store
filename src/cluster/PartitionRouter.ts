/**
 * PartitionRouter - Route requests to correct partition owner (D1 requirement).
 *
 * Uses consistent hashing to distribute partition keys across cluster nodes.
 * When distributed-core exports ConsistentHashRing, replace with that.
 */

import type { AttributeValue } from '../types';
import { ValidationException } from '../errors';

export interface ClusterNode {
  nodeId: string;
  address: string; // 'host:port'
}

export interface PartitionRouterConfig {
  localNodeId: string;
  nodes: ClusterNode[];
  virtualNodes?: number; // Virtual nodes per physical node (default: 150)
}

/**
 * Simple consistent hash ring for partition routing.
 * TODO: Replace with distributed-core ConsistentHashRing when available.
 */
export class PartitionRouter {
  private localNodeId: string;
  private nodes: Map<string, ClusterNode>;
  private ring: Array<{ hash: number; nodeId: string }>;
  private virtualNodes: number;

  constructor(config: PartitionRouterConfig) {
    this.localNodeId = config.localNodeId;
    this.nodes = new Map(config.nodes.map(n => [n.nodeId, n]));
    this.virtualNodes = config.virtualNodes ?? 150;
    this.ring = [];

    this.buildRing();
  }

  /**
   * Build consistent hash ring with virtual nodes.
   */
  private buildRing(): void {
    this.ring = [];

    for (const node of this.nodes.values()) {
      for (let i = 0; i < this.virtualNodes; i++) {
        const key = `${node.nodeId}:${i}`;
        const hash = this.hash(key);
        this.ring.push({ hash, nodeId: node.nodeId });
      }
    }

    // Sort by hash
    this.ring.sort((a, b) => a.hash - b.hash);
  }

  /**
   * Simple hash function (FNV-1a with better mixing).
   */
  private hash(key: string): number {
    let hash = 2166136261;
    for (let i = 0; i < key.length; i++) {
      hash ^= key.charCodeAt(i);
      hash = Math.imul(hash, 16777619);
    }
    return hash >>> 0; // Ensure positive 32-bit integer
  }

  /**
   * Get the node that owns this partition key.
   */
  getNodeForKey(partitionKey: AttributeValue): ClusterNode {
    const keyStr = JSON.stringify(partitionKey);
    const keyHash = this.hash(keyStr);

    // Find first ring position >= keyHash
    for (const entry of this.ring) {
      if (entry.hash >= keyHash) {
        return this.nodes.get(entry.nodeId)!;
      }
    }

    // Wrap around to first node
    return this.nodes.get(this.ring[0].nodeId)!;
  }

  /**
   * Check if this node is the owner of the partition key.
   */
  isLocal(partitionKey: AttributeValue): boolean {
    const owner = this.getNodeForKey(partitionKey);
    return owner.nodeId === this.localNodeId;
  }

  /**
   * Get the local node info.
   */
  getLocalNode(): ClusterNode {
    const node = this.nodes.get(this.localNodeId);
    if (!node) {
      throw new ValidationException(`Local node not found: ${this.localNodeId}`);
    }
    return node;
  }

  /**
   * Add a node to the ring (for cluster scaling).
   */
  addNode(node: ClusterNode): void {
    this.nodes.set(node.nodeId, node);
    this.buildRing();
  }

  /**
   * Remove a node from the ring.
   */
  removeNode(nodeId: string): void {
    this.nodes.delete(nodeId);
    this.buildRing();
  }

  /**
   * Get all nodes in the cluster.
   */
  getAllNodes(): ClusterNode[] {
    return Array.from(this.nodes.values());
  }
}

/**
 * RequestCoordinator - Forward non-local requests to correct partition owner.
 */
export class RequestCoordinator {
  private router: PartitionRouter;

  constructor(router: PartitionRouter) {
    this.router = router;
  }

  /**
   * Route a request to the correct node.
   * If local, return null (caller should handle locally).
   * If remote, return the target node.
   */
  routeRequest(partitionKey: AttributeValue): ClusterNode | null {
    if (this.router.isLocal(partitionKey)) {
      return null; // Handle locally
    }

    return this.router.getNodeForKey(partitionKey);
  }

  /**
   * Forward a request to a remote node via HTTP.
   * TODO: Integrate with distributed-core PeerMessaging when available.
   */
  async forwardRequest(
    targetNode: ClusterNode,
    operation: string,
    payload: any
  ): Promise<any> {
    // Placeholder for HTTP forwarding
    // In production, use distributed-core PeerMessaging.request()
    const response = await fetch(`http://${targetNode.address}/${operation}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });

    if (!response.ok) {
      throw new Error(`Forward failed: ${response.statusText}`);
    }

    return await response.json();
  }
}
