/**
 * PartitionRouter - Route requests to the correct partition owner (D1 requirement).
 *
 * Thin wrapper around `distributed-core`'s `HashPlacement` (a
 * `PlacementStrategy` implementation backed by `ConsistentHashRing`).
 *
 * Why HashPlacement and not ResourceRouter?
 *   `ResourceRouter` is the richer "claim/release/transfer/forward" primitive,
 *   but it requires a live `ClusterManager` to resolve membership and
 *   addresses. PartitionRouter's existing surface is purely synchronous,
 *   address-aware placement — exactly what `HashPlacement.selectNode()`
 *   delivers — so we stay lightweight here and avoid pulling a
 *   `ClusterManager` into every callsite (tests, RequestCoordinator, future
 *   Raft routing). If future callers need ownership claims or peer-message
 *   forwarding, they should compose `ResourceRouter` directly rather than
 *   extending this wrapper.
 */
import { HashPlacement, type PlacementStrategy } from 'distributed-core';

import type { AttributeValue } from '../types';
import { ValidationException } from '../errors';

export interface ClusterNode {
  nodeId: string;
  address: string; // 'host:port'
}

export interface PartitionRouterConfig {
  localNodeId: string;
  nodes: ClusterNode[];
  /**
   * Virtual nodes per physical node, forwarded to `HashPlacement`.
   * Default: 150 (preserves prior PartitionRouter behavior; HashPlacement's
   * own default is 100).
   */
  virtualNodes?: number;
  /**
   * Custom placement strategy. Defaults to `HashPlacement(virtualNodes)`.
   * Exposed so callers can swap in `LocalPlacement`, `LeastLoadedPlacement`,
   * etc., without forking PartitionRouter.
   */
  placement?: PlacementStrategy;
}

/**
 * PartitionRouter — address-aware façade over a `PlacementStrategy`.
 *
 * Membership (nodeId → address) is held locally so callers can resolve
 * `{ nodeId, address }` synchronously after a placement decision. The
 * underlying strategy only ever sees nodeIds.
 */
export class PartitionRouter {
  private localNodeId: string;
  private nodes: Map<string, ClusterNode>;
  private placement: PlacementStrategy;

  constructor(config: PartitionRouterConfig) {
    this.localNodeId = config.localNodeId;
    this.nodes = new Map(config.nodes.map(n => [n.nodeId, n]));
    this.placement = config.placement ?? new HashPlacement(config.virtualNodes ?? 150);
  }

  /**
   * Get the node that owns this partition key.
   */
  getNodeForKey(partitionKey: AttributeValue): ClusterNode {
    const keyStr = JSON.stringify(partitionKey);
    const candidates = Array.from(this.nodes.keys());
    const ownerId = this.placement.selectNode(keyStr, this.localNodeId, candidates);

    const owner = this.nodes.get(ownerId);
    if (!owner) {
      // HashPlacement falls back to localNodeId when candidates is empty; if
      // the local node itself is not registered, surface the misconfiguration
      // loudly rather than returning a phantom address.
      throw new ValidationException(`Placement returned unknown nodeId: ${ownerId}`);
    }
    return owner;
  }

  /**
   * Check if this node is the owner of the partition key.
   */
  isLocal(partitionKey: AttributeValue): boolean {
    return this.getNodeForKey(partitionKey).nodeId === this.localNodeId;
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
   * Add a node to the cluster view (for cluster scaling).
   * No explicit rebuild is required — `HashPlacement` rebuilds its ring per
   * call from the candidate list.
   */
  addNode(node: ClusterNode): void {
    this.nodes.set(node.nodeId, node);
  }

  /**
   * Remove a node from the cluster view.
   */
  removeNode(nodeId: string): void {
    this.nodes.delete(nodeId);
  }

  /**
   * Get all nodes in the cluster.
   */
  getAllNodes(): ClusterNode[] {
    return Array.from(this.nodes.values());
  }
}

/**
 * RequestCoordinator - Forward non-local requests to the correct partition owner.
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
