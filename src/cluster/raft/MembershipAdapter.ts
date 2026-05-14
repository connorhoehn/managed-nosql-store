/**
 * MembershipAdapter — bridges DistributedRaftNode to the MembershipContext
 * interface expected by RaftMembershipManager.addServer / removeServer.
 *
 * The adapter is intentionally thin: it delegates propose() to the
 * DistributedRaftNode's public proposeConfigChange() method (which in turn
 * reaches the internal RaftNode), and reads clusterConfig from the RaftNode's
 * stateMachine directly so the value is always the post-apply truth
 * (not the startup-time snapshot).
 */

import type { RaftClusterConfig, RaftCommand } from 'distributed-core';
import { DistributedRaftNode } from './DistributedRaftNode';

/** Matches the MembershipContext interface from RaftMembershipManager.d.ts. */
export interface MembershipContext {
  propose(command: RaftCommand): Promise<{ index: number; result: unknown }>;
  getClusterConfig(): RaftClusterConfig;
  isLeader(): boolean;
}

export class MembershipAdapter implements MembershipContext {
  constructor(private readonly node: DistributedRaftNode) {}

  async propose(command: RaftCommand): Promise<{ index: number; result: unknown }> {
    return this.node.proposeConfigChange(command);
  }

  getClusterConfig(): RaftClusterConfig {
    return this.node.getClusterConfigFromStateMachine();
  }

  isLeader(): boolean {
    return this.node.isLeader();
  }
}
