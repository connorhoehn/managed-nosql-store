/**
 * Raft-coordinated Global Tables registry.
 *
 * Locks down:
 *   - register-/add-/remove-global-table-replica DynamoCommands route to
 *     the attached registry on every cluster node that applies them.
 *   - The `shouldShip` gate prevents follower nodes from shipping outbound
 *     replications (avoiding N-way duplicates when a cluster of N nodes
 *     applies the same write).
 *   - Inbound replication still applies on all nodes (state-machine apply
 *     path is idempotent; followers update their local state).
 *
 * This test bypasses the full DistributedRaftNode + AdmissionHttpServer
 * stack and exercises the state machine directly — keeps the test small
 * and the failure modes pinpointed to the registry/state-machine wire.
 */
import { describe, it, expect, beforeEach, vi } from 'vitest';
import { DynamoStateMachine, type DynamoCommand } from '../src/cluster/raft/DynamoStateMachine';
import { GlobalTablesRegistry } from '../src/global-tables/GlobalTablesRegistry';
import type { ReplicationTransport, ReplicationEvent } from '../src/cluster/GlobalTables';
import type { RaftLogEntry } from 'distributed-core';

let leaderSm: DynamoStateMachine;
let followerSm: DynamoStateMachine;
let leaderReg: GlobalTablesRegistry;
let followerReg: GlobalTablesRegistry;
let leaderShipCalls = 0;
let followerShipCalls = 0;

function makeCountingTransport(target: 'leader' | 'follower'): ReplicationTransport {
  return async function send(_t: string, _event: ReplicationEvent): Promise<void> {
    if (target === 'leader') leaderShipCalls++;
    else followerShipCalls++;
  };
}

function fakeLogEntry(command: DynamoCommand): RaftLogEntry<DynamoCommand> {
  return {
    term: 1,
    index: 1,
    command,
    requestId: 'r',
  } as unknown as RaftLogEntry<DynamoCommand>;
}

beforeEach(() => {
  leaderShipCalls = 0;
  followerShipCalls = 0;
  // Two state machines simulating two nodes in the SAME cluster + region.
  leaderSm = new DynamoStateMachine({ members: ['node-A', 'node-B'] });
  followerSm = new DynamoStateMachine({ members: ['node-A', 'node-B'] });

  leaderReg = new GlobalTablesRegistry(leaderSm.getStore(), 'us-east-1', () =>
    makeCountingTransport('leader'),
  );
  followerReg = new GlobalTablesRegistry(followerSm.getStore(), 'us-east-1', () =>
    makeCountingTransport('follower'),
  );

  leaderSm.attachGlobalTablesRegistry(leaderReg);
  followerSm.attachGlobalTablesRegistry(followerReg);
});

describe('Raft-coordinated Global Tables: state replication', () => {
  it('register-global-table command propagates the registry to all applying nodes', async () => {
    // Create the underlying table on both nodes (mimics a prior create-table
    // command in the Raft log replaying through both state machines).
    const createCmd: DynamoCommand = {
      type: 'create-table',
      input: { tableName: 'gt', hashKey: { name: 'id', type: 'S' } },
    };
    (leaderSm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand(createCmd, fakeLogEntry(createCmd));
    (followerSm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand(createCmd, fakeLogEntry(createCmd));

    const registerCmd: DynamoCommand = {
      type: 'register-global-table',
      globalTableName: 'gt',
      replicationGroup: [
        { regionName: 'us-east-1' },
        { regionName: 'eu-west-1' },
      ],
      localRegionId: 'us-east-1',
    };
    (leaderSm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand(registerCmd, fakeLogEntry(registerCmd));
    (followerSm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand(registerCmd, fakeLogEntry(registerCmd));

    // Both registries see the global table — Raft-coordinated state.
    // applyCommand uses fire-and-forget for the registry call; await a
    // microtask for the promise to resolve.
    await new Promise(r => setTimeout(r, 5));
    expect(leaderReg.listGlobalTables().map(g => g.globalTableName)).toContain('gt');
    expect(followerReg.listGlobalTables().map(g => g.globalTableName)).toContain('gt');
  });

  it('add-global-table-replica command propagates to followers', async () => {
    const createCmd: DynamoCommand = {
      type: 'create-table',
      input: { tableName: 'gt2', hashKey: { name: 'id', type: 'S' } },
    };
    const registerCmd: DynamoCommand = {
      type: 'register-global-table',
      globalTableName: 'gt2',
      replicationGroup: [{ regionName: 'us-east-1' }],
      localRegionId: 'us-east-1',
    };
    const addCmd: DynamoCommand = {
      type: 'add-global-table-replica',
      globalTableName: 'gt2',
      regionName: 'ap-southeast-1',
    };
    for (const sm of [leaderSm, followerSm]) {
      const apply = (sm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand.bind(sm);
      apply(createCmd, fakeLogEntry(createCmd));
      apply(registerCmd, fakeLogEntry(registerCmd));
      apply(addCmd, fakeLogEntry(addCmd));
    }
    await new Promise(r => setTimeout(r, 5));

    const leaderGt = leaderReg.describeGlobalTable('gt2');
    const followerGt = followerReg.describeGlobalTable('gt2');
    expect(Array.from(leaderGt.replicas.keys()).sort()).toEqual(['ap-southeast-1', 'us-east-1']);
    expect(Array.from(followerGt.replicas.keys()).sort()).toEqual(['ap-southeast-1', 'us-east-1']);
  });

  it('remove-global-table-replica command propagates to followers', async () => {
    const seed: DynamoCommand[] = [
      { type: 'create-table', input: { tableName: 'gt3', hashKey: { name: 'id', type: 'S' } } },
      {
        type: 'register-global-table',
        globalTableName: 'gt3',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
        ],
        localRegionId: 'us-east-1',
      },
      {
        type: 'remove-global-table-replica',
        globalTableName: 'gt3',
        regionName: 'eu-west-1',
      },
    ];
    for (const sm of [leaderSm, followerSm]) {
      const apply = (sm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand.bind(sm);
      for (const c of seed) apply(c, fakeLogEntry(c));
    }
    await new Promise(r => setTimeout(r, 5));

    expect(Array.from(leaderReg.describeGlobalTable('gt3').replicas.keys())).toEqual(['us-east-1']);
    expect(Array.from(followerReg.describeGlobalTable('gt3').replicas.keys())).toEqual(['us-east-1']);
  });
});

describe('Raft-coordinated Global Tables: leader-only outbound shipping', () => {
  beforeEach(async () => {
    const setup: DynamoCommand[] = [
      {
        type: 'create-table',
        input: {
          tableName: 'gated',
          hashKey: { name: 'id', type: 'S' },
          streamEnabled: true,
        },
      },
      {
        type: 'register-global-table',
        globalTableName: 'gated',
        replicationGroup: [
          { regionName: 'us-east-1' },
          { regionName: 'eu-west-1' },
        ],
        localRegionId: 'us-east-1',
      },
    ];
    for (const sm of [leaderSm, followerSm]) {
      const apply = (sm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand.bind(sm);
      for (const c of setup) apply(c, fakeLogEntry(c));
    }
    await new Promise(r => setTimeout(r, 5));
  });

  it('only the leader ships when both nodes apply the same put', async () => {
    leaderReg.setShipGate(() => true);
    followerReg.setShipGate(() => false);

    // Each state machine applies the same put — mimics Raft replay across
    // a cluster of nodes that all run the local data plane.
    const putCmd: DynamoCommand = {
      type: 'put',
      tableName: 'gated',
      item: { id: { S: 'k1' }, data: { S: 'v' } },
    };
    for (const sm of [leaderSm, followerSm]) {
      (sm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand(putCmd, fakeLogEntry(putCmd));
    }
    await new Promise(r => setTimeout(r, 10));

    // Only the leader shipped. Without this gate, the receiving region
    // would get the same put N times where N = cluster size.
    expect(leaderShipCalls).toBe(1);
    expect(followerShipCalls).toBe(0);
  });

  it('a node that loses leadership stops shipping immediately', async () => {
    let isLeader = true;
    leaderReg.setShipGate(() => isLeader);

    // First put as leader — should ship.
    let cmd: DynamoCommand = {
      type: 'put',
      tableName: 'gated',
      item: { id: { S: 'first' }, data: { S: 'v1' } },
    };
    (leaderSm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand(cmd, fakeLogEntry(cmd));
    await new Promise(r => setTimeout(r, 5));
    expect(leaderShipCalls).toBe(1);

    // Lose leadership; subsequent puts should NOT ship.
    isLeader = false;
    cmd = {
      type: 'put',
      tableName: 'gated',
      item: { id: { S: 'second' }, data: { S: 'v2' } },
    };
    (leaderSm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand(cmd, fakeLogEntry(cmd));
    await new Promise(r => setTimeout(r, 5));
    expect(leaderShipCalls).toBe(1); // still 1 — gate prevented the second
  });
});

describe('Raft-coordinated Global Tables: idempotency on apply', () => {
  it('register-global-table is idempotent across replay', async () => {
    const setup: DynamoCommand[] = [
      { type: 'create-table', input: { tableName: 'idem', hashKey: { name: 'id', type: 'S' } } },
      {
        type: 'register-global-table',
        globalTableName: 'idem',
        replicationGroup: [{ regionName: 'us-east-1' }],
        localRegionId: 'us-east-1',
      },
      // Replay the same register command — must NOT throw.
      {
        type: 'register-global-table',
        globalTableName: 'idem',
        replicationGroup: [{ regionName: 'us-east-1' }],
        localRegionId: 'us-east-1',
      },
    ];
    const apply = (leaderSm as unknown as { applyCommand: (c: DynamoCommand, e: unknown) => unknown }).applyCommand.bind(leaderSm);
    // Surface ANY unhandled promise rejection during the apply window.
    const errs: unknown[] = [];
    const onUnhandled = (err: unknown) => errs.push(err);
    process.on('unhandledRejection', onUnhandled);
    try {
      for (const c of setup) apply(c, fakeLogEntry(c));
      await new Promise(r => setTimeout(r, 10));
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }
    expect(errs).toEqual([]);
    expect(leaderReg.listGlobalTables().filter(g => g.globalTableName === 'idem')).toHaveLength(1);
  });
});
