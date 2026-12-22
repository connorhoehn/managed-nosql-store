/**
 * Conditions, client request tokens, consistent reads and numbers on the
 * Raft path: HTTP request -> log entry -> state machine.
 */
import { describe, it, expect, afterEach } from 'vitest';
import { mkdtempSync, rmSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import type { AddressInfo } from 'net';
import { InMemoryAdapter } from 'distributed-core';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';
import { DynamoStateMachine } from '../src/cluster/raft/DynamoStateMachine';

const TIMEOUT_MS = 30000;
const MINUTE = 60_000;
let testCounter = 900;
let servers: RaftClusterServer[] = [];
const dirs: string[] = [];

function createServers(count: number, dataDir = mkdtempSync(join(tmpdir(), 'raft-semantics-'))): RaftClusterServer[] {
  dirs.push(dataDir);
  const prefix = `sem-t${testCounter++}`;
  const ids = Array.from({ length: count }, (_, i) => `${prefix}-node-${i}`);
  return ids.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: ids.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir,
      // Several nodes in one busy process miss heartbeats; do not re-elect for that.
      electionTimeoutMinMs: count > 1 ? 1500 : 150,
      electionTimeoutMaxMs: count > 1 ? 3000 : 300,
      heartbeatIntervalMs: 50,
    },
  }));
}

async function start(count: number): Promise<RaftClusterServer> {
  servers = createServers(count);
  await Promise.all(servers.map(s => s.start()));
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    const leader = servers.find(s => s.raftNode.isLeader());
    if (leader) return leader;
    await new Promise(r => setTimeout(r, 25));
  }
  throw new Error('no leader');
}

async function call(server: RaftClusterServer, op: string, body: object): Promise<{ status: number; body: any }> {
  const { port } = server.httpServer!.address() as AddressInfo;
  const res = await fetch(`http://127.0.0.1:${port}/`, {
    method: 'POST',
    headers: { 'content-type': 'application/x-amz-json-1.0', 'x-amz-target': `DynamoDB_20120810.${op}` },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: await res.json() };
}

const createTable = (server: RaftClusterServer, type = 'S') => call(server, 'CreateTable', {
  TableName: 'items',
  KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
  AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: type }],
  BillingMode: 'PAY_PER_REQUEST',
});

afterEach(async () => {
  await Promise.all(servers.map(s => s.stop().catch(() => undefined)));
  servers = [];
  InMemoryAdapter.clearRegistry();
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

describe('conditional writes through Raft', () => {
  it('lets exactly one of 50 concurrent conditional puts win', async () => {
    const leader = await start(1);
    await createTable(leader);
    const results = await Promise.all(Array.from({ length: 50 }, (_, i) => call(leader, 'PutItem', {
      TableName: 'items',
      Item: { pk: { S: 'lock' }, owner: { N: String(i) } },
      ConditionExpression: 'attribute_not_exists(pk)',
      ReturnValuesOnConditionCheckFailure: 'ALL_OLD',
    })));
    const winners = results.flatMap((r, i) => (r.status === 200 ? [i] : []));
    expect(winners).toHaveLength(1);
    const losers = results.filter(r => r.status !== 200);
    expect(new Set(losers.map(r => r.body.__type))).toEqual(new Set(['ConditionalCheckFailedException']));
    for (const l of losers) expect(l.body.Item.owner).toEqual({ N: String(winners[0]) });
  }, TIMEOUT_MS);

  it('lets exactly one of 20 concurrent conditional deletes win', async () => {
    const leader = await start(1);
    await createTable(leader);
    await call(leader, 'PutItem', { TableName: 'items', Item: { pk: { S: 'a' }, v: { N: '1' } } });
    const results = await Promise.all(Array.from({ length: 20 }, () => call(leader, 'DeleteItem', {
      TableName: 'items',
      Key: { pk: { S: 'a' } },
      ConditionExpression: 'v = :v',
      ExpressionAttributeValues: { ':v': { N: '1' } },
    })));
    expect(results.filter(r => r.status === 200)).toHaveLength(1);
  }, TIMEOUT_MS);

  it('applies each of 50 concurrent updates once', async () => {
    const leader = await start(3);
    await createTable(leader);
    await Promise.all(Array.from({ length: 50 }, () => call(leader, 'UpdateItem', {
      TableName: 'items', Key: { pk: { S: 'c' } }, UpdateExpression: 'ADD n :one',
      ExpressionAttributeValues: { ':one': { N: '1' } },
    })));
    const out = await call(leader, 'GetItem', { TableName: 'items', Key: { pk: { S: 'c' } }, ConsistentRead: true });
    expect(out.body.Item.n).toEqual({ N: '50' });
  }, TIMEOUT_MS);

  it('keeps an item whose TTL is extended while the sweeper deletes it', async () => {
    const leader = await start(1);
    await createTable(leader);
    await call(leader, 'UpdateTimeToLive', {
      TableName: 'items', TimeToLiveSpecification: { AttributeName: 'exp', Enabled: true },
    });
    const seconds = (offset: number) => ({ N: String(Math.floor(Date.now() / 1000) + offset) });
    const session = (offset: number) => ({ pk: { S: 'session' }, exp: seconds(offset) });
    await leader.raftNode.put('items', session(-60));
    await leader.raftNode.put('items', { ...session(-60), pk: { S: 'expired' } });
    // Both are in the log before the sweeper's delete, which saw the old TTL.
    const extended = leader.raftNode.put('items', session(3600));
    await Promise.all([extended, (leader as any).ttlSweeper.sweepNow()]);
    expect(leader.raftNode.getStore().scan('items').map(i => i.pk)).toEqual([{ S: 'session' }]);
  }, TIMEOUT_MS);

  it('applies put and delete entries without a condition as before', () => {
    const sm = new DynamoStateMachine({ members: ['n0'] });
    const apply = (command: unknown) => sm.apply({ index: 1, term: 1, command } as any);
    apply({ type: 'create-table', input: { tableName: 't', hashKey: { name: 'pk', type: 'S' } } });
    expect(apply({ type: 'put', tableName: 't', item: { pk: { S: 'a' } } })).toEqual({ type: 'put', previousItem: undefined });
    expect(apply({ type: 'delete', tableName: 't', key: { pk: { S: 'a' } } }))
      .toEqual({ type: 'delete', previousItem: { pk: { S: 'a' } } });
  });

  it('keeps serving after a write to a table that does not exist', async () => {
    const leader = await start(1);
    await createTable(leader);
    const missing = await call(leader, 'PutItem', { TableName: 'nope', Item: { pk: { S: 'a' } } });
    expect(missing.status).toBe(400);
    expect(missing.body.__type).toBe('ResourceNotFoundException');
    expect((await call(leader, 'PutItem', { TableName: 'items', Item: { pk: { S: 'a' } } })).status).toBe(200);
  }, TIMEOUT_MS);
});

describe('ClientRequestToken through Raft', () => {
  const add = (token: string, by = '1') => ({
    ClientRequestToken: token,
    TransactItems: [{ Update: {
      TableName: 'items',
      Key: { pk: { S: 'counter' } },
      UpdateExpression: 'ADD c :n',
      ExpressionAttributeValues: { ':n': { N: by } },
    } }],
  });
  const counter = async (server: RaftClusterServer) =>
    (await call(server, 'GetItem', { TableName: 'items', Key: { pk: { S: 'counter' } }, ConsistentRead: true })).body.Item?.c;

  it('applies a repeated transaction once and rejects the token with other content', async () => {
    const leader = await start(1);
    await createTable(leader);
    expect((await call(leader, 'TransactWriteItems', add('tok'))).status).toBe(200);
    expect((await call(leader, 'TransactWriteItems', add('tok'))).status).toBe(200);
    expect(await counter(leader)).toEqual({ N: '1' });

    const other = await call(leader, 'TransactWriteItems', add('tok', '5'));
    expect(other.status).toBe(400);
    expect(other.body.__type).toBe('IdempotentParameterMismatchException');
    expect(await counter(leader)).toEqual({ N: '1' });
  }, TIMEOUT_MS);

  function machine() {
    const sm = new DynamoStateMachine({ members: ['n0'] });
    let index = 0;
    const apply = (command: unknown) => sm.apply({ index: ++index, term: 1, command } as any) as any;
    const transact = (proposedAt: number | undefined, token = 'tok') => apply({
      type: 'transact-write',
      numberFormat: 2,
      clientRequestToken: token,
      proposedAt,
      items: [{ Update: {
        tableName: 't', key: { pk: { S: 'c' } }, updateExpression: 'ADD c :n',
        expressionAttributeValues: { ':n': { N: '1' } },
      } }],
    });
    const count = () => (sm.getStore().get('t', { pk: { S: 'c' } }) as any)?.c?.N;
    return { sm, apply, transact, count };
  }
  const table = { type: 'create-table', input: { tableName: 't', hashKey: { name: 'pk', type: 'S' } } };

  it('forgets a token after 10 minutes of proposal time', () => {
    const { apply, transact, count } = machine();
    apply(table);
    transact(MINUTE);
    transact(11 * MINUTE - 1);
    expect(count()).toBe('1');
    transact(11 * MINUTE);
    expect(count()).toBe('2');
  });

  it('remembers a token across a snapshot, and a clock that runs behind does not extend it', () => {
    const a = machine();
    a.apply(table);
    a.transact(MINUTE);
    a.transact(5 * MINUTE, 'other');
    const b = machine();
    b.sm.importSnapshot(JSON.parse(JSON.stringify(a.sm.exportRaftSnapshot())));
    b.transact(2 * MINUTE);
    expect(b.count()).toBe('2');
    b.transact(11 * MINUTE);
    expect(b.count()).toBe('3');
    // Both replicas hold the same tokens after the same entries.
    a.transact(2 * MINUTE);
    a.transact(11 * MINUTE);
    expect(b.sm.exportSnapshot()).toEqual(a.sm.exportSnapshot());
  });

  it('applies entries of earlier versions, which carry no proposal time, every time', () => {
    const { apply, transact, count } = machine();
    apply(table);
    transact(undefined);
    transact(undefined);
    expect(count()).toBe('2');
  });
});

describe('ConsistentRead through Raft', () => {
  it('answers 503 on a leader that lost its majority', async () => {
    const leader = await start(3);
    await createTable(leader);
    await call(leader, 'PutItem', { TableName: 'items', Item: { pk: { S: 'a' } } });
    const read = (ConsistentRead: boolean) =>
      call(leader, 'GetItem', { TableName: 'items', Key: { pk: { S: 'a' } }, ConsistentRead });
    expect((await read(true)).body.Item).toEqual({ pk: { S: 'a' } });

    await Promise.all(servers.filter(s => s !== leader).map(s => s.stop()));
    expect(leader.raftNode.isLeader()).toBe(true);
    const stale = await read(true);
    expect(stale.status).toBe(503);
    expect(stale.body.__type).toBe('NotLeaderException');
    expect((await read(false)).status).toBe(200);
  }, TIMEOUT_MS);

  it('keeps answering while writes are replicated', async () => {
    const leader = await start(3);
    await createTable(leader);
    let writing = true;
    const writers = Array.from({ length: 4 }, async (_, w) => {
      for (let i = 0; writing; i++) {
        await call(leader, 'PutItem', { TableName: 'items', Item: { pk: { S: `w${w}` }, i: { N: String(i) } } });
      }
    });
    const statuses: number[] = [];
    for (let i = 0; i < 40; i++) {
      statuses.push((await call(leader, 'GetItem', { TableName: 'items', Key: { pk: { S: 'w0' } }, ConsistentRead: true })).status);
    }
    writing = false;
    await Promise.all(writers);
    expect(new Set(statuses)).toEqual(new Set([200]));
  }, TIMEOUT_MS);
});

describe('numbers through Raft', () => {
  it('treats 1 and 1.0 as one key and rejects what is not a number', async () => {
    const leader = await start(1);
    await createTable(leader, 'N');
    await call(leader, 'PutItem', { TableName: 'items', Item: { pk: { N: '1.0' }, v: { S: 'x' } } });
    const got = await call(leader, 'GetItem', { TableName: 'items', Key: { pk: { N: '1' } } });
    expect(got.body.Item).toEqual({ pk: { N: '1' }, v: { S: 'x' } });
    const bad = await call(leader, 'PutItem', { TableName: 'items', Item: { pk: { N: '0x10' } } });
    expect(bad.status).toBe(400);
    expect(bad.body.__type).toBe('ValidationException');
  }, TIMEOUT_MS);

  it('replays entries of earlier versions with 1 and 1.0 as two items', () => {
    const sm = new DynamoStateMachine({ members: ['n0'] });
    const apply = (command: unknown) => sm.apply({ index: 1, term: 1, command } as any);
    const row = (n: string, v: string) => ({ pk: { N: n }, v: { S: v } });
    apply({ type: 'create-table', input: { tableName: 't', hashKey: { name: 'pk', type: 'N' } } });
    apply({ type: 'put', tableName: 't', item: row('1.0', 'old') });
    apply({ type: 'put', tableName: 't', item: row('1', 'new') });
    expect(sm.getStore().scan('t')).toEqual([row('1', 'new'), row('1.0', 'old')]);

    const restored = new DynamoStateMachine({ members: ['n0'] });
    restored.importSnapshot(sm.exportRaftSnapshot());
    expect(restored.getStore().scan('t')).toEqual([row('1', 'new'), row('1.0', 'old')]);

    // Entries of this version reach the old spelling once nothing else has the key.
    const remove = { type: 'delete', numberFormat: 2, tableName: 't', key: { pk: { N: '1' } } };
    apply(remove);
    expect(sm.getStore().get('t', { pk: { N: '1' } })).toEqual(row('1.0', 'old'));
    apply({ type: 'put', numberFormat: 2, tableName: 't', item: row('1', 'newest') });
    expect(sm.getStore().scan('t')).toEqual([row('1', 'newest')]);
  });
});
