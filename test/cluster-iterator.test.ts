/**
 * Cross-node shard iterator validity.
 *
 * Locks down the Week-1 distributed fix: shard iterators are now
 * stateless HMAC-signed tokens, so an iterator issued by node A is
 * usable on node B (and any other node) in the same cluster.
 *
 * Pre-this-fix `ShardIteratorManager` held an in-memory `Map<id, iter>`
 * per node — node B simply had no entry for `iter-7` and GetRecords
 * failed with "Iterator expired or invalid".
 */
import { describe, it, expect, afterEach } from 'vitest';
import http from 'http';
import type { AddressInfo } from 'net';
import { RaftClusterServer } from '../src/cluster/raft/RaftClusterServer';
import {
  encodeIteratorToken,
  decodeIteratorToken,
  deriveClusterIteratorSecret,
} from '../src/streams/SignedShardIterator';
import * as crypto from 'crypto';

const TIMEOUT_MS = 30000;
let testCounter = 11000;

function createCluster(count = 3): RaftClusterServer[] {
  const prefix = `iter-t${testCounter++}`;
  const nodeIds = Array.from({ length: count }, (_, i) => `${prefix}-${i}`);
  return nodeIds.map(nodeId => new RaftClusterServer({
    httpPort: 0,
    httpHost: '127.0.0.1',
    raft: {
      nodeId,
      peers: nodeIds.filter(id => id !== nodeId),
      useInMemoryTransport: true,
      dataDir: `/tmp/raft-iter-${Date.now()}-${prefix}`,
      electionTimeoutMinMs: 150,
      electionTimeoutMaxMs: 300,
      heartbeatIntervalMs: 50,
    },
  }));
}

function getPort(s: RaftClusterServer): number {
  const httpServer = s.httpServer;
  if (!httpServer) throw new Error('not started');
  const addr = httpServer.address() as AddressInfo | string | null;
  if (!addr || typeof addr === 'string') throw new Error('no addr');
  return addr.port;
}

async function findLeader(servers: RaftClusterServer[]): Promise<RaftClusterServer> {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const leaders = servers.filter(s => s.getRaftNode().isLeader());
    if (leaders.length === 1) return leaders[0];
    if (leaders.length > 1) {
      leaders.sort((a, b) => b.getRaftNode().getCurrentTerm() - a.getRaftNode().getCurrentTerm());
      return leaders[0];
    }
    await new Promise(r => setTimeout(r, 100));
  }
  throw new Error('no leader');
}

function request(port: number, target: string, body: Record<string, unknown>): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request({
      hostname: '127.0.0.1',
      port,
      method: 'POST',
      path: '/',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(data),
      },
    }, (res) => {
      let raw = '';
      res.on('data', c => { raw += c; });
      res.on('end', () => {
        try { resolve({ status: res.statusCode!, body: JSON.parse(raw) }); }
        catch { resolve({ status: res.statusCode!, body: raw }); }
      });
    });
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}

describe('Signed iterator: unit token round-trip', () => {
  it('encode -> decode survives unchanged with matching secret', () => {
    const secret = crypto.randomBytes(32);
    const payload = { t: 'orders', s: 'shardId-orders-0', p: 7, c: Date.now(), e: Date.now() + 60_000 };
    const token = encodeIteratorToken(payload, secret);
    const back = decodeIteratorToken(token, secret);
    expect(back).toEqual(payload);
  });

  it('decode rejects tampered token', () => {
    const secret = crypto.randomBytes(32);
    const payload = { t: 'orders', s: 'shardId-orders-0', p: 7, c: Date.now(), e: Date.now() + 60_000 };
    const token = encodeIteratorToken(payload, secret);
    // Flip a character in the body portion (before the dot).
    const dot = token.indexOf('.');
    const tampered = (token[0] === 'A' ? 'B' : 'A') + token.slice(1, dot) + token.slice(dot);
    expect(decodeIteratorToken(tampered, secret)).toBeNull();
  });

  it('decode rejects with wrong secret', () => {
    const secretA = crypto.randomBytes(32);
    const secretB = crypto.randomBytes(32);
    const token = encodeIteratorToken({ t: 'a', s: 'b', p: 0, c: 0, e: Date.now() + 60_000 }, secretA);
    expect(decodeIteratorToken(token, secretB)).toBeNull();
  });

  it('decode rejects expired token', () => {
    const secret = crypto.randomBytes(32);
    const past = Date.now() - 60_000;
    const token = encodeIteratorToken({ t: 'a', s: 'b', p: 0, c: past - 60_000, e: past }, secret);
    expect(decodeIteratorToken(token, secret)).toBeNull();
  });

  it('cluster secrets are deterministic across nodes given the same membership', () => {
    const id = ['n1', 'n2', 'n3'].sort().join('|');
    const a = deriveClusterIteratorSecret(id);
    const b = deriveClusterIteratorSecret(id);
    expect(a.equals(b)).toBe(true);
  });
});

describe('Clustered shard iterators: cross-node validity', () => {
  let servers: RaftClusterServer[] = [];
  afterEach(async () => {
    await Promise.allSettled(servers.map(s => s.stop()));
    servers = [];
  });

  it('iterator issued on the leader works on a follower', async () => {
    servers = createCluster(3);
    await Promise.all(servers.map(s => s.start()));
    const leader = await findLeader(servers);
    const leaderPort = getPort(leader);

    // Create a streamed table + put a few records so there's something
    // to iterate over.
    await request(leaderPort, 'CreateTable', {
      TableName: 'orders',
      KeySchema: [{ AttributeName: 'oid', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'oid', AttributeType: 'S' }],
      StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' },
    });
    await new Promise(r => setTimeout(r, 100));
    for (let i = 0; i < 3; i++) {
      await request(leaderPort, 'PutItem', {
        TableName: 'orders',
        Item: { oid: { S: `o${i}` }, val: { S: `v${i}` } },
      });
    }
    await new Promise(r => setTimeout(r, 200));

    // Find the stream + a shard via the leader.
    const ls = await request(leaderPort, 'ListStreams', { TableName: 'orders' });
    const streamArn = ls.body.Streams[0].StreamArn;
    const ds = await request(leaderPort, 'DescribeStream', { StreamArn: streamArn });
    const shardId = ds.body.StreamDescription.Shards[0].ShardId;

    // Get a shard iterator on the LEADER.
    const gi = await request(leaderPort, 'GetShardIterator', {
      StreamArn: streamArn,
      ShardId: shardId,
      ShardIteratorType: 'TRIM_HORIZON',
    });
    expect(gi.status).toBe(200);
    const iterator = gi.body.ShardIterator;
    expect(typeof iterator).toBe('string');

    // Use the iterator on a FOLLOWER. Without signed tokens this would
    // 400 because the follower's local map has no such id.
    const follower = servers.find(s => !s.getRaftNode().isLeader())!;
    const followerPort = getPort(follower);
    const gr = await request(followerPort, 'GetRecords', { ShardIterator: iterator });
    expect(gr.status).toBe(200);
    // ChangeFeed is Raft-replicated, so the follower has the same records.
    expect(Array.isArray(gr.body.Records)).toBe(true);
  }, TIMEOUT_MS);
});
