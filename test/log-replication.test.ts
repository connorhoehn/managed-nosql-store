/**
 * Tests for WAL log replication — shipping WAL entries to log replicas
 * for additional durability (per the 2022 DynamoDB paper).
 *
 * Verifies:
 *   - WAL entries are shipped and received
 *   - Sequence tracking works correctly
 *   - Catch-up after gap
 *   - Recovery read from log replica
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { LogReplicator, type SequencedWalEntry, type LogReplicaTransport } from '../src/cluster/LogReplicator';
import { LogReplicaReceiver, InMemoryLogReplicaTransport } from '../src/cluster/LogReplicaReceiver';
import type { WalEntry } from '../src/backup/WalManager';

function makeEntry(tableName: string, op: 'PUT' | 'DELETE', seq?: number): WalEntry {
  return {
    timestamp: Date.now(),
    tableName,
    op,
    item: op === 'PUT' ? { pk: { S: `item-${seq ?? 1}` }, data: { S: 'value' } } : undefined,
    key: op === 'DELETE' ? { pk: { S: `item-${seq ?? 1}` } } : undefined,
  };
}

describe('LogReplicaReceiver', () => {
  let receiver: LogReplicaReceiver;

  beforeEach(() => {
    receiver = new LogReplicaReceiver({ maxEntries: 1000 });
  });

  it('stores received entries and tracks ack sequence', () => {
    const entries: SequencedWalEntry[] = [
      { seq: 1, entry: makeEntry('orders', 'PUT', 1) },
      { seq: 2, entry: makeEntry('orders', 'PUT', 2) },
      { seq: 3, entry: makeEntry('orders', 'DELETE', 3) },
    ];

    const ack = receiver.receive(entries);

    expect(ack).toBe(3);
    expect(receiver.getAcknowledgedSeq()).toBe(3);
    expect(receiver.getEntryCount()).toBe(3);
  });

  it('is idempotent — duplicate entries are not stored twice', () => {
    const entries: SequencedWalEntry[] = [
      { seq: 1, entry: makeEntry('orders', 'PUT', 1) },
      { seq: 2, entry: makeEntry('orders', 'PUT', 2) },
    ];

    receiver.receive(entries);
    receiver.receive(entries); // duplicate

    expect(receiver.getEntryCount()).toBe(2);
    expect(receiver.getAcknowledgedSeq()).toBe(2);
  });

  it('supports range queries by sequence number', () => {
    const entries: SequencedWalEntry[] = Array.from({ length: 10 }, (_, i) => ({
      seq: i + 1,
      entry: makeEntry('orders', 'PUT', i + 1),
    }));

    receiver.receive(entries);

    const range = receiver.getEntries(3, 7);
    expect(range).toHaveLength(5);
    expect(range[0].seq).toBe(3);
    expect(range[4].seq).toBe(7);
  });

  it('evicts oldest entries when maxEntries is exceeded', () => {
    const receiver2 = new LogReplicaReceiver({ maxEntries: 5 });
    const entries: SequencedWalEntry[] = Array.from({ length: 10 }, (_, i) => ({
      seq: i + 1,
      entry: makeEntry('orders', 'PUT', i + 1),
    }));

    receiver2.receive(entries);

    expect(receiver2.getEntryCount()).toBe(5);
    expect(receiver2.getLowestSeq()).toBe(6);
    expect(receiver2.getAcknowledgedSeq()).toBe(10);
  });

  it('returns WalEntry objects for recovery replay', () => {
    const entries: SequencedWalEntry[] = [
      { seq: 1, entry: makeEntry('orders', 'PUT', 1) },
      { seq: 2, entry: makeEntry('orders', 'DELETE', 2) },
    ];

    receiver.receive(entries);

    const walEntries = receiver.getWalEntries(1, 2);
    expect(walEntries).toHaveLength(2);
    expect(walEntries[0].op).toBe('PUT');
    expect(walEntries[1].op).toBe('DELETE');
  });

  it('clear() resets all state', () => {
    receiver.receive([{ seq: 1, entry: makeEntry('orders', 'PUT', 1) }]);
    receiver.clear();

    expect(receiver.getEntryCount()).toBe(0);
    expect(receiver.getAcknowledgedSeq()).toBe(0);
  });
});

describe('LogReplicator', () => {
  let receiver1: LogReplicaReceiver;
  let receiver2: LogReplicaReceiver;
  let transport1: InMemoryLogReplicaTransport;
  let transport2: InMemoryLogReplicaTransport;
  let replicator: LogReplicator;

  beforeEach(() => {
    receiver1 = new LogReplicaReceiver({ maxEntries: 1000 });
    receiver2 = new LogReplicaReceiver({ maxEntries: 1000 });
    transport1 = new InMemoryLogReplicaTransport(receiver1);
    transport2 = new InMemoryLogReplicaTransport(receiver2);
    replicator = new LogReplicator({
      replicas: [transport1, transport2],
      maxBatchSize: 50,
      syncIntervalMs: 50,
      maxBufferSize: 1000,
    });
  });

  afterEach(async () => {
    await replicator.stop();
  });

  it('enqueues entries with monotonically increasing sequence numbers', () => {
    const seq1 = replicator.enqueue(makeEntry('orders', 'PUT', 1));
    const seq2 = replicator.enqueue(makeEntry('orders', 'PUT', 2));
    const seq3 = replicator.enqueue(makeEntry('orders', 'DELETE', 3));

    expect(seq1).toBe(1);
    expect(seq2).toBe(2);
    expect(seq3).toBe(3);
    expect(replicator.getCurrentSeq()).toBe(3);
  });

  it('ships entries to all replicas on flush', async () => {
    replicator.enqueue(makeEntry('orders', 'PUT', 1));
    replicator.enqueue(makeEntry('orders', 'PUT', 2));
    replicator.enqueue(makeEntry('orders', 'PUT', 3));

    await replicator.flush();

    expect(receiver1.getAcknowledgedSeq()).toBe(3);
    expect(receiver2.getAcknowledgedSeq()).toBe(3);
    expect(receiver1.getEntryCount()).toBe(3);
    expect(receiver2.getEntryCount()).toBe(3);
  });

  it('tracks per-replica acknowledgments', async () => {
    // Create a failing transport for the second replica
    const failingTransport: LogReplicaTransport = {
      send: async () => { throw new Error('network failure'); },
      getAcknowledgedSeq: async () => 0,
    };
    const replicator2 = new LogReplicator({
      replicas: [transport1, failingTransport],
      maxBatchSize: 50,
      syncIntervalMs: 100,
    });

    replicator2.enqueue(makeEntry('orders', 'PUT', 1));
    replicator2.enqueue(makeEntry('orders', 'PUT', 2));

    await replicator2.flush();

    expect(replicator2.getReplicaAckSeq(transport1)).toBe(2);
    expect(replicator2.getReplicaAckSeq(failingTransport)).toBe(0);
    expect(replicator2.getMinAckSeq()).toBe(0);

    await replicator2.stop();
  });

  it('periodic sync ships entries automatically', async () => {
    replicator.start();

    replicator.enqueue(makeEntry('orders', 'PUT', 1));
    replicator.enqueue(makeEntry('orders', 'PUT', 2));

    // Wait for at least one sync interval
    await new Promise(r => setTimeout(r, 120));

    expect(receiver1.getAcknowledgedSeq()).toBe(2);
    expect(receiver2.getAcknowledgedSeq()).toBe(2);
  });

  it('getMinAckSeq returns the minimum across all replicas', async () => {
    replicator.enqueue(makeEntry('orders', 'PUT', 1));
    replicator.enqueue(makeEntry('orders', 'PUT', 2));
    replicator.enqueue(makeEntry('orders', 'PUT', 3));

    await replicator.flush();

    // Both replicas acknowledged all 3
    expect(replicator.getMinAckSeq()).toBe(3);
  });

  it('buffer is trimmed after all replicas acknowledge', async () => {
    replicator.enqueue(makeEntry('orders', 'PUT', 1));
    replicator.enqueue(makeEntry('orders', 'PUT', 2));

    await replicator.flush();

    // Buffer should be empty since both replicas acked everything
    const buffered = replicator.getBufferedEntries(1, 2);
    expect(buffered).toHaveLength(0);
  });

  it('buffer retains entries not yet acknowledged by all replicas', async () => {
    const failingTransport: LogReplicaTransport = {
      send: async () => { throw new Error('network failure'); },
      getAcknowledgedSeq: async () => 0,
    };
    const replicator2 = new LogReplicator({
      replicas: [transport1, failingTransport],
      maxBatchSize: 50,
      syncIntervalMs: 100,
    });

    replicator2.enqueue(makeEntry('orders', 'PUT', 1));
    replicator2.enqueue(makeEntry('orders', 'PUT', 2));

    await replicator2.flush();

    // transport1 acked (seq 2), failingTransport did not (seq 0)
    // minAck = 0, so buffer retains entries
    const buffered = replicator2.getBufferedEntries(1, 2);
    expect(buffered).toHaveLength(2);

    await replicator2.stop();
  });
});

describe('Catch-up after gap', () => {
  it('replays missed entries when a replica comes back online', async () => {
    const receiver = new LogReplicaReceiver({ maxEntries: 1000 });
    const transport = new InMemoryLogReplicaTransport(receiver);

    // Simulate a transport that fails for the first 3 sends then recovers
    let failCount = 0;
    const unreliableTransport: LogReplicaTransport = {
      send: async (entries) => {
        if (failCount < 3) {
          failCount++;
          throw new Error('temporary failure');
        }
        return receiver.receive(entries);
      },
      getAcknowledgedSeq: async () => receiver.getAcknowledgedSeq(),
    };

    const replicator = new LogReplicator({
      replicas: [unreliableTransport],
      maxBatchSize: 50,
      syncIntervalMs: 50,
    });

    // Enqueue entries while transport is "down"
    replicator.enqueue(makeEntry('orders', 'PUT', 1));
    replicator.enqueue(makeEntry('orders', 'PUT', 2));
    replicator.enqueue(makeEntry('orders', 'PUT', 3));

    // First 3 flush attempts fail
    await replicator.flush();
    expect(receiver.getAcknowledgedSeq()).toBe(0);
    await replicator.flush();
    expect(receiver.getAcknowledgedSeq()).toBe(0);
    await replicator.flush();
    expect(receiver.getAcknowledgedSeq()).toBe(0);

    // Add more entries
    replicator.enqueue(makeEntry('orders', 'PUT', 4));
    replicator.enqueue(makeEntry('orders', 'PUT', 5));

    // Now the transport has recovered (failCount >= 3)
    await replicator.flush();

    // All entries should be caught up
    expect(receiver.getAcknowledgedSeq()).toBe(5);
    expect(receiver.getEntryCount()).toBe(5);

    await replicator.stop();
  });

  it('loadForCatchUp merges external entries into the buffer', async () => {
    const receiver = new LogReplicaReceiver({ maxEntries: 1000 });
    const transport = new InMemoryLogReplicaTransport(receiver);
    const replicator = new LogReplicator({
      replicas: [transport],
      maxBatchSize: 50,
      syncIntervalMs: 100,
    });

    // Simulate loading entries from local WAL for catch-up
    const walEntries: SequencedWalEntry[] = [
      { seq: 1, entry: makeEntry('orders', 'PUT', 1) },
      { seq: 2, entry: makeEntry('orders', 'PUT', 2) },
      { seq: 3, entry: makeEntry('orders', 'PUT', 3) },
    ];
    replicator.loadForCatchUp(walEntries);

    expect(replicator.getCurrentSeq()).toBe(3);

    // New entries get seq 4+
    const seq4 = replicator.enqueue(makeEntry('orders', 'PUT', 4));
    expect(seq4).toBe(4);

    // Flush ships all entries (loaded + new)
    await replicator.flush();
    expect(receiver.getAcknowledgedSeq()).toBe(4);
    expect(receiver.getEntryCount()).toBe(4);

    await replicator.stop();
  });
});

describe('Recovery read from log replica', () => {
  it('recovers WAL entries from a log replica by sequence range', async () => {
    const receiver = new LogReplicaReceiver({ maxEntries: 1000 });
    const transport = new InMemoryLogReplicaTransport(receiver);
    const replicator = new LogReplicator({
      replicas: [transport],
      maxBatchSize: 50,
      syncIntervalMs: 100,
    });

    // Simulate writes that were shipped to the log replica
    const entries: WalEntry[] = [
      { timestamp: 1000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'order-1' }, total: { N: '100' } } },
      { timestamp: 2000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'order-2' }, total: { N: '200' } } },
      { timestamp: 3000, tableName: 'orders', op: 'DELETE', key: { pk: { S: 'order-1' } } },
      { timestamp: 4000, tableName: 'users', op: 'PUT', item: { pk: { S: 'user-1' }, name: { S: 'Alice' } } },
      { timestamp: 5000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'order-3' }, total: { N: '300' } } },
    ];

    for (const entry of entries) {
      replicator.enqueue(entry);
    }
    await replicator.flush();

    // Simulate recovery: storage node lost entries 3-5, reads from log replica
    const recoveredEntries = receiver.getEntries(3, 5);
    expect(recoveredEntries).toHaveLength(3);
    expect(recoveredEntries[0].seq).toBe(3);
    expect(recoveredEntries[0].entry.op).toBe('DELETE');
    expect(recoveredEntries[1].seq).toBe(4);
    expect(recoveredEntries[1].entry.tableName).toBe('users');
    expect(recoveredEntries[2].seq).toBe(5);
    expect(recoveredEntries[2].entry.item).toEqual({ pk: { S: 'order-3' }, total: { N: '300' } });

    await replicator.stop();
  });

  it('getWalEntries returns plain WalEntry objects for replay', async () => {
    const receiver = new LogReplicaReceiver({ maxEntries: 1000 });
    const transport = new InMemoryLogReplicaTransport(receiver);
    const replicator = new LogReplicator({
      replicas: [transport],
      maxBatchSize: 50,
      syncIntervalMs: 100,
    });

    replicator.enqueue({ timestamp: 1000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'a' } } });
    replicator.enqueue({ timestamp: 2000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'b' } } });
    replicator.enqueue({ timestamp: 3000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'c' } } });

    await replicator.flush();

    // Recovery: get entries as plain WalEntry for replaying into a store
    const walEntries = receiver.getWalEntries(1, 3);
    expect(walEntries).toHaveLength(3);
    expect(walEntries[0].tableName).toBe('orders');
    expect(walEntries[0].op).toBe('PUT');
    expect(walEntries[0].item).toEqual({ pk: { S: 'a' } });

    await replicator.stop();
  });

  it('supports full recovery workflow: ship -> fail -> recover from replica', async () => {
    // Setup: log replica receiving entries from a primary
    const receiver = new LogReplicaReceiver({ maxEntries: 1000 });
    const transport = new InMemoryLogReplicaTransport(receiver);
    const replicator = new LogReplicator({
      replicas: [transport],
      maxBatchSize: 50,
      syncIntervalMs: 100,
    });

    // Primary writes and replicates
    const writes: WalEntry[] = [
      { timestamp: 1000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'o1' }, val: { N: '10' } } },
      { timestamp: 2000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'o2' }, val: { N: '20' } } },
      { timestamp: 3000, tableName: 'orders', op: 'PUT', item: { pk: { S: 'o3' }, val: { N: '30' } } },
    ];
    for (const w of writes) {
      replicator.enqueue(w);
    }
    await replicator.flush();
    expect(receiver.getAcknowledgedSeq()).toBe(3);

    // Simulate: primary crashes, loses local WAL after seq 1
    // Recovery: read entries 2-3 from the log replica
    const recovered = receiver.getWalEntries(2, 3);
    expect(recovered).toHaveLength(2);
    expect(recovered[0].item).toEqual({ pk: { S: 'o2' }, val: { N: '20' } });
    expect(recovered[1].item).toEqual({ pk: { S: 'o3' }, val: { N: '30' } });

    // These recovered entries can now be replayed into the rebuilt store
    // (actual replay into ItemStore would go through putItem/deleteItem)

    await replicator.stop();
  });
});

describe('InMemoryLogReplicaTransport', () => {
  it('connects replicator to receiver via async interface', async () => {
    const receiver = new LogReplicaReceiver();
    const transport = new InMemoryLogReplicaTransport(receiver);

    const entries: SequencedWalEntry[] = [
      { seq: 1, entry: makeEntry('t', 'PUT', 1) },
      { seq: 2, entry: makeEntry('t', 'PUT', 2) },
    ];

    const ack = await transport.send(entries);
    expect(ack).toBe(2);

    const remoteAck = await transport.getAcknowledgedSeq();
    expect(remoteAck).toBe(2);
  });
});
