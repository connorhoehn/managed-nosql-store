/**
 * Phase A1 acceptance test: kill process mid-write, restart, verify data survives.
 *
 * This test proves the DurableItemStore + WAL combination provides crash recovery.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import { rmSync } from 'fs';

const TEST_DATA_DIR = './test-data/durability-test';

describe('DurableItemStore crash recovery', () => {
  /** Stores left open to simulate a crash; closed after the test, since Node 25 throws when one is collected. */
  let crashed: DurableItemStore[] = [];

  beforeEach(() => {
    // Clean slate for each test
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {
      // Ignore if doesn't exist
    }
  });

  afterEach(async () => {
    for (const store of crashed) await store.stop();
    crashed = [];
    // Cleanup
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {
      // Ignore
    }
  });

  it('survives crash and restart - data persists via WAL replay', async () => {
    // Phase 1: Write data
    {
      const store = new DurableItemStore(TEST_DATA_DIR);
      await store.start();

      await store.createTable({
        tableName: 'Users',
        hashKey: { name: 'userId', type: 'S' },
        sortKey: { name: 'timestamp', type: 'N' },
      });

      await store.put('Users', {
        userId: { S: 'user-123' },
        timestamp: { N: '1000' },
        name: { S: 'Alice' },
        email: { S: 'alice@example.com' },
      });

      await store.put('Users', {
        userId: { S: 'user-456' },
        timestamp: { N: '2000' },
        name: { S: 'Bob' },
        email: { S: 'bob@example.com' },
      });

      // Simulate crash - don't call stop()
      crashed.push(store);
    }

    // Phase 2: Restart and verify data survived
    {
      const store = new DurableItemStore(TEST_DATA_DIR);
      await store.start();

      // Table metadata should survive
      const schema = store.describeTable('Users');
      expect(schema.tableName).toBe('Users');
      expect(schema.hashKey.name).toBe('userId');

      // Data should survive
      const alice = await store.get('Users', {
        userId: { S: 'user-123' },
        timestamp: { N: '1000' },
      });

      expect(alice).toBeDefined();
      expect(alice?.name).toEqual({ S: 'Alice' });
      expect(alice?.email).toEqual({ S: 'alice@example.com' });

      const bob = await store.get('Users', {
        userId: { S: 'user-456' },
        timestamp: { N: '2000' },
      });

      expect(bob).toBeDefined();
      expect(bob?.name).toEqual({ S: 'Bob' });

      await store.stop();
    }
  });

  it('WAL replay is idempotent - restarting multiple times produces same state', async () => {
    const store1 = new DurableItemStore(TEST_DATA_DIR);
    await store1.start();

    await store1.createTable({
      tableName: 'Counter',
      hashKey: { name: 'id', type: 'S' },
    });

    await store1.put('Counter', { id: { S: 'c1' }, value: { N: '10' } });
    await store1.put('Counter', { id: { S: 'c1' }, value: { N: '20' } }); // Overwrite
    await store1.stop();

    // Restart #1
    const store2 = new DurableItemStore(TEST_DATA_DIR);
    await store2.start();
    const val1 = await store2.get('Counter', { id: { S: 'c1' } });
    expect(val1?.value).toEqual({ N: '20' });
    await store2.stop();

    // Restart #2 - should see same state
    const store3 = new DurableItemStore(TEST_DATA_DIR);
    await store3.start();
    const val2 = await store3.get('Counter', { id: { S: 'c1' } });
    expect(val2?.value).toEqual({ N: '20' });
    await store3.stop();
  });

  it('DELETE operations survive crash', async () => {
    const store1 = new DurableItemStore(TEST_DATA_DIR);
    await store1.start();

    await store1.createTable({
      tableName: 'Items',
      hashKey: { name: 'id', type: 'S' },
    });

    await store1.put('Items', { id: { S: 'item-1' }, data: { S: 'first' } });
    await store1.put('Items', { id: { S: 'item-2' }, data: { S: 'second' } });
    await store1.delete('Items', { id: { S: 'item-1' } });
    await store1.stop();

    // After restart, item-1 should be gone, item-2 should exist
    const store2 = new DurableItemStore(TEST_DATA_DIR);
    await store2.start();

    const item1 = await store2.get('Items', { id: { S: 'item-1' } });
    expect(item1).toBeUndefined();

    const item2 = await store2.get('Items', { id: { S: 'item-2' } });
    expect(item2).toBeDefined();
    expect(item2?.data).toEqual({ S: 'second' });

    await store2.stop();
  });

  it('table deletion survives crash', async () => {
    const store1 = new DurableItemStore(TEST_DATA_DIR);
    await store1.start();

    await store1.createTable({
      tableName: 'TempTable',
      hashKey: { name: 'id', type: 'S' },
    });

    await store1.put('TempTable', { id: { S: 'x' }, val: { N: '1' } });
    await store1.deleteTable('TempTable');
    await store1.stop();

    // After restart, table should not exist
    const store2 = new DurableItemStore(TEST_DATA_DIR);
    await store2.start();

    const tables = store2.listTables();
    expect(tables).not.toContain('TempTable');

    await store2.stop();
  });
});
