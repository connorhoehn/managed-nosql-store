/**
 * Phase C1 acceptance test: ChangeFeed wired to write path.
 *
 * Verifies every put/update/delete publishes to ChangeFeed, enabling
 * DynamoDB Streams end-to-end.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { DurableItemStore } from '../../src/store/DurableItemStore';
import { rmSync } from 'fs';

const TEST_DATA_DIR = './test-data/changefeed-test';

describe('DurableItemStore ChangeFeed integration (C1)', () => {
  let store: DurableItemStore;

  beforeEach(async () => {
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}

    store = new DurableItemStore(TEST_DATA_DIR);
    await store.start();

    await store.createTable({
      tableName: 'Events',
      hashKey: { name: 'id', type: 'S' },
      sortKey: { name: 'timestamp', type: 'N' },
    });
  });

  afterEach(async () => {
    await store.stop();
    try {
      rmSync(TEST_DATA_DIR, { recursive: true, force: true });
    } catch {}
  });

  it('PutItem publishes to ChangeFeed', async () => {
    const changeFeed = store.getChangeFeed('Events');

    // Subscribe from the beginning
    const mutations: any[] = [];
    const subscription = changeFeed.subscribe(null);

    // Collect mutations in background
    const collectorPromise = (async () => {
      for await (const mut of subscription) {
        mutations.push(mut);
        if (mutations.length >= 2) break; // Stop after 2 mutations
      }
    })();

    // Give subscription a moment to start
    await new Promise(resolve => setTimeout(resolve, 10));

    // Put an item
    await store.put('Events', {
      id: { S: 'event-1' },
      timestamp: { N: '1000' },
      data: { S: 'test event' },
    });

    // Put another item
    await store.put('Events', {
      id: { S: 'event-2' },
      timestamp: { N: '2000' },
      data: { S: 'second event' },
    });

    // Wait for collector to finish
    await collectorPromise;

    expect(mutations).toHaveLength(2);

    // First mutation
    expect(mutations[0].type).toBe('put');
    expect(mutations[0].value.id).toEqual({ S: 'event-1' });
    expect(mutations[0].value.data).toEqual({ S: 'test event' });
    expect(mutations[0].previousValue).toBeUndefined();
    expect(mutations[0].cursor).toBeDefined();

    // Second mutation
    expect(mutations[1].type).toBe('put');
    expect(mutations[1].value.id).toEqual({ S: 'event-2' });
  });

  it('DeleteItem publishes to ChangeFeed with previousValue', async () => {
    // Insert an item
    await store.put('Events', {
      id: { S: 'temp' },
      timestamp: { N: '5000' },
      data: { S: 'will be deleted' },
    });

    const changeFeed = store.getChangeFeed('Events');
    const mutations: any[] = [];
    const subscription = changeFeed.subscribe(null);

    const collectorPromise = (async () => {
      for await (const mut of subscription) {
        mutations.push(mut);
        if (mutations.length >= 2) break; // PUT + DELETE
      }
    })();

    await new Promise(resolve => setTimeout(resolve, 10));

    // Delete the item
    await store.delete('Events', {
      id: { S: 'temp' },
      timestamp: { N: '5000' },
    });

    await collectorPromise;

    // Should have PUT (from setup) + DELETE
    expect(mutations.length).toBeGreaterThanOrEqual(2);

    const deleteMut = mutations.find(m => m.type === 'delete');
    expect(deleteMut).toBeDefined();
    expect(deleteMut.type).toBe('delete');
    expect(deleteMut.value).toBeUndefined();
    expect(deleteMut.previousValue).toBeDefined();
    expect(deleteMut.previousValue.data).toEqual({ S: 'will be deleted' });
  });

  it('UpdateItem (overwrite) publishes with old and new values', async () => {
    // Insert initial version
    await store.put('Events', {
      id: { S: 'update-test' },
      timestamp: { N: '1000' },
      version: { N: '1' },
    });

    const changeFeed = store.getChangeFeed('Events');
    const mutations: any[] = [];
    const subscription = changeFeed.subscribe(null);

    const collectorPromise = (async () => {
      for await (const mut of subscription) {
        mutations.push(mut);
        if (mutations.length >= 2) break; // Initial PUT + Update PUT
      }
    })();

    await new Promise(resolve => setTimeout(resolve, 10));

    // Update (overwrite) the item
    await store.put('Events', {
      id: { S: 'update-test' },
      timestamp: { N: '1000' },
      version: { N: '2' },
      updated: { BOOL: true },
    });

    await collectorPromise;

    expect(mutations).toHaveLength(2);

    // Update mutation should have both old and new values
    const updateMut = mutations[1];
    expect(updateMut.type).toBe('put');
    expect(updateMut.value.version).toEqual({ N: '2' });
    expect(updateMut.previousValue).toBeDefined();
    expect(updateMut.previousValue.version).toEqual({ N: '1' });
  });

  it('multiple subscribers receive same mutations', async () => {
    const changeFeed = store.getChangeFeed('Events');

    const sub1Mutations: any[] = [];
    const sub2Mutations: any[] = [];

    const sub1 = changeFeed.subscribe(null);
    const sub2 = changeFeed.subscribe(null);

    const collector1 = (async () => {
      for await (const mut of sub1) {
        sub1Mutations.push(mut);
        if (sub1Mutations.length >= 2) break;
      }
    })();

    const collector2 = (async () => {
      for await (const mut of sub2) {
        sub2Mutations.push(mut);
        if (sub2Mutations.length >= 2) break;
      }
    })();

    await new Promise(resolve => setTimeout(resolve, 10));

    await store.put('Events', { id: { S: 'e1' }, timestamp: { N: '1' } });
    await store.put('Events', { id: { S: 'e2' }, timestamp: { N: '2' } });

    await Promise.all([collector1, collector2]);

    expect(sub1Mutations).toHaveLength(2);
    expect(sub2Mutations).toHaveLength(2);

    // Both should see the same mutations
    expect(sub1Mutations[0].value.id).toEqual(sub2Mutations[0].value.id);
    expect(sub1Mutations[1].value.id).toEqual(sub2Mutations[1].value.id);
  });

  it('cursor allows resuming from specific point', async () => {
    const changeFeed = store.getChangeFeed('Events');

    // Write some items
    await store.put('Events', { id: { S: 'e1' }, timestamp: { N: '1' } });
    await store.put('Events', { id: { S: 'e2' }, timestamp: { N: '2' } });
    await store.put('Events', { id: { S: 'e3' }, timestamp: { N: '3' } });

    // Subscribe from beginning, grab cursor after first mutation
    let firstCursor: string | undefined;
    const sub1 = changeFeed.subscribe(null);

    for await (const mut of sub1) {
      firstCursor = mut.cursor;
      break; // Stop after first mutation
    }

    expect(firstCursor).toBeDefined();

    // Subscribe from that cursor - should see remaining mutations
    const remainingMutations: any[] = [];
    const sub2 = changeFeed.subscribe(firstCursor!);

    for await (const mut of sub2) {
      remainingMutations.push(mut);
      if (remainingMutations.length >= 2) break; // e2, e3
    }

    expect(remainingMutations).toHaveLength(2);
    expect(remainingMutations[0].value.id).toEqual({ S: 'e2' });
    expect(remainingMutations[1].value.id).toEqual({ S: 'e3' });
  });
});
