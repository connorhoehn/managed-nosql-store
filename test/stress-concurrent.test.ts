/**
 * Concurrency stress tests: verify no data corruption under parallel access.
 * Tests 100+ simultaneous operations, race conditions on conditional writes,
 * and parallel Query/Scan while writes are happening.
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { updateItem } from '../src/operations/update-item';
import { deleteItem } from '../src/operations/delete-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { ConditionalCheckFailedException } from '../src/errors';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'concurrent',
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
  });
  await createTable(store, {
    tableName: 'counters',
    hashKey: { name: 'id', type: 'S' },
  });
});

describe('Parallel PutItem operations', () => {
  it('100 parallel puts to distinct keys — all succeed without corruption', async () => {
    const promises = Array.from({ length: 100 }, (_, i) =>
      Promise.resolve().then(async () =>
        await putItem(store, {
          tableName: 'concurrent',
          item: { pk: { S: `pk${i}` }, sk: { S: `sk${i}` }, val: { N: String(i) } },
        })
      )
    );
    await Promise.all(promises);

    // Verify all 100 items are present and correct
    for (let i = 0; i < 100; i++) {
      const res = await getItem(store, { tableName: 'concurrent', key: { pk: { S: `pk${i}` }, sk: { S: `sk${i}` } } });
      expect(res.item).toBeDefined();
      expect(res.item?.['val']).toEqual({ N: String(i) });
    }
  });

  it('200 parallel puts to same partition, different sort keys — no data loss', async () => {
    const promises = Array.from({ length: 200 }, (_, i) =>
      Promise.resolve().then(async () =>
        await putItem(store, {
          tableName: 'concurrent',
          item: { pk: { S: 'shared' }, sk: { S: `sk${i.toString().padStart(4, '0')}` }, data: { S: `data${i}` } },
        })
      )
    );
    await Promise.all(promises);

    const out = await query(store, {
      tableName: 'concurrent',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'shared' } },
    });
    expect(out.items).toHaveLength(200);
  });

  it('150 parallel writes to the SAME key — last write wins, no crash', async () => {
    const promises = Array.from({ length: 150 }, (_, i) =>
      Promise.resolve().then(async () =>
        await putItem(store, {
          tableName: 'concurrent',
          item: { pk: { S: 'race' }, sk: { S: 'target' }, version: { N: String(i) } },
        })
      )
    );
    await Promise.all(promises);

    const res = await getItem(store, { tableName: 'concurrent', key: { pk: { S: 'race' }, sk: { S: 'target' } } });
    expect(res.item).toBeDefined();
    // The final value should be a valid number (one of the writes won)
    const version = parseInt((res.item!['version'] as any).N, 10);
    expect(version).toBeGreaterThanOrEqual(0);
    expect(version).toBeLessThan(150);
  });
});

describe('Parallel GetItem operations', () => {
  it('100 parallel gets on existing items — all return correct data', async () => {
    // Seed data
    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'concurrent',
        item: { pk: { S: `reader${i}` }, sk: { S: 'data' }, payload: { S: `value${i}` } },
      });
    }

    const results = await Promise.all(
      Array.from({ length: 100 }, (_, i) =>
        Promise.resolve().then(async () =>
          await getItem(store, { tableName: 'concurrent', key: { pk: { S: `reader${i}` }, sk: { S: 'data' } } })
        )
      )
    );

    for (let i = 0; i < 100; i++) {
      expect(results[i].item?.['payload']).toEqual({ S: `value${i}` });
    }
  });

  it('200 parallel gets on the SAME key — all return consistent data', async () => {
    await putItem(store, {
      tableName: 'concurrent',
      item: { pk: { S: 'hot' }, sk: { S: 'item' }, counter: { N: '42' } },
    });

    const results = await Promise.all(
      Array.from({ length: 200 }, () =>
        Promise.resolve().then(async () =>
          await getItem(store, { tableName: 'concurrent', key: { pk: { S: 'hot' }, sk: { S: 'item' } } })
        )
      )
    );

    for (const res of results) {
      expect(res.item?.['counter']).toEqual({ N: '42' });
    }
  });
});

describe('Parallel UpdateItem operations', () => {
  it('100 parallel increments — final value reflects all updates', async () => {
    await putItem(store, {
      tableName: 'counters',
      item: { id: { S: 'counter1' }, count: { N: '0' } },
    });

    const promises = Array.from({ length: 100 }, () =>
      Promise.resolve().then(async () =>
        await updateItem(store, {
          tableName: 'counters',
          key: { id: { S: 'counter1' } },
          updateExpression: 'SET count = count + :one',
          expressionAttributeValues: { ':one': { N: '1' } },
        })
      )
    );
    await Promise.all(promises);

    const res = await getItem(store, { tableName: 'counters', key: { id: { S: 'counter1' } } });
    // Since JS is single-threaded in event loop, all 100 increments should apply
    expect(res.item?.['count']).toEqual({ N: '100' });
  });

  it('100 parallel updates to distinct keys — all succeed', async () => {
    for (let i = 0; i < 100; i++) {
      await putItem(store, { tableName: 'counters', item: { id: { S: `c${i}` }, val: { N: '0' } } });
    }

    const promises = Array.from({ length: 100 }, (_, i) =>
      Promise.resolve().then(async () =>
        await updateItem(store, {
          tableName: 'counters',
          key: { id: { S: `c${i}` } },
          updateExpression: 'SET val = :v',
          expressionAttributeValues: { ':v': { N: String(i * 10) } },
        })
      )
    );
    await Promise.all(promises);

    for (let i = 0; i < 100; i++) {
      const res = await getItem(store, { tableName: 'counters', key: { id: { S: `c${i}` } } });
      expect(res.item?.['val']).toEqual({ N: String(i * 10) });
    }
  });
});

describe('Parallel DeleteItem operations', () => {
  it('100 parallel deletes — all items removed', async () => {
    for (let i = 0; i < 100; i++) {
      await putItem(store, { tableName: 'counters', item: { id: { S: `del${i}` }, data: { S: 'bye' } } });
    }

    const promises = Array.from({ length: 100 }, (_, i) =>
      Promise.resolve().then(async () =>
        await deleteItem(store, { tableName: 'counters', key: { id: { S: `del${i}` } } })
      )
    );
    await Promise.all(promises);

    for (let i = 0; i < 100; i++) {
      const res = await getItem(store, { tableName: 'counters', key: { id: { S: `del${i}` } } });
      expect(res.item).toBeUndefined();
    }
  });

  it('100 parallel deletes on the SAME key — no crash, item is gone', async () => {
    await putItem(store, { tableName: 'counters', item: { id: { S: 'target' }, data: { S: 'exists' } } });

    const promises = Array.from({ length: 100 }, () =>
      Promise.resolve().then(async () =>
        await deleteItem(store, { tableName: 'counters', key: { id: { S: 'target' } } })
      )
    );
    await Promise.all(promises);

    const res = await getItem(store, { tableName: 'counters', key: { id: { S: 'target' } } });
    expect(res.item).toBeUndefined();
  });
});

describe('Race conditions: simultaneous conditional writes to the same key', () => {
  it('conditional put (attribute_not_exists) — exactly one succeeds out of 50', async () => {
    let successCount = 0;
    let failCount = 0;

    const promises = Array.from({ length: 50 }, (_, i) =>
      Promise.resolve().then(async () => {
        try {
          await putItem(store, {
            tableName: 'counters',
            item: { id: { S: 'unique' }, creator: { S: `writer${i}` } },
            conditionExpression: 'attribute_not_exists(id)',
          });
          successCount++;
        } catch (e) {
          if (e instanceof ConditionalCheckFailedException) {
            failCount++;
          } else {
            throw e;
          }
        }
      })
    );
    await Promise.all(promises);

    // Exactly one should succeed (first microtask wins in Node's single-threaded model)
    expect(successCount).toBe(1);
    expect(failCount).toBe(49);

    const res = await getItem(store, { tableName: 'counters', key: { id: { S: 'unique' } } });
    expect(res.item).toBeDefined();
  });

  it('optimistic locking via version — sequential conditional updates', async () => {
    await putItem(store, { tableName: 'counters', item: { id: { S: 'versioned' }, version: { N: '0' }, data: { S: 'initial' } } });

    let successCount = 0;
    let failCount = 0;

    // All 100 try to update from version=0 to version=1
    for (let i = 0; i < 100; i++) {
      try {
        await updateItem(store, {
          tableName: 'counters',
          key: { id: { S: 'versioned' } },
          updateExpression: 'SET version = :newV, data = :d',
          conditionExpression: 'version = :currV',
          expressionAttributeValues: {
            ':newV': { N: '1' },
            ':currV': { N: '0' },
            ':d': { S: `writer${i}` },
          },
        });
        successCount++;
      } catch (e) {
        if (e instanceof ConditionalCheckFailedException) failCount++;
        else throw e;
      }
    }

    expect(successCount).toBe(1);
    expect(failCount).toBe(99);
    const res = await getItem(store, { tableName: 'counters', key: { id: { S: 'versioned' } } });
    expect(res.item?.['version']).toEqual({ N: '1' });
  });

  it('conditional delete — only first succeeds', async () => {
    await putItem(store, { tableName: 'counters', item: { id: { S: 'deleteme' }, status: { S: 'pending' } } });

    let successCount = 0;
    for (let i = 0; i < 50; i++) {
      try {
        await deleteItem(store, {
          tableName: 'counters',
          key: { id: { S: 'deleteme' } },
          conditionExpression: 'attribute_exists(id)',
        });
        successCount++;
      } catch (e) {
        if (!(e instanceof ConditionalCheckFailedException)) throw e;
      }
    }

    // First delete succeeds, rest see empty item and fail
    expect(successCount).toBe(1);
  });
});

describe('Parallel Query/Scan while writes are happening', () => {
  it('interleaved writes and queries — queries always see consistent data', async () => {
    // Seed some initial data
    for (let i = 0; i < 50; i++) {
      await putItem(store, {
        tableName: 'concurrent',
        item: { pk: { S: 'mixed' }, sk: { S: `item${i.toString().padStart(3, '0')}` }, val: { N: String(i) } },
      });
    }

    // Fire writes and queries concurrently
    const writePromises = Array.from({ length: 50 }, (_, i) =>
      Promise.resolve().then(async () =>
        await putItem(store, {
          tableName: 'concurrent',
          item: { pk: { S: 'mixed' }, sk: { S: `item${(50 + i).toString().padStart(3, '0')}` }, val: { N: String(50 + i) } },
        })
      )
    );

    const queryPromises = Array.from({ length: 20 }, () =>
      Promise.resolve().then(async () =>
        await query(store, {
          tableName: 'concurrent',
          keyConditionExpression: 'pk = :pk',
          expressionAttributeValues: { ':pk': { S: 'mixed' } },
        })
      )
    );

    const [, queryResults] = await Promise.all([
      Promise.all(writePromises),
      Promise.all(queryPromises),
    ]);

    // Each query result should have a valid count between 50 and 100
    for (const result of queryResults) {
      expect(result.items.length).toBeGreaterThanOrEqual(50);
      expect(result.items.length).toBeLessThanOrEqual(100);
      // Items should be properly sorted by sort key
      const sks = result.items.map(i => (i['sk'] as any).S);
      expect(sks).toEqual([...sks].sort());
    }

    // Final state: all 100 items
    const final = await query(store, {
      tableName: 'concurrent',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'mixed' } },
    });
    expect(final.items).toHaveLength(100);
  });

  it('parallel scan during writes — scan returns consistent snapshot', async () => {
    for (let i = 0; i < 100; i++) {
      await putItem(store, {
        tableName: 'counters',
        item: { id: { S: `scan${i}` }, group: { S: i % 2 === 0 ? 'even' : 'odd' } },
      });
    }

    // More writes + concurrent scans
    const writePromises = Array.from({ length: 50 }, (_, i) =>
      Promise.resolve().then(async () =>
        await putItem(store, {
          tableName: 'counters',
          item: { id: { S: `scan${100 + i}` }, group: { S: 'new' } },
        })
      )
    );

    const scanPromises = Array.from({ length: 10 }, () =>
      Promise.resolve().then(async () =>
        await scan(store, { tableName: 'counters' })
      )
    );

    const [, scanResults] = await Promise.all([
      Promise.all(writePromises),
      Promise.all(scanPromises),
    ]);

    for (const result of scanResults) {
      expect(result.items.length).toBeGreaterThanOrEqual(100);
      expect(result.items.length).toBeLessThanOrEqual(150);
    }
  });

  it('mixed read/write/delete — store stays consistent', async () => {
    // Seed 200 items
    for (let i = 0; i < 200; i++) {
      await putItem(store, {
        tableName: 'concurrent',
        item: { pk: { S: 'chaos' }, sk: { S: `i${i.toString().padStart(4, '0')}` }, val: { N: String(i) } },
      });
    }

    // Concurrently: 50 deletes, 50 updates, 50 new writes, 50 reads
    const deletes = Array.from({ length: 50 }, (_, i) =>
      Promise.resolve().then(async () =>
        await deleteItem(store, { tableName: 'concurrent', key: { pk: { S: 'chaos' }, sk: { S: `i${i.toString().padStart(4, '0')}` } } })
      )
    );

    const updates = Array.from({ length: 50 }, (_, i) =>
      Promise.resolve().then(async () =>
        await updateItem(store, {
          tableName: 'concurrent',
          key: { pk: { S: 'chaos' }, sk: { S: `i${(50 + i).toString().padStart(4, '0')}` } },
          updateExpression: 'SET val = :v',
          expressionAttributeValues: { ':v': { N: '9999' } },
        })
      )
    );

    const writes = Array.from({ length: 50 }, (_, i) =>
      Promise.resolve().then(async () =>
        await putItem(store, {
          tableName: 'concurrent',
          item: { pk: { S: 'chaos' }, sk: { S: `i${(200 + i).toString().padStart(4, '0')}` }, val: { N: String(200 + i) } },
        })
      )
    );

    const reads = Array.from({ length: 50 }, (_, i) =>
      Promise.resolve().then(async () =>
        await getItem(store, { tableName: 'concurrent', key: { pk: { S: 'chaos' }, sk: { S: `i${(100 + i).toString().padStart(4, '0')}` } } })
      )
    );

    await Promise.all([...deletes, ...updates, ...writes, ...reads]);

    // Verify final state
    const final = await query(store, {
      tableName: 'concurrent',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'chaos' } },
    });

    // 200 original - 50 deleted + 50 new = 200
    expect(final.items).toHaveLength(200);

    // Updated items should have val = 9999
    for (let i = 50; i < 100; i++) {
      const item = final.items.find(it => (it['sk'] as any).S === `i${i.toString().padStart(4, '0')}`);
      expect(item?.['val']).toEqual({ N: '9999' });
    }

    // New items should exist
    for (let i = 200; i < 250; i++) {
      const item = final.items.find(it => (it['sk'] as any).S === `i${i.toString().padStart(4, '0')}`);
      expect(item).toBeDefined();
      expect(item?.['val']).toEqual({ N: String(i) });
    }
  });
});

describe('High contention on single partition', () => {
  it('500 sequential writes to same partition, verify query returns all', async () => {
    for (let i = 0; i < 500; i++) {
      await putItem(store, {
        tableName: 'concurrent',
        item: { pk: { S: 'hot-partition' }, sk: { S: `entry${i.toString().padStart(4, '0')}` }, idx: { N: String(i) } },
      });
    }

    const out = await query(store, {
      tableName: 'concurrent',
      keyConditionExpression: 'pk = :pk',
      expressionAttributeValues: { ':pk': { S: 'hot-partition' } },
    });
    expect(out.items).toHaveLength(500);

    // Verify sort order
    const sks = out.items.map(i => (i['sk'] as any).S);
    expect(sks).toEqual([...sks].sort());
  });

  it('alternating put/delete on same key 200 times — final state is deterministic', async () => {
    for (let i = 0; i < 200; i++) {
      if (i % 2 === 0) {
        await putItem(store, { tableName: 'counters', item: { id: { S: 'toggle' }, state: { S: 'on' } } });
      } else {
        await deleteItem(store, { tableName: 'counters', key: { id: { S: 'toggle' } } });
      }
    }

    // 200 iterations, last is even (i=198 -> put, i=199 -> delete)
    const res = await getItem(store, { tableName: 'counters', key: { id: { S: 'toggle' } } });
    expect(res.item).toBeUndefined(); // Last op was delete (i=199)
  });
});
