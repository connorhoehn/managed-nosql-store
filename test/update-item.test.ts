import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { updateItem } from '../src/operations/update-item';
import { getItem } from '../src/operations/get-item';
import { ConditionalCheckFailedException, ValidationException } from '../src/errors';

let store: ItemStore;
beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'posts', hashKey: { name: 'roomId', type: 'S' }, sortKey: { name: 'postId', type: 'S' } });
  await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, body: { S: 'hello' }, likes: { N: '0' } } });
});

const key = { roomId: { S: 'r1' }, postId: { S: 'p1' } };

describe('UpdateItem', () => {
  it('SET new attribute', async () => {
    await updateItem(store, { tableName: 'posts', key, updateExpression: 'SET edited = :t', expressionAttributeValues: { ':t': { S: 'now' } } });
    expect((await getItem(store, { tableName: 'posts', key })).item?.['edited']).toEqual({ S: 'now' });
  });

  it('SET numeric increment', async () => {
    await updateItem(store, { tableName: 'posts', key, updateExpression: 'SET likes = likes + :one', expressionAttributeValues: { ':one': { N: '1' } } });
    expect((await getItem(store, { tableName: 'posts', key })).item?.['likes']).toEqual({ N: '1' });
  });

  it('REMOVE attribute', async () => {
    await updateItem(store, { tableName: 'posts', key, updateExpression: 'REMOVE body' });
    expect((await getItem(store, { tableName: 'posts', key })).item?.['body']).toBeUndefined();
  });

  it('ADD to number', async () => {
    await updateItem(store, { tableName: 'posts', key, updateExpression: 'ADD likes :delta', expressionAttributeValues: { ':delta': { N: '5' } } });
    expect((await getItem(store, { tableName: 'posts', key })).item?.['likes']).toEqual({ N: '5' });
  });

  it('returns ALL_NEW', async () => {
    const out = await updateItem(store, { tableName: 'posts', key, updateExpression: 'SET body = :b', expressionAttributeValues: { ':b': { S: 'updated' } }, returnValues: 'ALL_NEW' });
    expect(out.attributes?.['body']).toEqual({ S: 'updated' });
  });

  it('returns ALL_OLD', async () => {
    const out = await updateItem(store, { tableName: 'posts', key, updateExpression: 'SET body = :b', expressionAttributeValues: { ':b': { S: 'updated' } }, returnValues: 'ALL_OLD' });
    expect(out.attributes?.['body']).toEqual({ S: 'hello' });
  });

  it('condition succeeds', async () => {
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET body = :b',
      conditionExpression: 'attribute_exists(postId)',
      expressionAttributeValues: { ':b': { S: 'ok' } },
    });
  });

  it('condition fails → throws ConditionalCheckFailedException', async () => {
    await expect(async () => await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET body = :b',
      conditionExpression: 'attribute_not_exists(postId)',
      expressionAttributeValues: { ':b': { S: 'fail' } },
    })).rejects.toThrow(ConditionalCheckFailedException);
  });

  it('preserves key attributes after update', async () => {
    await updateItem(store, { tableName: 'posts', key, updateExpression: 'SET body = :b', expressionAttributeValues: { ':b': { S: 'x' } } });
    const item = (await getItem(store, { tableName: 'posts', key })).item;
    expect(item?.['roomId']).toEqual({ S: 'r1' });
    expect(item?.['postId']).toEqual({ S: 'p1' });
  });

  it('creates item via update if it does not exist', async () => {
    const newKey = { roomId: { S: 'r2' }, postId: { S: 'p1' } };
    await updateItem(store, { tableName: 'posts', key: newKey, updateExpression: 'SET body = :b', expressionAttributeValues: { ':b': { S: 'new' } } });
    expect((await getItem(store, { tableName: 'posts', key: newKey })).item?.['body']).toEqual({ S: 'new' });
  });

  // --- Regression: shadow recon Bug A ---
  // SET #x = if_not_exists(#v, :z) + :inc REMOVE #y
  // previously crashed with InternalServerError: Cannot use 'in' operator to search for 'N' in undefined
  it('SET if_not_exists(...) + :inc REMOVE combo (Bug A regression)', async () => {
    await updateItem(store, {
      tableName: 'posts',
      key,
      updateExpression: 'SET #x = if_not_exists(#v, :z) + :inc REMOVE #y',
      expressionAttributeNames: { '#x': 'counter', '#v': 'counter', '#y': 'body' },
      expressionAttributeValues: { ':z': { N: '0' }, ':inc': { N: '1' } },
    });
    const item = (await getItem(store, { tableName: 'posts', key })).item;
    expect(item?.['counter']).toEqual({ N: '1' });
    expect(item?.['body']).toBeUndefined();
  });

  it('SET if_not_exists(...) + :inc when attribute already exists', async () => {
    await putItem(store, { tableName: 'posts', item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, counter: { N: '7' } } });
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET #x = if_not_exists(#v, :z) + :inc',
      expressionAttributeNames: { '#x': 'counter', '#v': 'counter' },
      expressionAttributeValues: { ':z': { N: '0' }, ':inc': { N: '1' } },
    });
    expect((await getItem(store, { tableName: 'posts', key })).item?.['counter']).toEqual({ N: '8' });
  });

  // --- Regression: shadow recon Bug B ---
  // SET updatedAt = :now silently no-op'd in some cases
  it('SET updatedAt = :now persists value (Bug B regression)', async () => {
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET updatedAt = :now',
      expressionAttributeValues: { ':now': { N: '1736188800' } },
    });
    const item = (await getItem(store, { tableName: 'posts', key })).item;
    expect(item?.['updatedAt']).toEqual({ N: '1736188800' });
  });

  it('SET budget = :budget, updatedAt = :now persists both (vnl-ads scenario)', async () => {
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET budget = :budget, updatedAt = :now',
      expressionAttributeValues: {
        ':budget': { N: '1234' },
        ':now': { N: '1736188800' },
      },
    });
    const item = (await getItem(store, { tableName: 'posts', key })).item;
    expect(item?.['budget']).toEqual({ N: '1234' });
    expect(item?.['updatedAt']).toEqual({ N: '1736188800' });
  });

  it('SET multi-clause persists every assignment (Bug B compound regression)', async () => {
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET updatedAt = :now, body = :b ADD likes :one',
      expressionAttributeValues: {
        ':now': { N: '1736188800' },
        ':b': { S: 'edited' },
        ':one': { N: '1' },
      },
    });
    const item = (await getItem(store, { tableName: 'posts', key })).item;
    expect(item?.['updatedAt']).toEqual({ N: '1736188800' });
    expect(item?.['body']).toEqual({ S: 'edited' });
    expect(item?.['likes']).toEqual({ N: '1' });
  });

  it('atomic write semantics: SET is rolled back if ADD type-mismatch throws', async () => {
    // Documents the all-or-nothing semantics that mask "SET silently no-op'd"
    // symptoms when a later clause raises (Bug B family).
    await expect(async () => await updateItem(store, {
      tableName: 'posts', key,
      // body is type S; ADD on a string attr will throw
      updateExpression: 'SET edited = :t ADD body :one',
      expressionAttributeValues: { ':t': { S: 'now' }, ':one': { N: '1' } },
    })).rejects.toThrow();
    const item = (await getItem(store, { tableName: 'posts', key })).item;
    expect(item?.['edited']).toBeUndefined(); // SET did NOT persist
  });

  it('rejects update that would exceed 400KB item size limit', async () => {
    // Create a large value that will push the item over 400KB
    const largeValue = 'x'.repeat(400 * 1024);
    await expect(async () => await updateItem(store, {
      tableName: 'posts',
      key,
      updateExpression: 'SET bigData = :d',
      expressionAttributeValues: { ':d': { S: largeValue } },
    })).rejects.toThrow(ValidationException);
    await expect(async () => await updateItem(store, {
      tableName: 'posts',
      key,
      updateExpression: 'SET bigData = :d',
      expressionAttributeValues: { ':d': { S: largeValue } },
    })).rejects.toThrow('Item size has exceeded the maximum allowed size of 400 KB');
  });

  // Property-style coverage of compound SET + REMOVE + ADD + DELETE
  it('compound SET + REMOVE + ADD + DELETE all apply', async () => {
    await putItem(store, {
      tableName: 'posts',
      item: {
        roomId: { S: 'r1' }, postId: { S: 'p1' },
        body: { S: 'old' }, likes: { N: '5' },
        tags: { SS: ['a', 'b', 'c'] }, transient: { S: 'gone' },
      },
    });
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET body = :b REMOVE transient ADD likes :inc DELETE tags :rm',
      expressionAttributeValues: {
        ':b': { S: 'new' },
        ':inc': { N: '2' },
        ':rm': { SS: ['b'] },
      },
    });
    const item = (await getItem(store, { tableName: 'posts', key })).item!;
    expect(item['body']).toEqual({ S: 'new' });
    expect(item['transient']).toBeUndefined();
    expect(item['likes']).toEqual({ N: '7' });
    expect((item['tags'] as { SS: string[] }).SS.sort()).toEqual(['a', 'c']);
  });
});

describe('UpdateItem — nested document paths (data-corruption regression)', () => {
  it('SET addr.city = :v creates nested attribute under existing map', async () => {
    await putItem(store, {
      tableName: 'posts',
      item: {
        roomId: { S: 'r1' }, postId: { S: 'p1' },
        addr: { M: { zip: { S: '10001' } } },
      },
    });
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET addr.city = :v',
      expressionAttributeValues: { ':v': { S: 'New York' } },
    });
    const item = (await getItem(store, { tableName: 'posts', key })).item!;
    expect((item['addr'] as { M: Record<string, unknown> }).M['city']).toEqual({ S: 'New York' });
    expect((item['addr'] as { M: Record<string, unknown> }).M['zip']).toEqual({ S: '10001' });
    // Must NOT create a top-level key literally named 'addr.city'
    expect(item['addr.city']).toBeUndefined();
  });

  it('SET addr.city = :v auto-creates addr map when missing', async () => {
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'SET addr.city = :v',
      expressionAttributeValues: { ':v': { S: 'Boston' } },
    });
    const item = (await getItem(store, { tableName: 'posts', key })).item!;
    expect(item['addr']).toBeDefined();
    expect((item['addr'] as { M: Record<string, unknown> }).M['city']).toEqual({ S: 'Boston' });
  });

  it('SET addr.city = :v where addr is a string → ValidationException', async () => {
    await putItem(store, {
      tableName: 'posts',
      item: { roomId: { S: 'r1' }, postId: { S: 'p1' }, addr: { S: 'flat' } },
    });
    await expect(async () =>
      updateItem(store, {
        tableName: 'posts', key,
        updateExpression: 'SET addr.city = :v',
        expressionAttributeValues: { ':v': { S: 'fail' } },
      })
    ).rejects.toThrow(ValidationException);
  });

  it('REMOVE addr.city removes nested key; addr map remains', async () => {
    await putItem(store, {
      tableName: 'posts',
      item: {
        roomId: { S: 'r1' }, postId: { S: 'p1' },
        addr: { M: { city: { S: 'NYC' }, zip: { S: '10001' } } },
      },
    });
    await updateItem(store, {
      tableName: 'posts', key,
      updateExpression: 'REMOVE addr.city',
    });
    const item = (await getItem(store, { tableName: 'posts', key })).item!;
    const addrM = (item['addr'] as { M: Record<string, unknown> }).M;
    expect(addrM['city']).toBeUndefined();
    expect(addrM['zip']).toEqual({ S: '10001' });
  });

  it('REMOVE missing.path is a no-op (no error thrown)', () => {
    expect(() =>
      updateItem(store, { tableName: 'posts', key, updateExpression: 'REMOVE missing.path' })
    ).not.toThrow();
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// Bug fix: ADD BS+BS (binary set union) — Wave 8 missed this branch
// ─────────────────────────────────────────────────────────────────────────────
describe('ADD BS (binary set) union', () => {
  const bsKey = { roomId: { S: 'r1' }, postId: { S: 'p1' } };

  // BS elements are Uint8Array per the AttributeValue type
  const aBuf = new Uint8Array([0x61, 0x61, 0x61]); // 'aaa'
  const bBuf = new Uint8Array([0x62, 0x62, 0x62]); // 'bbb'
  const cBuf = new Uint8Array([0x63, 0x63, 0x63]); // 'ccc'

  it('ADD on a missing BS attribute initialises it (regression)', async () => {
    await updateItem(store, {
      tableName: 'posts',
      key: bsKey,
      updateExpression: 'ADD blobs :bs',
      expressionAttributeValues: { ':bs': { BS: [aBuf] } },
    });
    const item = (await getItem(store, { tableName: 'posts', key: bsKey })).item!;
    const bs = (item['blobs'] as { BS: Uint8Array[] }).BS;
    expect(bs).toHaveLength(1);
    expect(Buffer.from(bs[0]).equals(Buffer.from(aBuf))).toBe(true);
  });

  it('ADD on an existing BS merges with byte-wise deduplication', async () => {
    // Set initial BS attribute with two elements
    await updateItem(store, {
      tableName: 'posts',
      key: bsKey,
      updateExpression: 'ADD blobs :init',
      expressionAttributeValues: { ':init': { BS: [aBuf, bBuf] } },
    });

    // Union with a delta that includes one duplicate and one new element
    await updateItem(store, {
      tableName: 'posts',
      key: bsKey,
      updateExpression: 'ADD blobs :delta',
      expressionAttributeValues: { ':delta': { BS: [bBuf, cBuf] } },
    });

    const item = (await getItem(store, { tableName: 'posts', key: bsKey })).item!;
    const bs = (item['blobs'] as { BS: Uint8Array[] }).BS;
    // Should have exactly 3 distinct elements: aBuf, bBuf, cBuf
    expect(bs).toHaveLength(3);
    const asSortedHex = bs.map(u => Buffer.from(u).toString('hex')).sort();
    expect(asSortedHex).toEqual(
      [aBuf, bBuf, cBuf].map(u => Buffer.from(u).toString('hex')).sort()
    );
  });

  it('ADD BS+N throws ValidationException (type mismatch)', async () => {
    // First put a BS attribute
    await updateItem(store, {
      tableName: 'posts',
      key: bsKey,
      updateExpression: 'ADD blobs :init',
      expressionAttributeValues: { ':init': { BS: [aBuf] } },
    });
    // Now try to ADD a number to the BS attribute — should throw
    await expect(async () =>
      updateItem(store, {
        tableName: 'posts',
        key: bsKey,
        updateExpression: 'ADD blobs :n',
        expressionAttributeValues: { ':n': { N: '5' } },
      })
    ).rejects.toThrow(ValidationException);
  });
});

describe('UpdateItem condition on a missing item (DynamoDB semantics)', () => {
  const missing = { roomId: { S: 'r1' }, postId: { S: 'nope' } };
  it('attribute_exists(<key>) fails and creates nothing', async () => {
    expect(() => updateItem(store, {
      tableName: 'posts', key: missing, updateExpression: 'SET body = :b',
      conditionExpression: 'attribute_exists(roomId)', expressionAttributeValues: { ':b': { S: 'x' } },
    })).toThrow(ConditionalCheckFailedException);
    expect((await getItem(store, { tableName: 'posts', key: missing })).item).toBeUndefined();
  });
  it('attribute_not_exists(<key>) passes and creates the item', async () => {
    await updateItem(store, {
      tableName: 'posts', key: missing, updateExpression: 'SET body = :b',
      conditionExpression: 'attribute_not_exists(postId)', expressionAttributeValues: { ':b': { S: 'x' } },
    });
    expect((await getItem(store, { tableName: 'posts', key: missing })).item).toEqual({ ...missing, body: { S: 'x' } });
  });
  it('key equality fails on a missing item', async () => {
    expect(() => updateItem(store, {
      tableName: 'posts', key: missing, updateExpression: 'SET body = :b',
      conditionExpression: 'roomId = :r', expressionAttributeValues: { ':b': { S: 'x' }, ':r': { S: 'r1' } },
    })).toThrow(ConditionalCheckFailedException);
  });
});
