/**
 * Tests for the DDB resource tagging ops:
 *   - TagResource
 *   - UntagResource
 *   - ListTagsOfResource
 *
 * Coverage:
 *   - happy paths for all three
 *   - all four DDB validation rules: 50-tag cap, 128-char key cap, 256-char
 *     value cap, non-empty key
 *   - ListTagsOfResource pagination at the 10-tag boundary
 *   - DeleteTable drops a table's tags
 *   - ResourceArn parsing edge cases (malformed, wrong service, sub-resource,
 *     bare table/, etc.)
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { deleteTable } from '../src/operations/delete-table';
import {
  tagResource,
  untagResource,
  listTagsOfResource,
  parseTableArn,
  TAG_LIMITS,
} from '../src/operations/tags';
import { ValidationException, ResourceNotFoundException } from '../src/errors';

let store: ItemStore;
const ARN = 'arn:aws:dynamodb:local:000000000000:table/orders';

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, { tableName: 'orders', hashKey: { name: 'id', type: 'S' } });
});

describe('parseTableArn', () => {
  it('extracts the table name from a well-formed ARN', () => {
    expect(parseTableArn(ARN)).toBe('orders');
    expect(parseTableArn('arn:aws:dynamodb:us-east-1:123456789012:table/foo-bar.baz_1')).toBe(
      'foo-bar.baz_1',
    );
  });

  it.each([
    [undefined, 'must be a non-empty string'],
    [null, 'must be a non-empty string'],
    ['', 'must be a non-empty string'],
    [42, 'must be a non-empty string'],
    ['arn:aws:s3:::my-bucket', 'is not a valid DynamoDB table ARN'],
    ['arn:aws:dynamodb:local:000000000000:table/', 'must be of the form'],
    ['arn:aws:dynamodb:local:000000000000:table/orders/stream/2026', 'must be of the form'],
    ['arn:aws:dynamodb:local:000000000000:index/foo', 'must reference a table resource'],
    ['arn:aws:dynamodb:local:000000000000', 'is not a valid DynamoDB table ARN'],
    ['not-an-arn', 'is not a valid DynamoDB table ARN'],
  ])('rejects malformed ARN %p', (input, fragment) => {
    expect(() => parseTableArn(input as unknown)).toThrowError(fragment as string);
    expect(() => parseTableArn(input as unknown)).toThrow(ValidationException);
  });
});

describe('TagResource', () => {
  it('adds tags to a table (happy path)', async () => {
    const out = await tagResource(store, {
      ResourceArn: ARN,
      Tags: [
        { Key: 'env', Value: 'prod' },
        { Key: 'team', Value: 'platform' },
      ],
    });
    expect(out).toEqual({});
    expect(store.listTags('orders')).toEqual([
      ['env', 'prod'],
      ['team', 'platform'],
    ]);
  });

  it('overwrites a tag value when the same key is set twice', async () => {
    await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'env', Value: 'dev' }] });
    await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'env', Value: 'prod' }] });
    expect(store.listTags('orders')).toEqual([['env', 'prod']]);
  });

  it('accepts an empty Tags array as a no-op', async () => {
    expect(await tagResource(store, { ResourceArn: ARN, Tags: [] })).toEqual({});
    expect(store.listTags('orders')).toEqual([]);
  });

  it('throws ResourceNotFoundException when the table is missing', async () => {
    await expect(async () =>
      await tagResource(store, {
        ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/missing',
        Tags: [{ Key: 'k', Value: 'v' }],
      }),
    ).rejects.toThrow(ResourceNotFoundException);
  });

  it('rejects when Tags is not an array', async () => {
    await expect(async () => await tagResource(store, { ResourceArn: ARN, Tags: 'nope' })).rejects.toThrow(
      /Tags must be an array/,
    );
  });

  // ---- Validation rule 1: empty key ---------------------------------------
  it('rejects an empty tag key', async () => {
    await expect(async () =>
      await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: '', Value: 'v' }] }),
    ).rejects.toThrow(/Key cannot be empty/);
  });

  // ---- Validation rule 2: key max length ----------------------------------
  it('rejects a tag key longer than 128 chars', async () => {
    const tooLong = 'k'.repeat(TAG_LIMITS.TAG_KEY_MAX_LEN + 1);
    await expect(async () =>
      await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: tooLong, Value: 'v' }] }),
    ).rejects.toThrow(/Key length/);
  });

  it('accepts a tag key at the 128-char limit', async () => {
    const exactly = 'k'.repeat(TAG_LIMITS.TAG_KEY_MAX_LEN);
    await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: exactly, Value: 'v' }] });
  });

  // ---- Validation rule 3: value max length --------------------------------
  it('rejects a tag value longer than 256 chars', async () => {
    const tooLong = 'v'.repeat(TAG_LIMITS.TAG_VALUE_MAX_LEN + 1);
    await expect(async () =>
      await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k', Value: tooLong }] }),
    ).rejects.toThrow(/Value length/);
  });

  it('accepts a tag value at the 256-char limit', async () => {
    const exactly = 'v'.repeat(TAG_LIMITS.TAG_VALUE_MAX_LEN);
    await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k', Value: exactly }] });
  });

  // ---- Validation rule 4: 50-tag cap --------------------------------------
  it('rejects when the table would exceed 50 tags', async () => {
    const fifty = Array.from({ length: TAG_LIMITS.MAX_TAGS_PER_TABLE }, (_, i) => ({
      Key: `k${i}`,
      Value: `v${i}`,
    }));
    await tagResource(store, { ResourceArn: ARN, Tags: fifty });
    expect(store.listTags('orders').length).toBe(TAG_LIMITS.MAX_TAGS_PER_TABLE);
    await expect(async () =>
      await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'one-too-many', Value: 'v' }] }),
    ).rejects.toThrow(/exceeds the maximum/);
  });

  it('overwriting an existing key does NOT count toward the 50-tag cap', async () => {
    const fifty = Array.from({ length: TAG_LIMITS.MAX_TAGS_PER_TABLE }, (_, i) => ({
      Key: `k${i}`,
      Value: `v${i}`,
    }));
    await tagResource(store, { ResourceArn: ARN, Tags: fifty });
    // Overwrite an existing key — should succeed.
    await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k0', Value: 'updated' }] });
    const tags = store.listTags('orders');
    expect(tags.length).toBe(TAG_LIMITS.MAX_TAGS_PER_TABLE);
    expect(tags.find(([k]) => k === 'k0')?.[1]).toBe('updated');
  });

  it('is all-or-nothing: a bad entry leaves earlier entries unapplied', async () => {
    await expect(async () =>
      await tagResource(store, {
        ResourceArn: ARN,
        Tags: [
          { Key: 'good1', Value: 'v' },
          { Key: 'good2', Value: 'v' },
          { Key: '', Value: 'v' }, // bad
        ],
      }),
    ).rejects.toThrow(ValidationException);
    expect(store.listTags('orders')).toEqual([]);
  });

  it('rejects a non-string key', async () => {
    await expect(async () =>
      await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 42, Value: 'v' } as any] }),
    ).rejects.toThrow(/Key must be a string/);
  });

  it('rejects a non-string value', async () => {
    await expect(async () =>
      await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k', Value: 42 } as any] }),
    ).rejects.toThrow(/Value must be a string/);
  });
});

describe('UntagResource', () => {
  beforeEach(async () => {
    await tagResource(store, {
      ResourceArn: ARN,
      Tags: [
        { Key: 'env', Value: 'prod' },
        { Key: 'team', Value: 'platform' },
        { Key: 'cost', Value: '42' },
      ],
    });
  });

  it('removes the listed keys (happy path)', async () => {
    const out = await untagResource(store, { ResourceArn: ARN, TagKeys: ['env', 'cost'] });
    expect(out).toEqual({});
    expect(store.listTags('orders')).toEqual([['team', 'platform']]);
  });

  it('silently ignores unknown keys', async () => {
    await untagResource(store, { ResourceArn: ARN, TagKeys: ['no-such-tag'] });
    expect(store.listTags('orders').length).toBe(3);
  });

  it('accepts an empty TagKeys array', async () => {
    expect(await untagResource(store, { ResourceArn: ARN, TagKeys: [] })).toEqual({});
    expect(store.listTags('orders').length).toBe(3);
  });

  it('throws when TagKeys is not an array', async () => {
    await expect(async () => await untagResource(store, { ResourceArn: ARN, TagKeys: 'env' })).rejects.toThrow(
      /TagKeys must be an array/,
    );
  });

  it('rejects an empty key inside TagKeys', async () => {
    await expect(async () => await untagResource(store, { ResourceArn: ARN, TagKeys: [''] })).rejects.toThrow(
      /cannot be empty/,
    );
  });

  it('rejects a non-string key inside TagKeys', async () => {
    await expect(async () => await untagResource(store, { ResourceArn: ARN, TagKeys: [42] as any })).rejects.toThrow(
      /must be a string/,
    );
  });

  it('throws ResourceNotFoundException for an unknown table', async () => {
    await expect(async () =>
      await untagResource(store, {
        ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/missing',
        TagKeys: ['env'],
      }),
    ).rejects.toThrow(ResourceNotFoundException);
  });
});

describe('ListTagsOfResource', () => {
  it('returns an empty Tags list when no tags are set', async () => {
    const out = await listTagsOfResource(store, { ResourceArn: ARN }) as any;
    expect(out.Tags).toEqual([]);
    expect(out.NextToken).toBeUndefined();
  });

  it('returns all tags in one page when count <= 10', async () => {
    const five = Array.from({ length: 5 }, (_, i) => ({ Key: `k${i}`, Value: `v${i}` }));
    await tagResource(store, { ResourceArn: ARN, Tags: five });
    const out = await listTagsOfResource(store, { ResourceArn: ARN }) as any;
    expect(out.Tags.length).toBe(5);
    expect(out.NextToken).toBeUndefined();
  });

  it('paginates at 10 tags per page (>10 tags)', async () => {
    // Insert 23 tags — should yield pages of 10, 10, 3.
    const tags = Array.from({ length: 23 }, (_, i) => ({
      Key: `k${String(i).padStart(2, '0')}`,
      Value: `v${i}`,
    }));
    await tagResource(store, { ResourceArn: ARN, Tags: tags });

    const page1 = await listTagsOfResource(store, { ResourceArn: ARN }) as any;
    expect(page1.Tags.length).toBe(TAG_LIMITS.LIST_TAGS_PAGE_SIZE);
    expect(page1.NextToken).toBeDefined();
    expect(page1.Tags[0].Key).toBe('k00');
    expect(page1.Tags[9].Key).toBe('k09');

    const page2 = await listTagsOfResource(store, {
      ResourceArn: ARN,
      NextToken: page1.NextToken,
    }) as any;
    expect(page2.Tags.length).toBe(TAG_LIMITS.LIST_TAGS_PAGE_SIZE);
    expect(page2.NextToken).toBeDefined();
    expect(page2.Tags[0].Key).toBe('k10');
    expect(page2.Tags[9].Key).toBe('k19');

    const page3 = await listTagsOfResource(store, {
      ResourceArn: ARN,
      NextToken: page2.NextToken,
    }) as any;
    expect(page3.Tags.length).toBe(3);
    expect(page3.NextToken).toBeUndefined();
    expect(page3.Tags.map((t: any) => t.Key)).toEqual(['k20', 'k21', 'k22']);
  });

  it('paginates exactly at the 10-tag boundary without an extra empty page', async () => {
    const ten = Array.from({ length: 10 }, (_, i) => ({ Key: `k${i}`, Value: `v${i}` }));
    await tagResource(store, { ResourceArn: ARN, Tags: ten });
    const out = await listTagsOfResource(store, { ResourceArn: ARN }) as any;
    expect(out.Tags.length).toBe(10);
    // Exactly-at-boundary: no NextToken, since there's nothing more to read.
    expect(out.NextToken).toBeUndefined();
  });

  it('rejects a malformed NextToken', async () => {
    await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k', Value: 'v' }] });
    await expect(async () =>
      await listTagsOfResource(store, { ResourceArn: ARN, NextToken: 'abc' }),
    ).rejects.toThrow(ValidationException);
    await expect(async () =>
      await listTagsOfResource(store, { ResourceArn: ARN, NextToken: '-1' }),
    ).rejects.toThrow(ValidationException);
    await expect(async () =>
      await listTagsOfResource(store, { ResourceArn: ARN, NextToken: '99' }),
    ).rejects.toThrow(ValidationException);
    await expect(async () =>
      await listTagsOfResource(store, { ResourceArn: ARN, NextToken: 42 as any }),
    ).rejects.toThrow(/NextToken must be a string/);
  });

  it('throws ResourceNotFoundException for an unknown table', async () => {
    await expect(async () =>
      await listTagsOfResource(store, {
        ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/missing',
      }),
    ).rejects.toThrow(ResourceNotFoundException);
  });
});

describe('DeleteTable interaction', () => {
  it('drops all tags when the table is deleted', async () => {
    await tagResource(store, {
      ResourceArn: ARN,
      Tags: [
        { Key: 'env', Value: 'prod' },
        { Key: 'team', Value: 'platform' },
      ],
    });
    await deleteTable(store, { tableName: 'orders' });
    // Re-create the table — tags must NOT survive.
    await createTable(store, { tableName: 'orders', hashKey: { name: 'id', type: 'S' } });
    expect(store.listTags('orders')).toEqual([]);
  });

  it('listTags throws ResourceNotFoundException after delete (before recreate)', async () => {
    await tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'env', Value: 'prod' }] });
    await deleteTable(store, { tableName: 'orders' });
    expect(() => store.listTags('orders')).toThrow(ResourceNotFoundException);
  });
});
