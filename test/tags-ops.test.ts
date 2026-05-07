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

beforeEach(() => {
  store = new ItemStore();
  createTable(store, { tableName: 'orders', hashKey: { name: 'id', type: 'S' } });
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
  it('adds tags to a table (happy path)', () => {
    const out = tagResource(store, {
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

  it('overwrites a tag value when the same key is set twice', () => {
    tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'env', Value: 'dev' }] });
    tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'env', Value: 'prod' }] });
    expect(store.listTags('orders')).toEqual([['env', 'prod']]);
  });

  it('accepts an empty Tags array as a no-op', () => {
    expect(tagResource(store, { ResourceArn: ARN, Tags: [] })).toEqual({});
    expect(store.listTags('orders')).toEqual([]);
  });

  it('throws ResourceNotFoundException when the table is missing', () => {
    expect(() =>
      tagResource(store, {
        ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/missing',
        Tags: [{ Key: 'k', Value: 'v' }],
      }),
    ).toThrow(ResourceNotFoundException);
  });

  it('rejects when Tags is not an array', () => {
    expect(() => tagResource(store, { ResourceArn: ARN, Tags: 'nope' })).toThrow(
      /Tags must be an array/,
    );
  });

  // ---- Validation rule 1: empty key ---------------------------------------
  it('rejects an empty tag key', () => {
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: '', Value: 'v' }] }),
    ).toThrow(/Key cannot be empty/);
  });

  // ---- Validation rule 2: key max length ----------------------------------
  it('rejects a tag key longer than 128 chars', () => {
    const tooLong = 'k'.repeat(TAG_LIMITS.TAG_KEY_MAX_LEN + 1);
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: tooLong, Value: 'v' }] }),
    ).toThrow(/Key length/);
  });

  it('accepts a tag key at the 128-char limit', () => {
    const exactly = 'k'.repeat(TAG_LIMITS.TAG_KEY_MAX_LEN);
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: exactly, Value: 'v' }] }),
    ).not.toThrow();
  });

  // ---- Validation rule 3: value max length --------------------------------
  it('rejects a tag value longer than 256 chars', () => {
    const tooLong = 'v'.repeat(TAG_LIMITS.TAG_VALUE_MAX_LEN + 1);
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k', Value: tooLong }] }),
    ).toThrow(/Value length/);
  });

  it('accepts a tag value at the 256-char limit', () => {
    const exactly = 'v'.repeat(TAG_LIMITS.TAG_VALUE_MAX_LEN);
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k', Value: exactly }] }),
    ).not.toThrow();
  });

  // ---- Validation rule 4: 50-tag cap --------------------------------------
  it('rejects when the table would exceed 50 tags', () => {
    const fifty = Array.from({ length: TAG_LIMITS.MAX_TAGS_PER_TABLE }, (_, i) => ({
      Key: `k${i}`,
      Value: `v${i}`,
    }));
    tagResource(store, { ResourceArn: ARN, Tags: fifty });
    expect(store.listTags('orders').length).toBe(TAG_LIMITS.MAX_TAGS_PER_TABLE);
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'one-too-many', Value: 'v' }] }),
    ).toThrow(/exceeds the maximum/);
  });

  it('overwriting an existing key does NOT count toward the 50-tag cap', () => {
    const fifty = Array.from({ length: TAG_LIMITS.MAX_TAGS_PER_TABLE }, (_, i) => ({
      Key: `k${i}`,
      Value: `v${i}`,
    }));
    tagResource(store, { ResourceArn: ARN, Tags: fifty });
    // Overwrite an existing key — should succeed.
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k0', Value: 'updated' }] }),
    ).not.toThrow();
    const tags = store.listTags('orders');
    expect(tags.length).toBe(TAG_LIMITS.MAX_TAGS_PER_TABLE);
    expect(tags.find(([k]) => k === 'k0')?.[1]).toBe('updated');
  });

  it('is all-or-nothing: a bad entry leaves earlier entries unapplied', () => {
    expect(() =>
      tagResource(store, {
        ResourceArn: ARN,
        Tags: [
          { Key: 'good1', Value: 'v' },
          { Key: 'good2', Value: 'v' },
          { Key: '', Value: 'v' }, // bad
        ],
      }),
    ).toThrow(ValidationException);
    expect(store.listTags('orders')).toEqual([]);
  });

  it('rejects a non-string key', () => {
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 42, Value: 'v' } as any] }),
    ).toThrow(/Key must be a string/);
  });

  it('rejects a non-string value', () => {
    expect(() =>
      tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k', Value: 42 } as any] }),
    ).toThrow(/Value must be a string/);
  });
});

describe('UntagResource', () => {
  beforeEach(() => {
    tagResource(store, {
      ResourceArn: ARN,
      Tags: [
        { Key: 'env', Value: 'prod' },
        { Key: 'team', Value: 'platform' },
        { Key: 'cost', Value: '42' },
      ],
    });
  });

  it('removes the listed keys (happy path)', () => {
    const out = untagResource(store, { ResourceArn: ARN, TagKeys: ['env', 'cost'] });
    expect(out).toEqual({});
    expect(store.listTags('orders')).toEqual([['team', 'platform']]);
  });

  it('silently ignores unknown keys', () => {
    untagResource(store, { ResourceArn: ARN, TagKeys: ['no-such-tag'] });
    expect(store.listTags('orders').length).toBe(3);
  });

  it('accepts an empty TagKeys array', () => {
    expect(untagResource(store, { ResourceArn: ARN, TagKeys: [] })).toEqual({});
    expect(store.listTags('orders').length).toBe(3);
  });

  it('throws when TagKeys is not an array', () => {
    expect(() => untagResource(store, { ResourceArn: ARN, TagKeys: 'env' })).toThrow(
      /TagKeys must be an array/,
    );
  });

  it('rejects an empty key inside TagKeys', () => {
    expect(() => untagResource(store, { ResourceArn: ARN, TagKeys: [''] })).toThrow(
      /cannot be empty/,
    );
  });

  it('rejects a non-string key inside TagKeys', () => {
    expect(() => untagResource(store, { ResourceArn: ARN, TagKeys: [42] as any })).toThrow(
      /must be a string/,
    );
  });

  it('throws ResourceNotFoundException for an unknown table', () => {
    expect(() =>
      untagResource(store, {
        ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/missing',
        TagKeys: ['env'],
      }),
    ).toThrow(ResourceNotFoundException);
  });
});

describe('ListTagsOfResource', () => {
  it('returns an empty Tags list when no tags are set', () => {
    const out = listTagsOfResource(store, { ResourceArn: ARN }) as any;
    expect(out.Tags).toEqual([]);
    expect(out.NextToken).toBeUndefined();
  });

  it('returns all tags in one page when count <= 10', () => {
    const five = Array.from({ length: 5 }, (_, i) => ({ Key: `k${i}`, Value: `v${i}` }));
    tagResource(store, { ResourceArn: ARN, Tags: five });
    const out = listTagsOfResource(store, { ResourceArn: ARN }) as any;
    expect(out.Tags.length).toBe(5);
    expect(out.NextToken).toBeUndefined();
  });

  it('paginates at 10 tags per page (>10 tags)', () => {
    // Insert 23 tags — should yield pages of 10, 10, 3.
    const tags = Array.from({ length: 23 }, (_, i) => ({
      Key: `k${String(i).padStart(2, '0')}`,
      Value: `v${i}`,
    }));
    tagResource(store, { ResourceArn: ARN, Tags: tags });

    const page1 = listTagsOfResource(store, { ResourceArn: ARN }) as any;
    expect(page1.Tags.length).toBe(TAG_LIMITS.LIST_TAGS_PAGE_SIZE);
    expect(page1.NextToken).toBeDefined();
    expect(page1.Tags[0].Key).toBe('k00');
    expect(page1.Tags[9].Key).toBe('k09');

    const page2 = listTagsOfResource(store, {
      ResourceArn: ARN,
      NextToken: page1.NextToken,
    }) as any;
    expect(page2.Tags.length).toBe(TAG_LIMITS.LIST_TAGS_PAGE_SIZE);
    expect(page2.NextToken).toBeDefined();
    expect(page2.Tags[0].Key).toBe('k10');
    expect(page2.Tags[9].Key).toBe('k19');

    const page3 = listTagsOfResource(store, {
      ResourceArn: ARN,
      NextToken: page2.NextToken,
    }) as any;
    expect(page3.Tags.length).toBe(3);
    expect(page3.NextToken).toBeUndefined();
    expect(page3.Tags.map((t: any) => t.Key)).toEqual(['k20', 'k21', 'k22']);
  });

  it('paginates exactly at the 10-tag boundary without an extra empty page', () => {
    const ten = Array.from({ length: 10 }, (_, i) => ({ Key: `k${i}`, Value: `v${i}` }));
    tagResource(store, { ResourceArn: ARN, Tags: ten });
    const out = listTagsOfResource(store, { ResourceArn: ARN }) as any;
    expect(out.Tags.length).toBe(10);
    // Exactly-at-boundary: no NextToken, since there's nothing more to read.
    expect(out.NextToken).toBeUndefined();
  });

  it('rejects a malformed NextToken', () => {
    tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'k', Value: 'v' }] });
    expect(() =>
      listTagsOfResource(store, { ResourceArn: ARN, NextToken: 'abc' }),
    ).toThrow(ValidationException);
    expect(() =>
      listTagsOfResource(store, { ResourceArn: ARN, NextToken: '-1' }),
    ).toThrow(ValidationException);
    expect(() =>
      listTagsOfResource(store, { ResourceArn: ARN, NextToken: '99' }),
    ).toThrow(ValidationException);
    expect(() =>
      listTagsOfResource(store, { ResourceArn: ARN, NextToken: 42 as any }),
    ).toThrow(/NextToken must be a string/);
  });

  it('throws ResourceNotFoundException for an unknown table', () => {
    expect(() =>
      listTagsOfResource(store, {
        ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/missing',
      }),
    ).toThrow(ResourceNotFoundException);
  });
});

describe('DeleteTable interaction', () => {
  it('drops all tags when the table is deleted', () => {
    tagResource(store, {
      ResourceArn: ARN,
      Tags: [
        { Key: 'env', Value: 'prod' },
        { Key: 'team', Value: 'platform' },
      ],
    });
    deleteTable(store, { tableName: 'orders' });
    // Re-create the table — tags must NOT survive.
    createTable(store, { tableName: 'orders', hashKey: { name: 'id', type: 'S' } });
    expect(store.listTags('orders')).toEqual([]);
  });

  it('listTags throws ResourceNotFoundException after delete (before recreate)', () => {
    tagResource(store, { ResourceArn: ARN, Tags: [{ Key: 'env', Value: 'prod' }] });
    deleteTable(store, { tableName: 'orders' });
    expect(() => store.listTags('orders')).toThrow(ResourceNotFoundException);
  });
});
