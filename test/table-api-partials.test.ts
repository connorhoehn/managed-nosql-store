/**
 * CreateTable/UpdateTable previously-PARTIAL field coverage.
 *
 * Locks down end-to-end wire support for:
 *   - Tags on CreateTable (applied to ListTagsOfResource).
 *   - DeletionProtectionEnabled (CreateTable accepts; DeleteTable refuses
 *     while on; UpdateTable can toggle off).
 *   - TableClass (CreateTable accepts; DescribeTable echoes; UpdateTable
 *     can change).
 *   - SSESpecification (CreateTable accepts; DescribeTable echoes — no
 *     actual encryption performed, by design).
 *   - StreamSpecification on UpdateTable (enable/disable streams after
 *     table creation).
 */
import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { dispatch } from '../src/server/handlers';

let store: ItemStore;

beforeEach(() => {
  store = new ItemStore();
});

async function call(target: string, body: Record<string, unknown>) {
  return dispatch(store, target, body);
}

describe('CreateTable: Tags', () => {
  it('applies tags from CreateTable input; ListTagsOfResource sees them', async () => {
    const res = await call('CreateTable', {
      TableName: 'tagged',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      Tags: [
        { Key: 'env', Value: 'prod' },
        { Key: 'team', Value: 'platform' },
      ],
    });
    expect(res.status).toBe(200);

    const tags = await call('ListTagsOfResource', {
      ResourceArn: 'arn:aws:dynamodb:local:000000000000:table/tagged',
    });
    expect(tags.status).toBe(200);
    const body = tags.body as { Tags: Array<{ Key: string; Value: string }> };
    const tagMap = Object.fromEntries(body.Tags.map(t => [t.Key, t.Value]));
    expect(tagMap.env).toBe('prod');
    expect(tagMap.team).toBe('platform');
  });
});

describe('CreateTable + DeleteTable: DeletionProtectionEnabled', () => {
  async function createWithProtection(enabled: boolean) {
    return call('CreateTable', {
      TableName: 'protected',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      DeletionProtectionEnabled: enabled,
    });
  }

  it('rejects DeleteTable when protection is on', async () => {
    await createWithProtection(true);
    const desc = await call('DescribeTable', { TableName: 'protected' });
    expect(desc.status).toBe(200);
    expect((desc.body as { Table: { DeletionProtectionEnabled?: boolean } }).Table.DeletionProtectionEnabled).toBe(true);

    const del = await call('DeleteTable', { TableName: 'protected' });
    expect(del.status).toBe(400);
    expect((del.body as { __type: string }).__type).toBe('ResourceInUseException');
    expect((del.body as { message: string }).message).toMatch(/DeletionProtection is enabled/);
  });

  it('allows DeleteTable after UpdateTable turns protection off', async () => {
    await createWithProtection(true);

    const upd = await call('UpdateTable', {
      TableName: 'protected',
      DeletionProtectionEnabled: false,
    });
    expect(upd.status).toBe(200);

    const del = await call('DeleteTable', { TableName: 'protected' });
    expect(del.status).toBe(200);
  });

  it('DeleteTable succeeds when protection is unset (default)', async () => {
    await createWithProtection(false);
    const del = await call('DeleteTable', { TableName: 'protected' });
    expect(del.status).toBe(200);
  });
});

describe('CreateTable + UpdateTable: TableClass', () => {
  it('round-trips Standard-IA via CreateTable → DescribeTable', async () => {
    const res = await call('CreateTable', {
      TableName: 'iatable',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      TableClass: 'STANDARD_INFREQUENT_ACCESS',
    });
    expect(res.status).toBe(200);

    const desc = await call('DescribeTable', { TableName: 'iatable' });
    expect(desc.status).toBe(200);
    const summary = (desc.body as { Table: { TableClassSummary?: { TableClass: string } } }).Table.TableClassSummary;
    expect(summary?.TableClass).toBe('STANDARD_INFREQUENT_ACCESS');
  });

  it('UpdateTable can change the table class', async () => {
    await call('CreateTable', {
      TableName: 'mut',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      TableClass: 'STANDARD',
    });
    await call('UpdateTable', {
      TableName: 'mut',
      TableClass: 'STANDARD_INFREQUENT_ACCESS',
    });
    const desc = await call('DescribeTable', { TableName: 'mut' });
    const summary = (desc.body as { Table: { TableClassSummary?: { TableClass: string } } }).Table.TableClassSummary;
    expect(summary?.TableClass).toBe('STANDARD_INFREQUENT_ACCESS');
  });
});

describe('CreateTable: SSESpecification', () => {
  it('echoes SSE description via DescribeTable', async () => {
    const res = await call('CreateTable', {
      TableName: 'enc',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      SSESpecification: { Enabled: true, SSEType: 'KMS', KMSMasterKeyId: 'alias/test' },
    });
    expect(res.status).toBe(200);

    const desc = await call('DescribeTable', { TableName: 'enc' });
    const sse = (desc.body as { Table: { SSEDescription?: { Status: string; SSEType?: string; KMSMasterKeyArn?: string } } }).Table.SSEDescription;
    expect(sse?.Status).toBe('ENABLED');
    expect(sse?.SSEType).toBe('KMS');
    expect(sse?.KMSMasterKeyArn).toBe('alias/test');
  });

  it('Enabled=false omits SSEDescription', async () => {
    await call('CreateTable', {
      TableName: 'noenc',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      SSESpecification: { Enabled: false },
    });
    const desc = await call('DescribeTable', { TableName: 'noenc' });
    expect((desc.body as { Table: { SSEDescription?: unknown } }).Table.SSEDescription).toBeUndefined();
  });
});

describe('UpdateTable: StreamSpecification toggle', () => {
  beforeEach(async () => {
    await call('CreateTable', {
      TableName: 'streamtest',
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
    });
  });

  it('UpdateTable can enable streams after creation', async () => {
    const before = await call('DescribeTable', { TableName: 'streamtest' });
    expect((before.body as { Table: { StreamSpecification?: unknown } }).Table.StreamSpecification).toBeUndefined();

    await call('UpdateTable', {
      TableName: 'streamtest',
      StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' },
    });

    const after = await call('DescribeTable', { TableName: 'streamtest' });
    const ss = (after.body as { Table: { StreamSpecification?: { StreamEnabled: boolean; StreamViewType: string } } }).Table.StreamSpecification;
    expect(ss?.StreamEnabled).toBe(true);
    expect(ss?.StreamViewType).toBe('NEW_AND_OLD_IMAGES');

    // ListStreams sees the new stream.
    const ls = await call('ListStreams', { TableName: 'streamtest' });
    const streams = (ls.body as { Streams: Array<{ TableName: string }> }).Streams;
    expect(streams.find(s => s.TableName === 'streamtest')).toBeDefined();
  });

  it('UpdateTable can disable streams', async () => {
    await call('UpdateTable', {
      TableName: 'streamtest',
      StreamSpecification: { StreamEnabled: true, StreamViewType: 'KEYS_ONLY' },
    });
    await call('UpdateTable', {
      TableName: 'streamtest',
      StreamSpecification: { StreamEnabled: false },
    });
    const desc = await call('DescribeTable', { TableName: 'streamtest' });
    expect((desc.body as { Table: { StreamSpecification?: unknown } }).Table.StreamSpecification).toBeUndefined();
    const ls = await call('ListStreams', { TableName: 'streamtest' });
    const streams = (ls.body as { Streams: Array<{ TableName: string }> }).Streams;
    expect(streams.find(s => s.TableName === 'streamtest')).toBeUndefined();
  });
});
