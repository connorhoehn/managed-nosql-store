import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { updateTable } from '../src/operations/update-table';
import { ResourceInUseException, ResourceNotFoundException, ValidationException } from '../src/errors';

let store: ItemStore;

beforeEach(async () => {
  store = new ItemStore();
  await createTable(store, {
    tableName: 'foo',
    hashKey: { name: 'id', type: 'S' },
  });
});

describe('UpdateTable operation', () => {
  it('adds a GSI and backfills existing items', async () => {
    await putItem(store, { tableName: 'foo', item: { id: { S: '1' }, gk: { S: 'a' }, v: { S: 'x' } } });
    await putItem(store, { tableName: 'foo', item: { id: { S: '2' }, gk: { S: 'a' }, v: { S: 'y' } } });

    const out = await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{
        Create: { indexName: 'gsi1', hashKey: { name: 'gk', type: 'S' }, projection: 'ALL' },
      }],
    });

    expect(out.tableDescription.tableStatus).toBe('UPDATING');
    expect(out.tableDescription.gsis?.map(g => g.indexName)).toContain('gsi1');

    const items = store.queryGSI('foo', 'gsi1', { S: 'a' });
    expect(items).toHaveLength(2);
  });

  it('removes a GSI', async () => {
    await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{ Create: { indexName: 'gsi1', hashKey: { name: 'gk', type: 'S' }, projection: 'ALL' } }],
    });
    const out = await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{ Delete: { indexName: 'gsi1' } }],
    });
    expect(out.tableDescription.gsis ?? []).toHaveLength(0);
    expect(() => store.queryGSI('foo', 'gsi1', { S: 'a' })).toThrow();
  });

  it('rejects creating a GSI that already exists', async () => {
    await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{ Create: { indexName: 'gsi1', hashKey: { name: 'gk', type: 'S' }, projection: 'ALL' } }],
    });
    await expect(async () => await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{ Create: { indexName: 'gsi1', hashKey: { name: 'gk', type: 'S' }, projection: 'ALL' } }],
    })).rejects.toThrow(ResourceInUseException);
  });

  it('rejects deleting a GSI that does not exist', async () => {
    await expect(async () => await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{ Delete: { indexName: 'gsi-nope' } }],
    })).rejects.toThrow(ResourceNotFoundException);
  });

  it('rejects an update with both Create and Delete', async () => {
    await expect(async () => await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{
        Create: { indexName: 'gsi1', hashKey: { name: 'gk', type: 'S' } },
        Delete: { indexName: 'gsi2' },
      }],
    })).rejects.toThrow(ValidationException);
  });

  it('rejects an empty update entry', async () => {
    await expect(async () => await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{}],
    })).rejects.toThrow(ValidationException);
  });

  it('accepts GSIUpdate.Update on a PPR table (silently, AWS behavior)', async () => {
    // foo is created without explicit billing mode → PAY_PER_REQUEST (default).
    // AWS itself ignores ProvisionedThroughput on GSI.Update under PPR, so we do too.
    const out = await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{ Update: { indexName: 'gsi1' } }],
    });
    expect(out.tableDescription.tableStatus).toBe('UPDATING');
  });

  it('rejects GSIUpdate.Update on a PROVISIONED table', async () => {
    store = new ItemStore();
    await createTable(store, {
      tableName: 'prov',
      hashKey: { name: 'id', type: 'S' },
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 5 },
    });
    await expect(async () => await updateTable(store, {
      tableName: 'prov',
      gsiUpdates: [{ Update: { indexName: 'gsi1' } }],
    })).rejects.toThrow(/not supported.*provisioned throughput/);
  });

  it('rejects exceeding the 20-GSI limit', async () => {
    const updates = Array.from({ length: 21 }, (_, i) => ({
      Create: {
        indexName: `gsi-${i}`,
        hashKey: { name: `gk${i}`, type: 'S' as const },
        projection: 'ALL' as const,
      },
    }));
    await expect(async () => await updateTable(store, { tableName: 'foo', gsiUpdates: updates })).rejects.toThrow(ValidationException);
  });

  it('throws ResourceNotFoundException for missing table', async () => {
    await expect(async () => await updateTable(store, { tableName: 'nope', gsiUpdates: [] })).rejects.toThrow(ResourceNotFoundException);
  });

  it('handles INCLUDE projection on Create', async () => {
    await putItem(store, { tableName: 'foo', item: { id: { S: '1' }, gk: { S: 'a' }, extra: { S: 'kept' }, omitted: { S: 'no' } } });
    await updateTable(store, {
      tableName: 'foo',
      gsiUpdates: [{
        Create: { indexName: 'gsi1', hashKey: { name: 'gk', type: 'S' }, projection: { INCLUDE: ['extra'] } },
      }],
    });
    const items = store.queryGSI('foo', 'gsi1', { S: 'a' });
    expect(items[0]['extra']).toEqual({ S: 'kept' });
    expect(items[0]['omitted']).toBeUndefined();
  });
});

describe('UpdateTable HTTP wire shape', () => {
  it('end-to-end through dispatcher', async () => {
    const { HttpServer } = await import('../src/server/HttpServer');
    const http = await import('http');

    const srv = new HttpServer(undefined, { port: 0 });
    await srv.start();
    const addr = (srv as any).server.address();
    const baseUrl = `http://127.0.0.1:${addr.port}`;

    const post = (target: string, body: object): Promise<{ status: number; data: any }> =>
      new Promise((resolve, reject) => {
        const payload = JSON.stringify(body);
        const url = new URL(baseUrl);
        const req = http.request({
          hostname: url.hostname,
          port: parseInt(url.port),
          path: '/',
          method: 'POST',
          headers: {
            'Content-Type': 'application/x-amz-json-1.0',
            'X-Amz-Target': `DynamoDB_20120810.${target}`,
            'Content-Length': Buffer.byteLength(payload),
          },
        }, res => {
          let raw = '';
          res.on('data', d => { raw += d; });
          res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
        });
        req.on('error', reject);
        req.write(payload);
        req.end();
      });

    try {
      await post('CreateTable', {
        TableName: 'wire-foo',
        KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      });

      const create = await post('UpdateTable', {
        TableName: 'wire-foo',
        AttributeDefinitions: [{ AttributeName: 'gk', AttributeType: 'S' }],
        GlobalSecondaryIndexUpdates: [{
          Create: {
            IndexName: 'gsi1',
            KeySchema: [{ AttributeName: 'gk', KeyType: 'HASH' }],
            Projection: { ProjectionType: 'ALL' },
          },
        }],
      });
      expect(create.status).toBe(200);
      expect(create.data.TableDescription.GlobalSecondaryIndexes).toHaveLength(1);

      const drop = await post('UpdateTable', {
        TableName: 'wire-foo',
        GlobalSecondaryIndexUpdates: [{ Delete: { IndexName: 'gsi1' } }],
      });
      expect(drop.status).toBe(200);
      expect(drop.data.TableDescription.GlobalSecondaryIndexes).toHaveLength(0);

      const del = await post('DeleteTable', { TableName: 'wire-foo' });
      expect(del.status).toBe(200);
      expect(del.data.TableDescription.TableStatus).toBe('DELETING');

      const list = await post('ListTables', {});
      expect(list.data.TableNames).not.toContain('wire-foo');
    } finally {
      await srv.stop();
    }
  });

  it('wires DescribeTimeToLive and UpdateTimeToLive', async () => {
    const { HttpServer } = await import('../src/server/HttpServer');
    const http = await import('http');

    const srv = new HttpServer(undefined, { port: 0 });
    await srv.start();
    const addr = (srv as any).server.address();
    const baseUrl = `http://127.0.0.1:${addr.port}`;

    const post = (target: string, body: object): Promise<{ status: number; data: any }> =>
      new Promise((resolve, reject) => {
        const payload = JSON.stringify(body);
        const url = new URL(baseUrl);
        const req = http.request({
          hostname: url.hostname,
          port: parseInt(url.port),
          path: '/',
          method: 'POST',
          headers: {
            'Content-Type': 'application/x-amz-json-1.0',
            'X-Amz-Target': `DynamoDB_20120810.${target}`,
            'Content-Length': Buffer.byteLength(payload),
          },
        }, res => {
          let raw = '';
          res.on('data', d => { raw += d; });
          res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
        });
        req.on('error', reject);
        req.write(payload);
        req.end();
      });

    try {
      await post('CreateTable', {
        TableName: 'ttl-foo',
        KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      });

      const initial = await post('DescribeTimeToLive', { TableName: 'ttl-foo' });
      expect(initial.data.TimeToLiveDescription.TimeToLiveStatus).toBe('DISABLED');

      const enable = await post('UpdateTimeToLive', {
        TableName: 'ttl-foo',
        TimeToLiveSpecification: { Enabled: true, AttributeName: 'expiresAt' },
      });
      expect(enable.status).toBe(200);

      const after = await post('DescribeTimeToLive', { TableName: 'ttl-foo' });
      expect(after.data.TimeToLiveDescription.TimeToLiveStatus).toBe('ENABLED');
      expect(after.data.TimeToLiveDescription.AttributeName).toBe('expiresAt');
    } finally {
      await srv.stop();
    }
  });

  it('wires ListStreams, DescribeStream, GetShardIterator, GetRecords (both target prefixes)', async () => {
    const { HttpServer } = await import('../src/server/HttpServer');
    const http = await import('http');

    const srv = new HttpServer(undefined, { port: 0 });
    await srv.start();
    const addr = (srv as any).server.address();
    const baseUrl = `http://127.0.0.1:${addr.port}`;

    const post = (prefix: string, op: string, body: object): Promise<{ status: number; data: any }> =>
      new Promise((resolve, reject) => {
        const payload = JSON.stringify(body);
        const url = new URL(baseUrl);
        const req = http.request({
          hostname: url.hostname,
          port: parseInt(url.port),
          path: '/',
          method: 'POST',
          headers: {
            'Content-Type': 'application/x-amz-json-1.0',
            'X-Amz-Target': `${prefix}.${op}`,
            'Content-Length': Buffer.byteLength(payload),
          },
        }, res => {
          let raw = '';
          res.on('data', d => { raw += d; });
          res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
        });
        req.on('error', reject);
        req.write(payload);
        req.end();
      });

    try {
      await post('DynamoDB_20120810', 'CreateTable', {
        TableName: 'stream-foo',
        KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
        StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_AND_OLD_IMAGES' },
      });

      srv.itemStore.streams.enableStream('stream-foo', srv.itemStore.describeTable('stream-foo'));

      await post('DynamoDB_20120810', 'PutItem', {
        TableName: 'stream-foo',
        Item: { id: { S: '1' }, v: { S: 'a' } },
      });

      const list = await post('DynamoDBStreams_20120810', 'ListStreams', {});
      expect(list.status).toBe(200);
      expect(list.data.Streams.length).toBeGreaterThan(0);
      const arn = list.data.Streams[0].StreamArn;

      const desc = await post('DynamoDBStreams_20120810', 'DescribeStream', { StreamArn: arn });
      expect(desc.status).toBe(200);
      expect(desc.data.StreamDescription.TableName).toBe('stream-foo');
      const shardId = desc.data.StreamDescription.Shards[0].ShardId;

      const iter = await post('DynamoDBStreams_20120810', 'GetShardIterator', {
        StreamArn: arn,
        ShardId: shardId,
        ShardIteratorType: 'TRIM_HORIZON',
      });
      expect(iter.status).toBe(200);
      expect(iter.data.ShardIterator).toBeTruthy();

      const records = await post('DynamoDBStreams_20120810', 'GetRecords', {
        ShardIterator: iter.data.ShardIterator,
      });
      expect(records.status).toBe(200);
      expect(Array.isArray(records.data.Records)).toBe(true);
    } finally {
      await srv.stop();
    }
  });
});

// ─── UpdateTable.StreamSpecification tests (Item 7) ───────────────────────────

describe('UpdateTable StreamSpecification', () => {
  let streamStore: ItemStore;

  beforeEach(async () => {
    streamStore = new ItemStore();
    await createTable(streamStore, {
      tableName: 'ss-table',
      hashKey: { name: 'pk', type: 'S' },
    });
  });

  it('enables a stream on a table that has no stream', async () => {
    // Verify no stream yet
    expect(streamStore.describeTable('ss-table').streamEnabled).toBeFalsy();

    await updateTable(streamStore, {
      tableName: 'ss-table',
      streamSpecification: { streamEnabled: true, streamViewType: 'NEW_IMAGE' },
    });

    const schema = streamStore.describeTable('ss-table');
    expect(schema.streamEnabled).toBe(true);
    expect(schema.streamViewType).toBe('NEW_IMAGE');
    // StreamManager must have the stream ARN registered
    expect(streamStore.streams.getStreamArn('ss-table')).toBeDefined();
  });

  it('enabling a stream already enabled with the same view type is idempotent', async () => {
    await updateTable(streamStore, {
      tableName: 'ss-table',
      streamSpecification: { streamEnabled: true, streamViewType: 'KEYS_ONLY' },
    });
    // Second call — same view type, should not throw
    expect(() => updateTable(streamStore, {
      tableName: 'ss-table',
      streamSpecification: { streamEnabled: true, streamViewType: 'KEYS_ONLY' },
    })).not.toThrow();
  });

  it('enabling a stream already enabled with a different view type throws ValidationException', async () => {
    await updateTable(streamStore, {
      tableName: 'ss-table',
      streamSpecification: { streamEnabled: true, streamViewType: 'NEW_IMAGE' },
    });
    expect(() =>
      updateTable(streamStore, {
        tableName: 'ss-table',
        streamSpecification: { streamEnabled: true, streamViewType: 'OLD_IMAGE' },
      }),
    ).toThrow(ValidationException);
  });

  it('disabling a stream removes it from the schema and the StreamManager', async () => {
    await updateTable(streamStore, {
      tableName: 'ss-table',
      streamSpecification: { streamEnabled: true, streamViewType: 'NEW_AND_OLD_IMAGES' },
    });
    expect(streamStore.describeTable('ss-table').streamEnabled).toBe(true);

    await updateTable(streamStore, {
      tableName: 'ss-table',
      streamSpecification: { streamEnabled: false },
    });

    const schema = streamStore.describeTable('ss-table');
    expect(schema.streamEnabled).toBeFalsy();
    expect(streamStore.streams.getStreamArn('ss-table')).toBeUndefined();
  });
});

describe('UpdateTable StreamSpecification HTTP wire shape', () => {
  it('enable stream via UpdateTable and verify DescribeTable reflects it', async () => {
    const { HttpServer } = await import('../src/server/HttpServer');
    const http = await import('http');

    const srv = new HttpServer(undefined, { port: 0 });
    await srv.start();
    const addr = (srv as any).server.address();
    const baseUrl = `http://127.0.0.1:${addr.port}`;

    const post = (target: string, body: object): Promise<{ status: number; data: any }> =>
      new Promise((resolve, reject) => {
        const payload = JSON.stringify(body);
        const url = new URL(baseUrl);
        const req = http.request({
          hostname: url.hostname,
          port: parseInt(url.port),
          path: '/',
          method: 'POST',
          headers: {
            'Content-Type': 'application/x-amz-json-1.0',
            'X-Amz-Target': `DynamoDB_20120810.${target}`,
            'Content-Length': Buffer.byteLength(payload),
          },
        }, res => {
          let raw = '';
          res.on('data', d => { raw += d; });
          res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
        });
        req.on('error', reject);
        req.write(payload);
        req.end();
      });

    try {
      await post('CreateTable', {
        TableName: 'wire-ss-table',
        KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
      });

      // Enable stream
      const enableRes = await post('UpdateTable', {
        TableName: 'wire-ss-table',
        StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_IMAGE' },
      });
      expect(enableRes.status).toBe(200);

      const descEnabled = await post('DescribeTable', { TableName: 'wire-ss-table' });
      expect(descEnabled.status).toBe(200);
      const ssEnabled = descEnabled.data.Table?.StreamSpecification;
      expect(ssEnabled?.StreamEnabled).toBe(true);
      expect(ssEnabled?.StreamViewType).toBe('NEW_IMAGE');

      // Disable stream
      const disableRes = await post('UpdateTable', {
        TableName: 'wire-ss-table',
        StreamSpecification: { StreamEnabled: false },
      });
      expect(disableRes.status).toBe(200);

      const descDisabled = await post('DescribeTable', { TableName: 'wire-ss-table' });
      expect(descDisabled.status).toBe(200);
      expect(descDisabled.data.Table?.StreamSpecification?.StreamEnabled).not.toBe(true);

      await post('DeleteTable', { TableName: 'wire-ss-table' });
    } finally {
      await srv.stop();
    }
  });
});
