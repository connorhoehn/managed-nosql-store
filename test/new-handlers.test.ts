import { describe, it, expect, beforeAll, afterAll, beforeEach } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';
import { ItemStore } from '../src/store/ItemStore';
import { GlobalTableManager } from '../src/cluster/GlobalTables';
import { CrossPartitionTransactionCoordinator } from '../src/cluster/CrossPartitionTransaction';
import { ContinuousBackupsManager } from '../src/cluster/ContinuousBackupsManager';

// ─── Test Helpers ────────────────────────────────────────────────────────────

let server: HttpServer;
let baseUrl: string;
let store: ItemStore;

function ddbPost(target: string, body: object): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const url = new URL(baseUrl);
    const options: http.RequestOptions = {
      hostname: url.hostname,
      port: parseInt(url.port),
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${target}`,
        'Content-Length': Buffer.byteLength(payload),
      },
    };
    const req = http.request(options, res => {
      let raw = '';
      res.on('data', d => { raw += d; });
      res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

// ─── Gap 1: Global Tables ────────────────────────────────────────────────────

describe('Global Tables HTTP handlers', () => {
  let globalTableManager: GlobalTableManager;

  beforeAll(async () => {
    store = new ItemStore();
    // Create a DurableItemStore mock that satisfies GlobalTableManager
    const mockDurableStore = {
      put: async () => {},
      get: async () => undefined,
      delete: async () => {},
      getChangeFeed: () => ({
        publish: () => {},
        subscribe: () => ({ unsubscribe: () => {} }),
        cursor: () => ({ next: async () => [] }),
      }),
    } as any;

    globalTableManager = new GlobalTableManager({
      localRegionId: 'us-east-1',
      store: mockDurableStore,
      transport: async () => {},
      // Use a factory that creates a mock replicator to avoid real replication
      replicatorFactory: () => ({
        start: async () => {},
        stop: async () => {},
        isStarted: () => true,
        applyRemoteMutation: async () => {},
        trackLocalWrite: () => {},
        tickClock: () => ({ l: 0, c: 0, node: 'us-east-1' }),
        updateClock: () => ({ l: 0, c: 0, node: 'us-east-1' }),
        getLag: async () => new Map(),
      }) as any,
    });

    server = new HttpServer(store, {
      port: 0,
      globalTableManager,
      continuousBackupsManager: new ContinuousBackupsManager(),
      crossPartitionCoordinator: new CrossPartitionTransactionCoordinator(store),
    });
    await server.start();
    const addr = (server as any).server.address();
    baseUrl = `http://127.0.0.1:${addr.port}`;
  });

  afterAll(async () => { await server.stop(); });

  it('CreateGlobalTable creates a new global table', async () => {
    const res = await ddbPost('CreateGlobalTable', {
      GlobalTableName: 'my-global-table',
      ReplicationGroup: [
        { RegionName: 'us-east-1' },
        { RegionName: 'eu-west-1' },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.data.GlobalTableDescription.GlobalTableName).toBe('my-global-table');
    expect(res.data.GlobalTableDescription.GlobalTableStatus).toBe('ACTIVE');
    expect(res.data.GlobalTableDescription.ReplicationGroup).toHaveLength(2);
    expect(res.data.GlobalTableDescription.ReplicationGroup[0].RegionName).toBe('us-east-1');
    expect(res.data.GlobalTableDescription.ReplicationGroup[0].ReplicaStatus).toBe('ACTIVE');
  });

  it('CreateGlobalTable fails for duplicate table', async () => {
    const res = await ddbPost('CreateGlobalTable', {
      GlobalTableName: 'my-global-table',
      ReplicationGroup: [{ RegionName: 'us-east-1' }],
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('GlobalTableAlreadyExistsException');
  });

  it('CreateGlobalTable validates input', async () => {
    const res = await ddbPost('CreateGlobalTable', {
      GlobalTableName: '',
      ReplicationGroup: [],
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ValidationException');
  });

  it('DescribeGlobalTable returns table info', async () => {
    const res = await ddbPost('DescribeGlobalTable', {
      GlobalTableName: 'my-global-table',
    });
    expect(res.status).toBe(200);
    expect(res.data.GlobalTableDescription.GlobalTableName).toBe('my-global-table');
    expect(res.data.GlobalTableDescription.GlobalTableStatus).toBe('ACTIVE');
    expect(res.data.GlobalTableDescription.ReplicationGroup).toHaveLength(2);
    expect(res.data.GlobalTableDescription.CreationDateTime).toBeGreaterThan(0);
  });

  it('DescribeGlobalTable fails for non-existent table', async () => {
    const res = await ddbPost('DescribeGlobalTable', {
      GlobalTableName: 'nonexistent',
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('GlobalTableNotFoundException');
  });

  it('UpdateGlobalTable adds a replica', async () => {
    const res = await ddbPost('UpdateGlobalTable', {
      GlobalTableName: 'my-global-table',
      ReplicaUpdates: [
        { Create: { RegionName: 'ap-southeast-1' } },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.data.GlobalTableDescription.ReplicationGroup).toHaveLength(3);
    const regions = res.data.GlobalTableDescription.ReplicationGroup.map((r: any) => r.RegionName);
    expect(regions).toContain('ap-southeast-1');
  });

  it('UpdateGlobalTable removes a replica', async () => {
    const res = await ddbPost('UpdateGlobalTable', {
      GlobalTableName: 'my-global-table',
      ReplicaUpdates: [
        { Delete: { RegionName: 'ap-southeast-1' } },
      ],
    });
    expect(res.status).toBe(200);
    expect(res.data.GlobalTableDescription.ReplicationGroup).toHaveLength(2);
  });

  it('UpdateGlobalTable fails for non-existent table', async () => {
    const res = await ddbPost('UpdateGlobalTable', {
      GlobalTableName: 'nonexistent',
      ReplicaUpdates: [{ Create: { RegionName: 'us-west-2' } }],
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('GlobalTableNotFoundException');
  });

  it('ListGlobalTables returns all tables', async () => {
    const res = await ddbPost('ListGlobalTables', {});
    expect(res.status).toBe(200);
    expect(res.data.GlobalTables).toBeInstanceOf(Array);
    expect(res.data.GlobalTables.length).toBeGreaterThanOrEqual(1);
    expect(res.data.GlobalTables[0].GlobalTableName).toBe('my-global-table');
    expect(res.data.GlobalTables[0].ReplicationGroup).toBeDefined();
  });

  it('ListGlobalTables supports RegionName filter', async () => {
    const res = await ddbPost('ListGlobalTables', { RegionName: 'eu-west-1' });
    expect(res.status).toBe(200);
    expect(res.data.GlobalTables.length).toBe(1);
  });

  it('ListGlobalTables returns empty for non-matching filter', async () => {
    const res = await ddbPost('ListGlobalTables', { RegionName: 'ap-northeast-1' });
    expect(res.status).toBe(200);
    expect(res.data.GlobalTables.length).toBe(0);
  });
});

// ─── Gap 2: Cross-Partition 2PC (TransactWriteItems) ─────────────────────────

describe('Cross-Partition TransactWriteItems', () => {
  let cpServer: HttpServer;
  let cpBaseUrl: string;

  beforeAll(async () => {
    const cpStore = new ItemStore();
    const coordinator = new CrossPartitionTransactionCoordinator(cpStore);

    cpServer = new HttpServer(cpStore, {
      port: 0,
      crossPartitionCoordinator: coordinator,
    });
    await cpServer.start();
    const addr = (cpServer as any).server.address();
    cpBaseUrl = `http://127.0.0.1:${addr.port}`;

    // Create two tables for cross-partition testing
    await ddbPostTo(cpBaseUrl, 'CreateTable', {
      TableName: 'orders',
      KeySchema: [{ AttributeName: 'orderId', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'orderId', AttributeType: 'S' }],
    });
    await ddbPostTo(cpBaseUrl, 'CreateTable', {
      TableName: 'inventory',
      KeySchema: [{ AttributeName: 'productId', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'productId', AttributeType: 'S' }],
    });

    // Pre-populate inventory
    await ddbPostTo(cpBaseUrl, 'PutItem', {
      TableName: 'inventory',
      Item: { productId: { S: 'prod-1' }, quantity: { N: '100' } },
    });
  });

  afterAll(async () => { await cpServer.stop(); });

  function ddbPostTo(url: string, target: string, body: object): Promise<{ status: number; data: any }> {
    return new Promise((resolve, reject) => {
      const payload = JSON.stringify(body);
      const parsedUrl = new URL(url);
      const options: http.RequestOptions = {
        hostname: parsedUrl.hostname,
        port: parseInt(parsedUrl.port),
        path: '/',
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': `DynamoDB_20120810.${target}`,
          'Content-Length': Buffer.byteLength(payload),
        },
      };
      const req = http.request(options, res => {
        let raw = '';
        res.on('data', d => { raw += d; });
        res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
      });
      req.on('error', reject);
      req.write(payload);
      req.end();
    });
  }

  it('TransactWriteItems across multiple tables succeeds', async () => {
    const res = await ddbPostTo(cpBaseUrl, 'TransactWriteItems', {
      TransactItems: [
        {
          Put: {
            TableName: 'orders',
            Item: { orderId: { S: 'order-1' }, product: { S: 'prod-1' }, qty: { N: '5' } },
          },
        },
        {
          Update: {
            TableName: 'inventory',
            Key: { productId: { S: 'prod-1' } },
            UpdateExpression: 'SET quantity = quantity - :dec',
            ExpressionAttributeValues: { ':dec': { N: '5' } },
          },
        },
      ],
    });
    expect(res.status).toBe(200);

    // Verify both writes applied
    const orderRes = await ddbPostTo(cpBaseUrl, 'GetItem', {
      TableName: 'orders',
      Key: { orderId: { S: 'order-1' } },
    });
    expect(orderRes.data.Item.orderId).toEqual({ S: 'order-1' });

    const invRes = await ddbPostTo(cpBaseUrl, 'GetItem', {
      TableName: 'inventory',
      Key: { productId: { S: 'prod-1' } },
    });
    expect(invRes.data.Item.quantity).toEqual({ N: '95' });
  });

  it('TransactWriteItems with condition check works across partitions', async () => {
    const res = await ddbPostTo(cpBaseUrl, 'TransactWriteItems', {
      TransactItems: [
        {
          ConditionCheck: {
            TableName: 'inventory',
            Key: { productId: { S: 'prod-1' } },
            ConditionExpression: 'quantity > :min',
            ExpressionAttributeValues: { ':min': { N: '0' } },
          },
        },
        {
          Put: {
            TableName: 'orders',
            Item: { orderId: { S: 'order-2' }, product: { S: 'prod-1' }, qty: { N: '1' } },
          },
        },
      ],
    });
    expect(res.status).toBe(200);
  });

  it('Single-partition transaction still works normally', async () => {
    const res = await ddbPostTo(cpBaseUrl, 'TransactWriteItems', {
      TransactItems: [
        {
          Put: {
            TableName: 'orders',
            Item: { orderId: { S: 'order-3' }, product: { S: 'prod-2' }, qty: { N: '1' } },
          },
        },
        {
          Put: {
            TableName: 'orders',
            Item: { orderId: { S: 'order-4' }, product: { S: 'prod-3' }, qty: { N: '2' } },
          },
        },
      ],
    });
    expect(res.status).toBe(200);
  });
});

// ─── Gap 3: Continuous Backups (PITR) ────────────────────────────────────────

describe('Continuous Backups (PITR) HTTP handlers', () => {
  let pitrServer: HttpServer;
  let pitrBaseUrl: string;

  beforeAll(async () => {
    const pitrStore = new ItemStore();
    const continuousBackupsManager = new ContinuousBackupsManager();

    pitrServer = new HttpServer(pitrStore, {
      port: 0,
      continuousBackupsManager,
    });
    await pitrServer.start();
    const addr = (pitrServer as any).server.address();
    pitrBaseUrl = `http://127.0.0.1:${addr.port}`;

    // Create a table
    await ddbPostTo2(pitrBaseUrl, 'CreateTable', {
      TableName: 'pitr-test',
      KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
      AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
    });
  });

  afterAll(async () => { await pitrServer.stop(); });

  function ddbPostTo2(url: string, target: string, body: object): Promise<{ status: number; data: any }> {
    return new Promise((resolve, reject) => {
      const payload = JSON.stringify(body);
      const parsedUrl = new URL(url);
      const options: http.RequestOptions = {
        hostname: parsedUrl.hostname,
        port: parseInt(parsedUrl.port),
        path: '/',
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-amz-json-1.0',
          'X-Amz-Target': `DynamoDB_20120810.${target}`,
          'Content-Length': Buffer.byteLength(payload),
        },
      };
      const req = http.request(options, res => {
        let raw = '';
        res.on('data', d => { raw += d; });
        res.on('end', () => resolve({ status: res.statusCode ?? 0, data: JSON.parse(raw) }));
      });
      req.on('error', reject);
      req.write(payload);
      req.end();
    });
  }

  it('DescribeContinuousBackups returns DISABLED by default', async () => {
    const res = await ddbPostTo2(pitrBaseUrl, 'DescribeContinuousBackups', {
      TableName: 'pitr-test',
    });
    expect(res.status).toBe(200);
    expect(res.data.ContinuousBackupsDescription.ContinuousBackupsStatus).toBe('DISABLED');
    expect(res.data.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus).toBe('DISABLED');
  });

  it('UpdateContinuousBackups enables PITR', async () => {
    const res = await ddbPostTo2(pitrBaseUrl, 'UpdateContinuousBackups', {
      TableName: 'pitr-test',
      PointInTimeRecoverySpecification: {
        PointInTimeRecoveryEnabled: true,
      },
    });
    expect(res.status).toBe(200);
    expect(res.data.ContinuousBackupsDescription.ContinuousBackupsStatus).toBe('ENABLED');
    expect(res.data.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus).toBe('ENABLED');
    expect(res.data.ContinuousBackupsDescription.PointInTimeRecoveryDescription.EarliestRestorableDateTime).toBeGreaterThan(0);
    expect(res.data.ContinuousBackupsDescription.PointInTimeRecoveryDescription.LatestRestorableDateTime).toBeGreaterThan(0);
  });

  it('DescribeContinuousBackups shows ENABLED after update', async () => {
    const res = await ddbPostTo2(pitrBaseUrl, 'DescribeContinuousBackups', {
      TableName: 'pitr-test',
    });
    expect(res.status).toBe(200);
    expect(res.data.ContinuousBackupsDescription.ContinuousBackupsStatus).toBe('ENABLED');
    expect(res.data.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus).toBe('ENABLED');
  });

  it('UpdateContinuousBackups disables PITR', async () => {
    const res = await ddbPostTo2(pitrBaseUrl, 'UpdateContinuousBackups', {
      TableName: 'pitr-test',
      PointInTimeRecoverySpecification: {
        PointInTimeRecoveryEnabled: false,
      },
    });
    expect(res.status).toBe(200);
    expect(res.data.ContinuousBackupsDescription.ContinuousBackupsStatus).toBe('DISABLED');
    expect(res.data.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus).toBe('DISABLED');
  });

  it('UpdateContinuousBackups validates PointInTimeRecoverySpecification', async () => {
    const res = await ddbPostTo2(pitrBaseUrl, 'UpdateContinuousBackups', {
      TableName: 'pitr-test',
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ValidationException');
  });

  it('UpdateContinuousBackups validates boolean type', async () => {
    const res = await ddbPostTo2(pitrBaseUrl, 'UpdateContinuousBackups', {
      TableName: 'pitr-test',
      PointInTimeRecoverySpecification: {
        PointInTimeRecoveryEnabled: 'yes',
      },
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ValidationException');
  });

  it('DescribeContinuousBackups validates TableName', async () => {
    const res = await ddbPostTo2(pitrBaseUrl, 'DescribeContinuousBackups', {
      TableName: '',
    });
    expect(res.status).toBe(400);
    expect(res.data.__type).toBe('ValidationException');
  });
});

// ─── Unit tests for ContinuousBackupsManager ────────────────────────────────

describe('ContinuousBackupsManager unit tests', () => {
  it('defaults to disabled for unknown tables', () => {
    const mgr = new ContinuousBackupsManager();
    const status = mgr.getStatus('unknown-table');
    expect(status.enabled).toBe(false);
    expect(status.earliestRestorableDateTime).toBeUndefined();
    expect(status.latestRestorableDateTime).toBeUndefined();
  });

  it('enables and reports timestamps', () => {
    const mgr = new ContinuousBackupsManager();
    mgr.setEnabled('t1', true);
    const status = mgr.getStatus('t1');
    expect(status.enabled).toBe(true);
    expect(status.earliestRestorableDateTime).toBeDefined();
    expect(status.latestRestorableDateTime).toBeDefined();
    expect(status.latestRestorableDateTime! >= status.earliestRestorableDateTime!).toBe(true);
  });

  it('disables PITR', () => {
    const mgr = new ContinuousBackupsManager();
    mgr.setEnabled('t1', true);
    mgr.setEnabled('t1', false);
    const status = mgr.getStatus('t1');
    expect(status.enabled).toBe(false);
  });

  it('isEnabled utility works', () => {
    const mgr = new ContinuousBackupsManager();
    expect(mgr.isEnabled('t1')).toBe(false);
    mgr.setEnabled('t1', true);
    expect(mgr.isEnabled('t1')).toBe(true);
  });
});

// ─── Unit tests for CrossPartitionTransactionCoordinator ─────────────────────

describe('CrossPartitionTransactionCoordinator unit tests', () => {
  it('detects single-partition transactions', () => {
    const s = new ItemStore();
    s.createTable({ tableName: 'tbl', hashKey: { name: 'pk', type: 'S' } });
    const coord = new CrossPartitionTransactionCoordinator(s);

    const items = [
      { Put: { tableName: 'tbl', item: { pk: { S: 'a' }, val: { N: '1' } } } },
      { Put: { tableName: 'tbl', item: { pk: { S: 'a' }, val: { N: '2' } } } },
    ] as any[];

    expect(coord.needsCrossPartition(items)).toBe(false);
  });

  it('detects cross-partition transactions', () => {
    const s = new ItemStore();
    s.createTable({ tableName: 'tbl1', hashKey: { name: 'pk', type: 'S' } });
    s.createTable({ tableName: 'tbl2', hashKey: { name: 'id', type: 'S' } });
    const coord = new CrossPartitionTransactionCoordinator(s);

    const items = [
      { Put: { tableName: 'tbl1', item: { pk: { S: 'a' } } } },
      { Put: { tableName: 'tbl2', item: { id: { S: 'b' } } } },
    ] as any[];

    expect(coord.needsCrossPartition(items)).toBe(true);
  });

  it('executes cross-partition transaction successfully', async () => {
    const s = new ItemStore();
    s.createTable({ tableName: 'A', hashKey: { name: 'id', type: 'S' } });
    s.createTable({ tableName: 'B', hashKey: { name: 'id', type: 'S' } });
    const coord = new CrossPartitionTransactionCoordinator(s);

    await coord.execute([
      { Put: { tableName: 'A', item: { id: { S: '1' }, x: { N: '10' } } } },
      { Put: { tableName: 'B', item: { id: { S: '2' }, y: { N: '20' } } } },
    ]);

    expect(s.get('A', { id: { S: '1' } })).toMatchObject({ id: { S: '1' }, x: { N: '10' } });
    expect(s.get('B', { id: { S: '2' } })).toMatchObject({ id: { S: '2' }, y: { N: '20' } });
  });
});
