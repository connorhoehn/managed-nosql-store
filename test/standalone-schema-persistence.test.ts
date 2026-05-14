/**
 * Standalone schema persistence tests.
 *
 * Verifies that `HttpServer` in standalone mode persists table schemas to
 * `<dataDir>/schemas.json` on every schema mutation and recovers them on
 * restart. Tests cover the full lifecycle: create → restart, multi-table,
 * TTL, tags, delete, GSI add, disabled persistence, and corrupt-file
 * resilience.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'fs';
import os from 'os';
import path from 'path';
import {
  DynamoDBClient,
  CreateTableCommand,
  DescribeTableCommand,
  ListTablesCommand,
  UpdateTimeToLiveCommand,
  DescribeTimeToLiveCommand,
  TagResourceCommand,
  ListTagsOfResourceCommand,
  DeleteTableCommand,
  UpdateTableCommand,
} from '@aws-sdk/client-dynamodb';
import { HttpServer } from '../src/server/HttpServer';

// ── helpers ──────────────────────────────────────────────────────────────────

function makeTmpDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'mns-schema-persist-'));
}

async function startServer(dataDir: string): Promise<{ server: HttpServer; client: DynamoDBClient; port: number; url: string }> {
  const server = new HttpServer(undefined, { port: 0, dataDir, ttlSweepIntervalSeconds: 0 });
  await server.start();
  const addr = (server as any).server.address() as { port: number };
  const port = addr.port;
  const url = `http://127.0.0.1:${port}`;
  const client = new DynamoDBClient({
    endpoint: url,
    region: 'local',
    credentials: { accessKeyId: 'fake', secretAccessKey: 'fake' },
  });
  return { server, client, port, url };
}

async function stopServer(server: HttpServer): Promise<void> {
  await server.stop();
}

// ── tests ─────────────────────────────────────────────────────────────────────

describe('standalone schema persistence', () => {
  let dataDir: string;

  beforeEach(() => {
    dataDir = makeTmpDir();
  });

  afterEach(() => {
    fs.rmSync(dataDir, { recursive: true, force: true });
  });

  it('test 1: CreateTable → restart → DescribeTable returns the table', async () => {
    // First server: create a table.
    const { server: s1, client: c1 } = await startServer(dataDir);
    try {
      await c1.send(new CreateTableCommand({
        TableName: 'persist-test',
        KeySchema: [
          { AttributeName: 'pk', KeyType: 'HASH' },
          { AttributeName: 'sk', KeyType: 'RANGE' },
        ],
        AttributeDefinitions: [
          { AttributeName: 'pk', AttributeType: 'S' },
          { AttributeName: 'sk', AttributeType: 'S' },
        ],
        BillingMode: 'PAY_PER_REQUEST',
      }));
    } finally {
      await stopServer(s1);
    }

    // Second server: verify the table is recovered.
    const { server: s2, client: c2 } = await startServer(dataDir);
    try {
      const desc = await c2.send(new DescribeTableCommand({ TableName: 'persist-test' }));
      expect(desc.Table?.TableName).toBe('persist-test');
      expect(desc.Table?.KeySchema).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ AttributeName: 'pk', KeyType: 'HASH' }),
          expect.objectContaining({ AttributeName: 'sk', KeyType: 'RANGE' }),
        ]),
      );
    } finally {
      await stopServer(s2);
    }
  });

  it('test 2: Multiple tables → restart → all tables defined with correct schema', async () => {
    const { server: s1, client: c1 } = await startServer(dataDir);
    try {
      await c1.send(new CreateTableCommand({
        TableName: 'table-a',
        KeySchema: [{ AttributeName: 'id', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'id', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      }));
      await c1.send(new CreateTableCommand({
        TableName: 'table-b',
        KeySchema: [
          { AttributeName: 'userId', KeyType: 'HASH' },
          { AttributeName: 'ts', KeyType: 'RANGE' },
        ],
        AttributeDefinitions: [
          { AttributeName: 'userId', AttributeType: 'S' },
          { AttributeName: 'ts', AttributeType: 'N' },
          { AttributeName: 'gsiKey', AttributeType: 'S' },
        ],
        GlobalSecondaryIndexes: [{
          IndexName: 'gsi-gsiKey',
          KeySchema: [{ AttributeName: 'gsiKey', KeyType: 'HASH' }],
          Projection: { ProjectionType: 'ALL' },
        }],
        BillingMode: 'PAY_PER_REQUEST',
      }));
    } finally {
      await stopServer(s1);
    }

    const { server: s2, client: c2 } = await startServer(dataDir);
    try {
      const list = await c2.send(new ListTablesCommand({}));
      expect(list.TableNames).toContain('table-a');
      expect(list.TableNames).toContain('table-b');

      const descA = await c2.send(new DescribeTableCommand({ TableName: 'table-a' }));
      expect(descA.Table?.KeySchema).toEqual(
        expect.arrayContaining([expect.objectContaining({ AttributeName: 'id', KeyType: 'HASH' })]),
      );

      const descB = await c2.send(new DescribeTableCommand({ TableName: 'table-b' }));
      expect(descB.Table?.GlobalSecondaryIndexes).toHaveLength(1);
      expect(descB.Table?.GlobalSecondaryIndexes?.[0]?.IndexName).toBe('gsi-gsiKey');
    } finally {
      await stopServer(s2);
    }
  });

  it('test 3: UpdateTimeToLive → restart → ttlAttribute preserved', async () => {
    const { server: s1, client: c1 } = await startServer(dataDir);
    try {
      await c1.send(new CreateTableCommand({
        TableName: 'ttl-table',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      }));
      await c1.send(new UpdateTimeToLiveCommand({
        TableName: 'ttl-table',
        TimeToLiveSpecification: { AttributeName: 'expiresAt', Enabled: true },
      }));
    } finally {
      await stopServer(s1);
    }

    const { server: s2, client: c2 } = await startServer(dataDir);
    try {
      const ttl = await c2.send(new DescribeTimeToLiveCommand({ TableName: 'ttl-table' }));
      expect(ttl.TimeToLiveDescription?.AttributeName).toBe('expiresAt');
      expect(ttl.TimeToLiveDescription?.TimeToLiveStatus).toBe('ENABLED');
    } finally {
      await stopServer(s2);
    }
  });

  it('test 4: TagResource → restart → tags preserved', async () => {
    const { server: s1, client: c1, url: url1 } = await startServer(dataDir);
    const tableArn1 = `arn:aws:dynamodb:local:000000000000:table/tag-table`;
    try {
      await c1.send(new CreateTableCommand({
        TableName: 'tag-table',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      }));
      await c1.send(new TagResourceCommand({
        ResourceArn: tableArn1,
        Tags: [
          { Key: 'env', Value: 'production' },
          { Key: 'team', Value: 'platform' },
        ],
      }));
    } finally {
      await stopServer(s1);
    }

    const { server: s2, client: c2 } = await startServer(dataDir);
    try {
      const tags = await c2.send(new ListTagsOfResourceCommand({ ResourceArn: tableArn1 }));
      const tagMap: Record<string, string> = {};
      for (const t of tags.Tags ?? []) {
        if (t.Key && t.Value) tagMap[t.Key] = t.Value;
      }
      expect(tagMap['env']).toBe('production');
      expect(tagMap['team']).toBe('platform');
    } finally {
      await stopServer(s2);
    }
  });

  it('test 5: DeleteTable → restart → table is gone', async () => {
    const { server: s1, client: c1 } = await startServer(dataDir);
    try {
      await c1.send(new CreateTableCommand({
        TableName: 'deleted-table',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      }));
      await c1.send(new CreateTableCommand({
        TableName: 'kept-table',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      }));
      await c1.send(new DeleteTableCommand({ TableName: 'deleted-table' }));
    } finally {
      await stopServer(s1);
    }

    const { server: s2, client: c2 } = await startServer(dataDir);
    try {
      const list = await c2.send(new ListTablesCommand({}));
      expect(list.TableNames).not.toContain('deleted-table');
      expect(list.TableNames).toContain('kept-table');
    } finally {
      await stopServer(s2);
    }
  });

  it('test 6: UpdateTable (GSI add) → restart → GSI still defined', async () => {
    const { server: s1, client: c1 } = await startServer(dataDir);
    try {
      await c1.send(new CreateTableCommand({
        TableName: 'gsi-table',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [
          { AttributeName: 'pk', AttributeType: 'S' },
          { AttributeName: 'gk', AttributeType: 'S' },
        ],
        BillingMode: 'PAY_PER_REQUEST',
      }));
      await c1.send(new UpdateTableCommand({
        TableName: 'gsi-table',
        AttributeDefinitions: [
          { AttributeName: 'pk', AttributeType: 'S' },
          { AttributeName: 'gk', AttributeType: 'S' },
        ],
        GlobalSecondaryIndexUpdates: [{
          Create: {
            IndexName: 'gk-index',
            KeySchema: [{ AttributeName: 'gk', KeyType: 'HASH' }],
            Projection: { ProjectionType: 'ALL' },
          },
        }],
      }));
    } finally {
      await stopServer(s1);
    }

    const { server: s2, client: c2 } = await startServer(dataDir);
    try {
      const desc = await c2.send(new DescribeTableCommand({ TableName: 'gsi-table' }));
      const gsiNames = (desc.Table?.GlobalSecondaryIndexes ?? []).map(g => g.IndexName);
      expect(gsiNames).toContain('gk-index');
    } finally {
      await stopServer(s2);
    }
  });

  it('test 7: empty dataDir or persistence disabled → restart → tables are gone (legacy v0.10 behavior)', async () => {
    // Pass dataDir as empty string to opt out of persistence.
    const { server: s1, client: c1 } = await startServer('');
    try {
      await c1.send(new CreateTableCommand({
        TableName: 'ephemeral-table',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      }));
    } finally {
      await stopServer(s1);
    }

    // Second server with the same empty-string opt-out.
    const { server: s2, client: c2 } = await startServer('');
    try {
      const list = await c2.send(new ListTablesCommand({}));
      expect(list.TableNames ?? []).not.toContain('ephemeral-table');
    } finally {
      await stopServer(s2);
    }
  });

  it('test 8: corrupt schemas.json → server starts cleanly, treats as no-state', async () => {
    // Write garbage into schemas.json
    const schemasPath = path.join(dataDir, 'schemas.json');
    fs.mkdirSync(dataDir, { recursive: true });
    fs.writeFileSync(schemasPath, '{ this is not valid json !!!');

    // Server should start without throwing despite the corrupt file.
    const { server, client } = await startServer(dataDir);
    try {
      // Should start fresh — no tables from corrupt state.
      const list = await client.send(new ListTablesCommand({}));
      expect(Array.isArray(list.TableNames)).toBe(true);
      // Can still create new tables normally.
      await expect(client.send(new CreateTableCommand({
        TableName: 'after-corrupt',
        KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
        AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
        BillingMode: 'PAY_PER_REQUEST',
      }))).resolves.toBeDefined();
    } finally {
      await stopServer(server);
    }
  });
});
