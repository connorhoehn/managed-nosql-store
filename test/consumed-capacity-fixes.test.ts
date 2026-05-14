/**
 * Targeted assertions for the ConsumedCapacity fixes:
 *   - BatchWriteItem now charges GSI propagation cost (previously omitted).
 *   - TransactWriteItems applies the 2× DDB transaction multiplier and
 *     charges GSI cost on Put items.
 *   - TransactGetItems applies the 2× DDB transaction multiplier.
 *   - `scaleConsumedCapacity` correctly scales every field including
 *     per-GSI breakdowns.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'http';
import { HttpServer } from '../src/server/HttpServer';
import { scaleConsumedCapacity, TRANSACTION_MULTIPLIER, ConsumedCapacity } from '../src/operations/capacity';

let server: HttpServer;
let baseUrl: string;

function ddbPost(target: string, body: object): Promise<{ status: number; data: any }> {
  return new Promise((resolve, reject) => {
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
      res.on('end', () => {
        let data: any = {};
        try { data = raw ? JSON.parse(raw) : {}; } catch { data = { raw }; }
        resolve({ status: res.statusCode ?? 0, data });
      });
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

beforeAll(async () => {
  server = new HttpServer(undefined, { port: 0 });
  await server.start();
  const addr = (server as any).server.address();
  baseUrl = `http://127.0.0.1:${addr.port}`;
  // Table with two GSIs so the GSI-cost branch fires.
  await ddbPost('CreateTable', {
    TableName: 'capt',
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [
      { AttributeName: 'pk', AttributeType: 'S' },
      { AttributeName: 'gsi1pk', AttributeType: 'S' },
      { AttributeName: 'gsi2pk', AttributeType: 'S' },
    ],
    GlobalSecondaryIndexes: [
      {
        IndexName: 'by-gsi1',
        KeySchema: [{ AttributeName: 'gsi1pk', KeyType: 'HASH' }],
        Projection: { ProjectionType: 'ALL' },
      },
      {
        IndexName: 'by-gsi2',
        KeySchema: [{ AttributeName: 'gsi2pk', KeyType: 'HASH' }],
        Projection: { ProjectionType: 'ALL' },
      },
    ],
  });
  // Plain table for transact-get comparison.
  await ddbPost('CreateTable', {
    TableName: 'plain',
    KeySchema: [{ AttributeName: 'pk', KeyType: 'HASH' }],
    AttributeDefinitions: [{ AttributeName: 'pk', AttributeType: 'S' }],
  });
});

afterAll(async () => { await server.stop(); });

describe('scaleConsumedCapacity helper', () => {
  it('scales every field including per-GSI breakdown', () => {
    const cc: ConsumedCapacity = {
      TableName: 't',
      CapacityUnits: 5,
      WriteCapacityUnits: 5,
      Table: { CapacityUnits: 3, WriteCapacityUnits: 3 },
      GlobalSecondaryIndexes: {
        gsi1: { CapacityUnits: 2, WriteCapacityUnits: 2 },
      },
    };
    const out = scaleConsumedCapacity(cc, 2)!;
    expect(out.CapacityUnits).toBe(10);
    expect(out.WriteCapacityUnits).toBe(10);
    expect(out.Table!.CapacityUnits).toBe(6);
    expect(out.GlobalSecondaryIndexes!.gsi1.CapacityUnits).toBe(4);
    // Input not mutated.
    expect(cc.CapacityUnits).toBe(5);
  });

  it('returns input unchanged when factor is 1', () => {
    const cc: ConsumedCapacity = { TableName: 't', CapacityUnits: 5 };
    expect(scaleConsumedCapacity(cc, 1)).toBe(cc);
  });

  it('returns undefined for undefined input', () => {
    expect(scaleConsumedCapacity(undefined, 2)).toBeUndefined();
  });

  it('TRANSACTION_MULTIPLIER is 2 (matches DDB)', () => {
    expect(TRANSACTION_MULTIPLIER).toBe(2);
  });
});

describe('BatchWriteItem — ConsumedCapacity now includes GSI propagation cost', () => {
  it('reports GSI cost in INDEXES mode for a table with two GSIs', async () => {
    const res = await ddbPost('BatchWriteItem', {
      RequestItems: {
        capt: [
          { PutRequest: { Item: { pk: { S: 'b1' }, gsi1pk: { S: 'a' }, gsi2pk: { S: 'b' }, data: { S: 'x'.repeat(800) } } } },
        ],
      },
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.data.ConsumedCapacity[0];
    expect(cc.TableName).toBe('capt');
    // Top-level CapacityUnits should be > Table.CapacityUnits because GSI
    // propagation is now charged.
    expect(cc.CapacityUnits).toBeGreaterThan(cc.Table.CapacityUnits);
    expect(cc.GlobalSecondaryIndexes).toBeDefined();
    expect(Object.keys(cc.GlobalSecondaryIndexes)).toEqual(
      expect.arrayContaining(['by-gsi1', 'by-gsi2']),
    );
  });
});

describe('TransactWriteItems — 2× multiplier + GSI cost', () => {
  it('applies the 2× DDB transaction multiplier to ConsumedCapacity', async () => {
    // First do a normal BatchWriteItem and capture its WCU.
    const baseline = await ddbPost('BatchWriteItem', {
      RequestItems: {
        plain: [
          { PutRequest: { Item: { pk: { S: 'baseline1' }, data: { S: 'y'.repeat(500) } } } },
        ],
      },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(baseline.status).toBe(200);
    const baselineWcu = baseline.data.ConsumedCapacity[0].CapacityUnits;

    const txn = await ddbPost('TransactWriteItems', {
      TransactItems: [
        { Put: { TableName: 'plain', Item: { pk: { S: 'txn1' }, data: { S: 'y'.repeat(500) } } } },
      ],
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(txn.status).toBe(200);
    const txnWcu = txn.data.ConsumedCapacity[0].CapacityUnits;

    // Transaction must cost 2× the equivalent non-transactional write.
    expect(txnWcu).toBe(baselineWcu * TRANSACTION_MULTIPLIER);
  });

  it('charges GSI propagation cost on TransactWriteItems Put', async () => {
    const res = await ddbPost('TransactWriteItems', {
      TransactItems: [
        { Put: { TableName: 'capt', Item: { pk: { S: 'tgsi1' }, gsi1pk: { S: 'g1' }, gsi2pk: { S: 'g2' }, data: { S: 'z'.repeat(500) } } } },
      ],
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(res.status).toBe(200);
    const cc = res.data.ConsumedCapacity[0];
    // Per-GSI breakdown present and non-zero.
    expect(cc.GlobalSecondaryIndexes['by-gsi1'].CapacityUnits).toBeGreaterThan(0);
    expect(cc.GlobalSecondaryIndexes['by-gsi2'].CapacityUnits).toBeGreaterThan(0);
    // Total includes the 2× multiplier — so the per-GSI WCU is itself ≥ 2.
    expect(cc.GlobalSecondaryIndexes['by-gsi1'].CapacityUnits).toBeGreaterThanOrEqual(2);
  });
});

describe('Query/Scan — capacity charged on pre-Filter slice (DDB parity)', () => {
  it('Scan with a filter rejecting every item still costs the full scanned RCU', async () => {
    // Seed three items.
    for (const id of ['s1', 's2', 's3']) {
      await ddbPost('PutItem', { TableName: 'plain', Item: { pk: { S: id }, kind: { S: 'k' } } });
    }
    const res = await ddbPost('Scan', {
      TableName: 'plain',
      FilterExpression: 'kind = :nope',
      ExpressionAttributeValues: { ':nope': { S: 'NEVER-MATCHES' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    expect(res.data.Items).toHaveLength(0);
    // Pre-filter capacity must be non-zero even though zero items were returned.
    expect(res.data.ConsumedCapacity.CapacityUnits).toBeGreaterThan(0);
  });
});

describe('UpdateItem — capacity charged on max(pre, post)', () => {
  it('shrinking an item still costs at least the original (larger) RCU', async () => {
    // Seed a fat item.
    await ddbPost('PutItem', {
      TableName: 'plain',
      Item: { pk: { S: 'shrink' }, big: { S: 'z'.repeat(2000) } },
    });
    // Shrink it: REMOVE big and SET small to 1 char.
    const res = await ddbPost('UpdateItem', {
      TableName: 'plain',
      Key: { pk: { S: 'shrink' } },
      UpdateExpression: 'REMOVE big SET small = :s',
      ExpressionAttributeValues: { ':s': { S: 'x' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    // The pre-image was ~2KB so WCU must be > 1 (would be 1 if we used the
    // post-image size which is now tiny).
    expect(res.data.ConsumedCapacity.CapacityUnits).toBeGreaterThan(1);
  });
});

describe('PartiQL — ExecuteStatement reports ConsumedCapacity', () => {
  it('SELECT point-read reports read capacity when ReturnConsumedCapacity=TOTAL', async () => {
    await ddbPost('PutItem', { TableName: 'plain', Item: { pk: { S: 'pq1' }, data: { S: 'x'.repeat(500) } } });
    const res = await ddbPost('ExecuteStatement', {
      Statement: `SELECT * FROM plain WHERE pk = ?`,
      Parameters: [{ S: 'pq1' }],
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    expect(res.data.ConsumedCapacity).toBeDefined();
    expect(res.data.ConsumedCapacity.TableName).toBe('plain');
    expect(res.data.ConsumedCapacity.CapacityUnits).toBeGreaterThan(0);
  });

  it('INSERT reports write capacity', async () => {
    const res = await ddbPost('ExecuteStatement', {
      Statement: `INSERT INTO plain VALUE {'pk': 'pq2', 'data': 'small'}`,
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(res.status).toBe(200);
    expect(res.data.ConsumedCapacity).toBeDefined();
    expect(res.data.ConsumedCapacity.WriteCapacityUnits).toBeGreaterThan(0);
  });
});

describe('TransactGetItems — 2× multiplier', () => {
  it('reports 2× the equivalent strongly-consistent GetItem RCU', async () => {
    // Seed.
    await ddbPost('PutItem', {
      TableName: 'plain',
      Item: { pk: { S: 'r1' }, data: { S: 'q'.repeat(500) } },
    });

    const get = await ddbPost('GetItem', {
      TableName: 'plain',
      Key: { pk: { S: 'r1' } },
      ConsistentRead: true,
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(get.status).toBe(200);
    const baselineRcu = get.data.ConsumedCapacity.CapacityUnits;

    const txn = await ddbPost('TransactGetItems', {
      TransactItems: [
        { Get: { TableName: 'plain', Key: { pk: { S: 'r1' } } } },
      ],
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(txn.status).toBe(200);
    const txnRcu = txn.data.ConsumedCapacity[0].CapacityUnits;
    expect(txnRcu).toBe(baselineRcu * TRANSACTION_MULTIPLIER);
  });
});

describe('TransactWriteItems — Update leg charges max(pre, post) WCU', () => {
  it('shrinking item via TWI Update charges the larger pre-image WCU (not flat 1)', async () => {
    // Seed a fat item that will dominate the post-image after shrinking.
    await ddbPost('PutItem', {
      TableName: 'plain',
      Item: { pk: { S: 'twi-shrink' }, big: { S: 'z'.repeat(3000) } },
    });
    // Establish baseline single-op UpdateItem WCU for the same shrink op.
    await ddbPost('PutItem', {
      TableName: 'plain',
      Item: { pk: { S: 'twi-shrink-baseline' }, big: { S: 'z'.repeat(3000) } },
    });
    const baseline = await ddbPost('UpdateItem', {
      TableName: 'plain',
      Key: { pk: { S: 'twi-shrink-baseline' } },
      UpdateExpression: 'REMOVE big SET small = :s',
      ExpressionAttributeValues: { ':s': { S: 'x' } },
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(baseline.status).toBe(200);
    const baselineWcu = baseline.data.ConsumedCapacity.CapacityUnits;
    // Pre-image is ~3KB so single-op UpdateItem must already be > 1 WCU.
    expect(baselineWcu).toBeGreaterThan(1);

    const txn = await ddbPost('TransactWriteItems', {
      TransactItems: [
        {
          Update: {
            TableName: 'plain',
            Key: { pk: { S: 'twi-shrink' } },
            UpdateExpression: 'REMOVE big SET small = :s',
            ExpressionAttributeValues: { ':s': { S: 'x' } },
          },
        },
      ],
      ReturnConsumedCapacity: 'TOTAL',
    });
    expect(txn.status).toBe(200);
    const txnWcu = txn.data.ConsumedCapacity[0].CapacityUnits;
    // TWI Update must charge 2× the single-op UpdateItem WCU (transaction
    // multiplier) — emphatically NOT the old flat-1-WCU × 2 = 2.
    expect(txnWcu).toBe(baselineWcu * TRANSACTION_MULTIPLIER);
    expect(txnWcu).toBeGreaterThan(2);
  });

  it('TWI Update on GSI-bearing table reports per-GSI WCU breakdown', async () => {
    // Seed an item with both GSI keys populated.
    await ddbPost('PutItem', {
      TableName: 'capt',
      Item: {
        pk: { S: 'twi-upd-gsi' },
        gsi1pk: { S: 'g1' },
        gsi2pk: { S: 'g2' },
        data: { S: 'z'.repeat(800) },
      },
    });
    const txn = await ddbPost('TransactWriteItems', {
      TransactItems: [
        {
          Update: {
            TableName: 'capt',
            Key: { pk: { S: 'twi-upd-gsi' } },
            UpdateExpression: 'SET data = :d',
            ExpressionAttributeValues: { ':d': { S: 'z'.repeat(1200) } },
          },
        },
      ],
      ReturnConsumedCapacity: 'INDEXES',
    });
    expect(txn.status).toBe(200);
    const cc = txn.data.ConsumedCapacity[0];
    // Per-GSI breakdown must be present and non-zero (regression: previously
    // the Update leg charged flat 1 WCU against the table only, no GSIs).
    expect(cc.GlobalSecondaryIndexes).toBeDefined();
    expect(cc.GlobalSecondaryIndexes['by-gsi1'].CapacityUnits).toBeGreaterThan(0);
    expect(cc.GlobalSecondaryIndexes['by-gsi2'].CapacityUnits).toBeGreaterThan(0);
    // Top-level total must exceed the Table-only slice (GSI propagation
    // adds cost).
    expect(cc.CapacityUnits).toBeGreaterThan(cc.Table.CapacityUnits);
  });
});
