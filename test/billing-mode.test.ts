import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { updateTable } from '../src/operations/update-table';
import { ValidationException } from '../src/errors';

let store: ItemStore;
beforeEach(() => {
  store = new ItemStore();
});

describe('CreateTable with BillingMode', () => {
  it('creates table with PAY_PER_REQUEST billing mode', async () => {
    await createTable(store, {
      tableName: 'ondemand',
      hashKey: { name: 'pk', type: 'S' },
      billingMode: 'PAY_PER_REQUEST',
    });
    const schema = await store.describeTable('ondemand');
    expect(schema.billingMode).toBe('PAY_PER_REQUEST');
  });

  it('creates table with PROVISIONED billing mode and throughput', async () => {
    await createTable(store, {
      tableName: 'provisioned',
      hashKey: { name: 'pk', type: 'S' },
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 100, WriteCapacityUnits: 50 },
    });
    const schema = await store.describeTable('provisioned');
    expect(schema.billingMode).toBe('PROVISIONED');
    expect(schema.provisionedThroughput).toEqual({
      ReadCapacityUnits: 100,
      WriteCapacityUnits: 50,
    });
  });

  it('throws when PROVISIONED mode lacks throughput config', () => {
    expect(() =>
      createTable(store, {
        tableName: 'bad',
        hashKey: { name: 'pk', type: 'S' },
        billingMode: 'PROVISIONED',
      }),
    ).toThrow(ValidationException);
  });

  it('throws when PROVISIONED throughput has zero RCU', () => {
    expect(() =>
      createTable(store, {
        tableName: 'bad',
        hashKey: { name: 'pk', type: 'S' },
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 0, WriteCapacityUnits: 5 },
      }),
    ).toThrow(ValidationException);
  });

  it('throws when PROVISIONED throughput has zero WCU', () => {
    expect(() =>
      createTable(store, {
        tableName: 'bad',
        hashKey: { name: 'pk', type: 'S' },
        billingMode: 'PROVISIONED',
        provisionedThroughput: { ReadCapacityUnits: 5, WriteCapacityUnits: 0 },
      }),
    ).toThrow(ValidationException);
  });

  it('defaults to no billing mode when not specified (backward compat)', async () => {
    await createTable(store, {
      tableName: 'legacy',
      hashKey: { name: 'pk', type: 'S' },
    });
    const schema = await store.describeTable('legacy');
    // No billing mode = treated as PAY_PER_REQUEST by CapacityManager
    expect(schema.billingMode).toBeUndefined();
  });
});

describe('UpdateTable with BillingMode', () => {
  beforeEach(async () => {
    await createTable(store, {
      tableName: 'test',
      hashKey: { name: 'pk', type: 'S' },
      billingMode: 'PAY_PER_REQUEST',
    });
  });

  it('switches from PAY_PER_REQUEST to PROVISIONED', async () => {
    const out = await updateTable(store, {
      tableName: 'test',
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 50, WriteCapacityUnits: 25 },
    });
    expect(out.tableDescription.billingMode).toBe('PROVISIONED');
    expect(out.tableDescription.provisionedThroughput).toEqual({
      ReadCapacityUnits: 50,
      WriteCapacityUnits: 25,
    });
  });

  it('switches from PROVISIONED to PAY_PER_REQUEST', async () => {
    await updateTable(store, {
      tableName: 'test',
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 50, WriteCapacityUnits: 25 },
    });
    const out = await updateTable(store, {
      tableName: 'test',
      billingMode: 'PAY_PER_REQUEST',
    });
    expect(out.tableDescription.billingMode).toBe('PAY_PER_REQUEST');
  });

  it('updates provisioned throughput values', async () => {
    await updateTable(store, {
      tableName: 'test',
      billingMode: 'PROVISIONED',
      provisionedThroughput: { ReadCapacityUnits: 50, WriteCapacityUnits: 25 },
    });
    const out = await updateTable(store, {
      tableName: 'test',
      provisionedThroughput: { ReadCapacityUnits: 200, WriteCapacityUnits: 100 },
    });
    expect(out.tableDescription.provisionedThroughput).toEqual({
      ReadCapacityUnits: 200,
      WriteCapacityUnits: 100,
    });
  });

  it('throws when switching to PROVISIONED without throughput', () => {
    expect(() =>
      updateTable(store, {
        tableName: 'test',
        billingMode: 'PROVISIONED',
      }),
    ).toThrow(ValidationException);
  });
});
