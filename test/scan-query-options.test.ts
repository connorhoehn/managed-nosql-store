import { describe, it, expect, beforeEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { scan } from '../src/operations/scan';
import { query } from '../src/operations/query';
import { ValidationException } from '../src/errors';

describe('Scan/Query — Select / ConsistentRead / ReturnConsumedCapacity', () => {
  let store: ItemStore;

  beforeEach(async () => {
    store = new ItemStore();
    createTable(store, {
      tableName: 'T',
      hashKey: { name: 'pk', type: 'S' },
      sortKey: { name: 'sk', type: 'S' },
      gsis: [
        {
          indexName: 'gsi1',
          hashKey: { name: 'gpk', type: 'S' },
          sortKey: { name: 'gsk', type: 'S' },
          projection: { type: 'ALL' },
        },
      ],
    });
    for (let i = 0; i < 10; i++) {
      await putItem(store, {
        tableName: 'T',
        item: { pk: { S: 'P' }, sk: { S: `s${i}` }, gpk: { S: 'G' }, gsk: { S: `g${i}` }, name: { S: `n${i}` } },
      });
    }
  });

  describe('Select', () => {
    it('Select=COUNT returns empty Items but preserves Count + ScannedCount', () => {
      const r = scan(store, { tableName: 'T', select: 'COUNT' });
      expect(r.items).toEqual([]);
      expect(r.count).toBe(10);
      expect(r.scannedCount).toBe(10);
    });

    it('Select=COUNT with ProjectionExpression rejects', () => {
      expect(() => scan(store, { tableName: 'T', select: 'COUNT', projectionExpression: 'pk' }))
        .toThrow(ValidationException);
    });

    it('Select=SPECIFIC_ATTRIBUTES without ProjectionExpression rejects', () => {
      expect(() => scan(store, { tableName: 'T', select: 'SPECIFIC_ATTRIBUTES' }))
        .toThrow(ValidationException);
    });

    it('Select=SPECIFIC_ATTRIBUTES with ProjectionExpression succeeds', () => {
      const r = scan(store, { tableName: 'T', select: 'SPECIFIC_ATTRIBUTES', projectionExpression: 'pk' });
      expect(r.items.length).toBe(10);
      expect(r.items[0]).toEqual({ pk: { S: 'P' } });
    });

    it('Select=ALL_PROJECTED_ATTRIBUTES on base table rejects', () => {
      expect(() => scan(store, { tableName: 'T', select: 'ALL_PROJECTED_ATTRIBUTES' }))
        .toThrow(ValidationException);
    });

    it('Select=ALL_PROJECTED_ATTRIBUTES on GSI Query succeeds', () => {
      const r = query(store, {
        tableName: 'T',
        indexName: 'gsi1',
        keyConditionExpression: 'gpk = :v',
        expressionAttributeValues: { ':v': { S: 'G' } },
        select: 'ALL_PROJECTED_ATTRIBUTES',
      });
      expect(r.items.length).toBe(10);
    });

    it('Select=COUNT on Query also empties Items', () => {
      const r = query(store, {
        tableName: 'T',
        keyConditionExpression: 'pk = :v',
        expressionAttributeValues: { ':v': { S: 'P' } },
        select: 'COUNT',
      });
      expect(r.items).toEqual([]);
      expect(r.count).toBe(10);
    });

    it('Invalid Select value rejects', () => {
      expect(() => scan(store, { tableName: 'T', select: 'BOGUS' as any }))
        .toThrow(ValidationException);
    });
  });

  describe('ConsistentRead', () => {
    it('ConsistentRead on base table succeeds', () => {
      const r = query(store, {
        tableName: 'T',
        keyConditionExpression: 'pk = :v',
        expressionAttributeValues: { ':v': { S: 'P' } },
        consistentRead: true,
      });
      expect(r.count).toBe(10);
    });

    it('ConsistentRead on GSI rejects with ValidationException', () => {
      expect(() => query(store, {
        tableName: 'T',
        indexName: 'gsi1',
        keyConditionExpression: 'gpk = :v',
        expressionAttributeValues: { ':v': { S: 'G' } },
        consistentRead: true,
      })).toThrow(ValidationException);
    });

    it('Scan ConsistentRead on GSI rejects', () => {
      expect(() => scan(store, { tableName: 'T', indexName: 'gsi1', consistentRead: true }))
        .toThrow(ValidationException);
    });
  });

  describe('ReturnConsumedCapacity', () => {
    it('NONE (default) returns no ConsumedCapacity', () => {
      const r = scan(store, { tableName: 'T' });
      expect(r.consumedCapacity).toBeUndefined();
    });

    it('TOTAL returns ConsumedCapacity with units', () => {
      const r = scan(store, { tableName: 'T', returnConsumedCapacity: 'TOTAL' });
      expect(r.consumedCapacity).toEqual({
        TableName: 'T',
        CapacityUnits: 5,         // 10 items * 0.5 (eventually consistent)
        ReadCapacityUnits: 5,
      });
    });

    it('TOTAL with ConsistentRead doubles units', () => {
      const r = scan(store, { tableName: 'T', returnConsumedCapacity: 'TOTAL', consistentRead: true });
      expect(r.consumedCapacity?.CapacityUnits).toBe(10);
    });

    it('INDEXES on base scan attributes capacity to Table', () => {
      const r = scan(store, { tableName: 'T', returnConsumedCapacity: 'INDEXES' });
      expect(r.consumedCapacity?.Table).toEqual({ CapacityUnits: 5, ReadCapacityUnits: 5 });
      expect(r.consumedCapacity?.GlobalSecondaryIndexes).toBeUndefined();
    });

    it('INDEXES on GSI Query attributes capacity to the GSI', () => {
      const r = query(store, {
        tableName: 'T',
        indexName: 'gsi1',
        keyConditionExpression: 'gpk = :v',
        expressionAttributeValues: { ':v': { S: 'G' } },
        returnConsumedCapacity: 'INDEXES',
      });
      expect(r.consumedCapacity?.Table).toEqual({ CapacityUnits: 0, ReadCapacityUnits: 0 });
      expect(r.consumedCapacity?.GlobalSecondaryIndexes).toEqual({
        gsi1: { CapacityUnits: 5, ReadCapacityUnits: 5 },
      });
    });
  });
});
