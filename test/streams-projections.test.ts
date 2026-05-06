import { describe, it, expect } from 'vitest';
import {
  projectStreamRecord,
  type ChangeFeedEntry,
  type StreamViewType,
} from '../src/streams/projections';
import { TableSchema } from '../src/types';

const schema: TableSchema = {
  tableName: 'test-table',
  hashKey: { name: 'pk', type: 'S' },
  sortKey: { name: 'sk', type: 'S' },
};

describe('Stream Projections', () => {
  describe('INSERT events', () => {
    const insertEntry: ChangeFeedEntry = {
      tableName: 'test-table',
      eventName: 'INSERT',
      newImage: { pk: { S: 'item1' }, sk: { S: 'v1' }, data: { S: 'new data' } },
      oldImage: undefined,
      sequenceNumber: '000000000000000000001',
      approximateCreationDateTime: 1746489600,
    };

    it('KEYS_ONLY projection', () => {
      const record = projectStreamRecord(insertEntry, 'KEYS_ONLY', schema);
      expect(record.eventName).toBe('INSERT');
      expect(record.dynamodb.Keys).toEqual({ pk: { S: 'item1' }, sk: { S: 'v1' } });
      expect(record.dynamodb.NewImage).toBeUndefined();
      expect(record.dynamodb.OldImage).toBeUndefined();
      expect(record.dynamodb.StreamViewType).toBe('KEYS_ONLY');
    });

    it('NEW_IMAGE projection', () => {
      const record = projectStreamRecord(insertEntry, 'NEW_IMAGE', schema);
      expect(record.dynamodb.Keys).toEqual({ pk: { S: 'item1' }, sk: { S: 'v1' } });
      expect(record.dynamodb.NewImage).toEqual({
        pk: { S: 'item1' },
        sk: { S: 'v1' },
        data: { S: 'new data' },
      });
      expect(record.dynamodb.OldImage).toBeUndefined();
    });

    it('OLD_IMAGE projection (no old image on INSERT)', () => {
      const record = projectStreamRecord(insertEntry, 'OLD_IMAGE', schema);
      expect(record.dynamodb.Keys).toEqual({ pk: { S: 'item1' }, sk: { S: 'v1' } });
      expect(record.dynamodb.NewImage).toBeUndefined();
      expect(record.dynamodb.OldImage).toBeUndefined(); // No old image on INSERT
    });

    it('NEW_AND_OLD_IMAGES projection (no old image on INSERT)', () => {
      const record = projectStreamRecord(insertEntry, 'NEW_AND_OLD_IMAGES', schema);
      expect(record.dynamodb.NewImage).toEqual({
        pk: { S: 'item1' },
        sk: { S: 'v1' },
        data: { S: 'new data' },
      });
      expect(record.dynamodb.OldImage).toBeUndefined(); // No old image on INSERT
    });
  });

  describe('MODIFY events', () => {
    const modifyEntry: ChangeFeedEntry = {
      tableName: 'test-table',
      eventName: 'MODIFY',
      newImage: { pk: { S: 'item2' }, sk: { S: 'v2' }, data: { S: 'updated' }, count: { N: '5' } },
      oldImage: { pk: { S: 'item2' }, sk: { S: 'v2' }, data: { S: 'old' }, count: { N: '3' } },
      sequenceNumber: '000000000000000000002',
      approximateCreationDateTime: 1746489700,
    };

    it('KEYS_ONLY projection', () => {
      const record = projectStreamRecord(modifyEntry, 'KEYS_ONLY', schema);
      expect(record.eventName).toBe('MODIFY');
      expect(record.dynamodb.Keys).toEqual({ pk: { S: 'item2' }, sk: { S: 'v2' } });
      expect(record.dynamodb.NewImage).toBeUndefined();
      expect(record.dynamodb.OldImage).toBeUndefined();
    });

    it('NEW_IMAGE projection', () => {
      const record = projectStreamRecord(modifyEntry, 'NEW_IMAGE', schema);
      expect(record.dynamodb.NewImage).toEqual({
        pk: { S: 'item2' },
        sk: { S: 'v2' },
        data: { S: 'updated' },
        count: { N: '5' },
      });
      expect(record.dynamodb.OldImage).toBeUndefined();
    });

    it('OLD_IMAGE projection', () => {
      const record = projectStreamRecord(modifyEntry, 'OLD_IMAGE', schema);
      expect(record.dynamodb.OldImage).toEqual({
        pk: { S: 'item2' },
        sk: { S: 'v2' },
        data: { S: 'old' },
        count: { N: '3' },
      });
      expect(record.dynamodb.NewImage).toBeUndefined();
    });

    it('NEW_AND_OLD_IMAGES projection', () => {
      const record = projectStreamRecord(modifyEntry, 'NEW_AND_OLD_IMAGES', schema);
      expect(record.dynamodb.NewImage).toEqual({
        pk: { S: 'item2' },
        sk: { S: 'v2' },
        data: { S: 'updated' },
        count: { N: '5' },
      });
      expect(record.dynamodb.OldImage).toEqual({
        pk: { S: 'item2' },
        sk: { S: 'v2' },
        data: { S: 'old' },
        count: { N: '3' },
      });
    });
  });

  describe('REMOVE events', () => {
    const removeEntry: ChangeFeedEntry = {
      tableName: 'test-table',
      eventName: 'REMOVE',
      newImage: undefined,
      oldImage: { pk: { S: 'item3' }, sk: { S: 'v3' }, data: { S: 'deleted item' } },
      sequenceNumber: '000000000000000000003',
      approximateCreationDateTime: 1746489800,
    };

    it('KEYS_ONLY projection', () => {
      const record = projectStreamRecord(removeEntry, 'KEYS_ONLY', schema);
      expect(record.eventName).toBe('REMOVE');
      expect(record.dynamodb.Keys).toEqual({ pk: { S: 'item3' }, sk: { S: 'v3' } });
      expect(record.dynamodb.NewImage).toBeUndefined();
      expect(record.dynamodb.OldImage).toBeUndefined();
    });

    it('NEW_IMAGE projection (no new image on REMOVE)', () => {
      const record = projectStreamRecord(removeEntry, 'NEW_IMAGE', schema);
      expect(record.dynamodb.NewImage).toBeUndefined(); // No new image on REMOVE
      expect(record.dynamodb.OldImage).toBeUndefined();
    });

    it('OLD_IMAGE projection', () => {
      const record = projectStreamRecord(removeEntry, 'OLD_IMAGE', schema);
      expect(record.dynamodb.OldImage).toEqual({
        pk: { S: 'item3' },
        sk: { S: 'v3' },
        data: { S: 'deleted item' },
      });
      expect(record.dynamodb.NewImage).toBeUndefined();
    });

    it('NEW_AND_OLD_IMAGES projection (no new image on REMOVE)', () => {
      const record = projectStreamRecord(removeEntry, 'NEW_AND_OLD_IMAGES', schema);
      expect(record.dynamodb.OldImage).toEqual({
        pk: { S: 'item3' },
        sk: { S: 'v3' },
        data: { S: 'deleted item' },
      });
      expect(record.dynamodb.NewImage).toBeUndefined(); // No new image on REMOVE
    });
  });

  describe('Event metadata', () => {
    it('includes sequence number', () => {
      const entry: ChangeFeedEntry = {
        tableName: 'test',
        eventName: 'INSERT',
        newImage: { pk: { S: 'x' }, sk: { S: 'y' } },
        sequenceNumber: '000000000000000012345',
        approximateCreationDateTime: 1746489600,
      };

      const record = projectStreamRecord(entry, 'KEYS_ONLY', schema);
      expect(record.dynamodb.SequenceNumber).toBe('000000000000000012345');
      expect(record.eventID).toBe('000000000000000012345');
    });

    it('includes approximate creation timestamp', () => {
      const entry: ChangeFeedEntry = {
        tableName: 'test',
        eventName: 'INSERT',
        newImage: { pk: { S: 'x' }, sk: { S: 'y' } },
        sequenceNumber: '000000000000000000001',
        approximateCreationDateTime: 1746489999,
      };

      const record = projectStreamRecord(entry, 'KEYS_ONLY', schema);
      expect(record.dynamodb.ApproximateCreationDateTime).toBe(1746489999);
    });

    it('estimates size bytes', () => {
      const entry: ChangeFeedEntry = {
        tableName: 'test',
        eventName: 'MODIFY',
        newImage: { pk: { S: 'a' }, sk: { S: 'b' }, data: { S: 'new' } },
        oldImage: { pk: { S: 'a' }, sk: { S: 'b' }, data: { S: 'old' } },
        sequenceNumber: '000000000000000000001',
        approximateCreationDateTime: 1746489600,
      };

      const record = projectStreamRecord(entry, 'NEW_AND_OLD_IMAGES', schema);
      expect(record.dynamodb.SizeBytes).toBeGreaterThan(0);
    });

    it('sets eventVersion and eventSource', () => {
      const entry: ChangeFeedEntry = {
        tableName: 'test',
        eventName: 'INSERT',
        newImage: { pk: { S: 'x' }, sk: { S: 'y' } },
        sequenceNumber: '000000000000000000001',
        approximateCreationDateTime: 1746489600,
      };

      const record = projectStreamRecord(entry, 'KEYS_ONLY', schema);
      expect(record.eventVersion).toBe('1.1');
      expect(record.eventSource).toBe('aws:dynamodb');
      expect(record.awsRegion).toBe('local');
    });
  });

  describe('Table without sort key', () => {
    const schemaNoSK: TableSchema = {
      tableName: 'simple-table',
      hashKey: { name: 'id', type: 'S' },
    };

    it('extracts keys correctly for table with only hash key', () => {
      const entry: ChangeFeedEntry = {
        tableName: 'simple-table',
        eventName: 'INSERT',
        newImage: { id: { S: 'item1' }, value: { N: '42' } },
        sequenceNumber: '000000000000000000001',
        approximateCreationDateTime: 1746489600,
      };

      const record = projectStreamRecord(entry, 'KEYS_ONLY', schemaNoSK);
      expect(record.dynamodb.Keys).toEqual({ id: { S: 'item1' } });
      expect(Object.keys(record.dynamodb.Keys)).toHaveLength(1); // Only hash key
    });
  });
});
