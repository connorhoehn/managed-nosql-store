import { Item, Key, TableSchema } from '../types';

export type StreamViewType = 'KEYS_ONLY' | 'NEW_IMAGE' | 'OLD_IMAGE' | 'NEW_AND_OLD_IMAGES';
export type EventName = 'INSERT' | 'MODIFY' | 'REMOVE';

export interface ChangeFeedEntry {
  tableName: string;
  eventName: EventName;
  newImage?: Item;
  oldImage?: Item;
  sequenceNumber: string;
  approximateCreationDateTime: number; // Unix epoch seconds
}

export interface StreamRecord {
  eventID: string;
  eventVersion: string;
  eventSource: string;
  awsRegion: string;
  dynamodb: {
    ApproximateCreationDateTime: number;
    Keys: Key;
    NewImage?: Item;
    OldImage?: Item;
    SequenceNumber: string;
    SizeBytes: number;
    StreamViewType: StreamViewType;
  };
  eventName: EventName;
}

export function projectStreamRecord(
  entry: ChangeFeedEntry,
  viewType: StreamViewType,
  schema: TableSchema
): StreamRecord {
  const keys = extractKeys(entry.newImage || entry.oldImage!, schema);

  const dynamodb: StreamRecord['dynamodb'] = {
    ApproximateCreationDateTime: entry.approximateCreationDateTime,
    Keys: keys,
    SequenceNumber: entry.sequenceNumber,
    SizeBytes: estimateSize(entry),
    StreamViewType: viewType,
  };

  // Apply view type projection
  switch (viewType) {
    case 'KEYS_ONLY':
      // Keys already included
      break;
    case 'NEW_IMAGE':
      if (entry.newImage) dynamodb.NewImage = entry.newImage;
      break;
    case 'OLD_IMAGE':
      if (entry.oldImage) dynamodb.OldImage = entry.oldImage;
      break;
    case 'NEW_AND_OLD_IMAGES':
      if (entry.newImage) dynamodb.NewImage = entry.newImage;
      if (entry.oldImage) dynamodb.OldImage = entry.oldImage;
      break;
  }

  return {
    eventID: entry.sequenceNumber,
    eventVersion: '1.1',
    eventSource: 'aws:dynamodb',
    awsRegion: 'local',
    dynamodb,
    eventName: entry.eventName,
  };
}

function extractKeys(item: Item, schema: TableSchema): Key {
  const keys: Key = {};
  keys[schema.hashKey.name] = item[schema.hashKey.name];
  if (schema.sortKey) {
    keys[schema.sortKey.name] = item[schema.sortKey.name];
  }
  return keys;
}

function estimateSize(entry: ChangeFeedEntry): number {
  let size = 0;
  if (entry.newImage) size += JSON.stringify(entry.newImage).length;
  if (entry.oldImage) size += JSON.stringify(entry.oldImage).length;
  return size;
}
