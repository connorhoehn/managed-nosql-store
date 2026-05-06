import { ItemStore } from '../store/ItemStore';
import { StreamViewType } from '../streams/StreamManager';
import { ValidationException } from '../errors';

export function listStreams(store: ItemStore, _body: Record<string, unknown>): object {
  const streams = store.streams.listStreams();
  return {
    Streams: streams.map(s => ({
      StreamArn: s.streamArn,
      TableName: s.tableName,
      StreamLabel: s.streamArn.split('/stream/')[1] ?? '',
    })),
  };
}

export function describeStream(store: ItemStore, body: Record<string, unknown>): object {
  const { StreamArn } = body as { StreamArn: string };
  const info = store.streams.describeStream(StreamArn);
  if (!info) throw new ValidationException(`Stream not found: ${StreamArn}`);
  return {
    StreamDescription: {
      StreamArn: info.streamArn,
      TableName: info.tableName,
      StreamStatus: 'ENABLED',
      StreamViewType: 'NEW_AND_OLD_IMAGES',
      Shards: [
        {
          ShardId: info.shardId,
          SequenceNumberRange: {
            StartingSequenceNumber: info.sequenceNumberRange.startingSequenceNumber,
          },
        },
      ],
    },
  };
}

export function getShardIterator(store: ItemStore, body: Record<string, unknown>): object {
  const { StreamArn, ShardId, ShardIteratorType, SequenceNumber } = body as any;
  const validTypes = ['TRIM_HORIZON', 'LATEST', 'AT_SEQUENCE_NUMBER', 'AFTER_SEQUENCE_NUMBER'];
  if (!validTypes.includes(ShardIteratorType)) {
    throw new ValidationException(`Invalid ShardIteratorType: ${ShardIteratorType}`);
  }
  const iteratorId = store.streams.getShardIterator(
    StreamArn,
    ShardId,
    ShardIteratorType,
    SequenceNumber,
  );
  return { ShardIterator: iteratorId };
}

export function getRecords(store: ItemStore, body: Record<string, unknown>): object {
  const { ShardIterator, Limit } = body as { ShardIterator: string; Limit?: number };
  const viewType: StreamViewType = 'NEW_AND_OLD_IMAGES';

  const { records, nextShardIterator } = store.streams.getRecords(ShardIterator, viewType, Limit ?? 1000);

  const wireRecords = records.map((r, idx) => ({
    eventID: String(idx + 1),
    eventVersion: '1.1',
    eventSource: 'aws:dynamodb',
    awsRegion: 'local',
    eventName: r.eventName,
    dynamodb: {
      ApproximateCreationDateTime: r.approximateCreationDateTime,
      Keys: r.keys,
      ...(r.newImage ? { NewImage: r.newImage } : {}),
      ...(r.oldImage ? { OldImage: r.oldImage } : {}),
      SequenceNumber: r.sequenceNumber,
      SizeBytes: r.sizeBytes,
      StreamViewType: viewType,
    },
  }));

  const resp: Record<string, unknown> = { Records: wireRecords };
  if (nextShardIterator) resp['NextShardIterator'] = nextShardIterator;
  return resp;
}

export function updateTimeToLive(store: ItemStore, body: Record<string, unknown>): object {
  const { TableName, TimeToLiveSpecification } = body as {
    TableName: string;
    TimeToLiveSpecification: { Enabled: boolean; AttributeName: string };
  };
  store.setTtlAttribute(TableName, TimeToLiveSpecification.Enabled ? TimeToLiveSpecification.AttributeName : undefined);
  return {
    TimeToLiveSpecification: {
      Enabled: TimeToLiveSpecification.Enabled,
      AttributeName: TimeToLiveSpecification.AttributeName,
    },
  };
}

export function enableStream(store: ItemStore, tableName: string): string {
  return store.streams.enableStream(tableName);
}
