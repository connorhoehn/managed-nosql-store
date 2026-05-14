import { ItemStore } from '../store/ItemStore';
import { StreamViewType } from '../streams/StreamManager';
import { ValidationException } from '../errors';

export function listStreams(store: ItemStore, _body: Record<string, unknown>): object {
  const streams = store.streams.listStreams();
  return {
    Streams: streams.map(s => ({
      StreamArn: s.streamArn,
      TableName: s.tableName,
      StreamLabel: s.streamLabel,
    })),
  };
}

export function describeStream(store: ItemStore, body: Record<string, unknown>): object {
  const { StreamArn } = body as { StreamArn: string };
  const result = store.streams.describeStream(StreamArn);
  const d = result.streamDescription;
  return {
    StreamDescription: {
      StreamArn: d.streamArn,
      TableName: d.tableName,
      StreamStatus: d.streamStatus,
      StreamViewType: d.streamViewType,
      CreationRequestDateTime: d.creationRequestDateTime,
      Shards: d.shards.map(s => ({
        ShardId: s.shardId,
        SequenceNumberRange: {
          StartingSequenceNumber: s.sequenceNumberRange.startingSequenceNumber,
          ...(s.sequenceNumberRange.endingSequenceNumber
            ? { EndingSequenceNumber: s.sequenceNumberRange.endingSequenceNumber }
            : {}),
        },
        ...(s.parentShardId !== undefined ? { ParentShardId: s.parentShardId } : {}),
      })),
    },
  };
}

export function getShardIterator(store: ItemStore, body: Record<string, unknown>): object {
  const { StreamArn, ShardId, ShardIteratorType, SequenceNumber } = body as any;
  const validTypes = ['TRIM_HORIZON', 'LATEST', 'AT_SEQUENCE_NUMBER', 'AFTER_SEQUENCE_NUMBER'];
  if (!validTypes.includes(ShardIteratorType)) {
    throw new ValidationException(`Invalid ShardIteratorType: ${ShardIteratorType}`);
  }
  const iteratorId = store.streams.getShardIterator({
    streamArn: StreamArn,
    shardId: ShardId,
    shardIteratorType: ShardIteratorType,
    sequenceNumber: SequenceNumber,
  });
  return { ShardIterator: iteratorId };
}

export function getRecords(store: ItemStore, body: Record<string, unknown>): object {
  const { ShardIterator, Limit } = body as { ShardIterator: string; Limit?: number };
  // Pass undefined so StreamManager falls back to stream.streamViewType — the
  // stream's own configured view type. Passing a hardcoded 'NEW_AND_OLD_IMAGES'
  // override would silently return full images even for KEYS_ONLY/NEW_IMAGE/OLD_IMAGE
  // streams, which diverges from AWS behaviour.
  const { records, nextShardIterator } = store.streams.getRecords(
    ShardIterator,
    undefined as unknown as StreamViewType,
    Limit ?? 1000,
  );

  const wireRecords = records.map(r => {
    const out: Record<string, unknown> = {
      eventID: r.eventID,
      eventVersion: r.eventVersion,
      eventSource: r.eventSource,
      awsRegion: r.awsRegion,
      eventName: r.eventName,
      dynamodb: r.dynamodb,
    };
    // `userIdentity` is only present on TTL-evicted REMOVE records (see
    // src/streams/projections.ts:StreamUserIdentity). Omitted otherwise so
    // user-initiated DeleteItem records exactly match DynamoDB's wire shape.
    if (r.userIdentity) out['userIdentity'] = r.userIdentity;
    return out;
  });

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
