import { TableSchema } from '../types';
import { ShardIteratorManager, ShardIteratorType } from './ShardIteratorManager';
import { ChangeFeedEntry, projectStreamRecord, StreamRecord, StreamViewType } from './projections';
import { ResourceNotFoundException, ValidationException } from '../errors';

export interface Stream {
  streamArn: string;
  tableName: string;
  streamLabel: string;
  streamStatus: 'ENABLING' | 'ENABLED' | 'DISABLING' | 'DISABLED';
  streamViewType: StreamViewType;
  creationRequestDateTime: number;
}

export interface Shard {
  shardId: string;
  sequenceNumberRange: {
    startingSequenceNumber: string;
    endingSequenceNumber?: string; // undefined if shard is open
  };
}

export interface DescribeStreamOutput {
  streamDescription: {
    streamArn: string;
    streamLabel: string;
    streamStatus: 'ENABLED' | 'DISABLED';
    streamViewType: StreamViewType;
    creationRequestDateTime: number;
    tableName: string;
    shards: Shard[];
  };
}

export interface GetShardIteratorInput {
  streamArn: string;
  shardId: string;
  shardIteratorType: ShardIteratorType;
  sequenceNumber?: string;
}

export interface GetRecordsInput {
  shardIterator: string;
  limit?: number;
}

export interface GetRecordsOutput {
  records: StreamRecord[];
  nextShardIterator?: string;
}

export class StreamManager {
  private streams = new Map<string, Stream>();
  private changeFeedsByTable = new Map<string, ChangeFeedEntry[]>();
  private iteratorManager = new ShardIteratorManager();

  constructor() {}

  enableStream(tableName: string, streamViewType: StreamViewType): string {
    const streamArn = this.generateStreamArn(tableName);
    const stream: Stream = {
      streamArn,
      tableName,
      streamLabel: new Date().toISOString(),
      streamStatus: 'ENABLED',
      streamViewType,
      creationRequestDateTime: Date.now(),
    };
    this.streams.set(streamArn, stream);
    this.changeFeedsByTable.set(tableName, []);
    return streamArn;
  }

  appendToChangeFeed(entry: ChangeFeedEntry): void {
    const entries = this.changeFeedsByTable.get(entry.tableName);
    if (entries) {
      entries.push(entry);
    }
  }

  describeStream(streamArn: string): DescribeStreamOutput {
    const stream = this.streams.get(streamArn);
    if (!stream) {
      throw new ResourceNotFoundException(`Stream not found: ${streamArn}`);
    }

    const entries = this.changeFeedsByTable.get(stream.tableName) || [];
    const shardId = `shardId-${stream.tableName}-0`;

    return {
      streamDescription: {
        streamArn: stream.streamArn,
        streamLabel: stream.streamLabel,
        streamStatus: stream.streamStatus === 'ENABLING' || stream.streamStatus === 'ENABLED' ? 'ENABLED' : 'DISABLED',
        streamViewType: stream.streamViewType,
        creationRequestDateTime: stream.creationRequestDateTime,
        tableName: stream.tableName,
        shards: [
          {
            shardId,
            sequenceNumberRange: {
              startingSequenceNumber: '000000000000000000000',
              endingSequenceNumber: entries.length > 0 ? undefined : '000000000000000000000', // Open shard
            },
          },
        ],
      },
    };
  }

  getShardIterator(input: GetShardIteratorInput): string {
    const stream = this.streams.get(input.streamArn);
    if (!stream) {
      throw new ResourceNotFoundException(`Stream not found: ${input.streamArn}`);
    }

    const entries = this.changeFeedsByTable.get(stream.tableName) || [];
    const iteratorId = this.iteratorManager.createIterator(
      stream.tableName,
      input.shardId,
      input.shardIteratorType,
      input.sequenceNumber,
      0,
      entries.length
    );

    return iteratorId;
  }

  getRecords(input: GetRecordsInput, schema: TableSchema): GetRecordsOutput {
    const iter = this.iteratorManager.getIterator(input.shardIterator);
    if (!iter) {
      throw new ValidationException('Iterator expired or invalid');
    }

    const stream = Array.from(this.streams.values()).find(s => s.tableName === iter.tableName);
    if (!stream) {
      throw new ResourceNotFoundException(`Stream not found for table: ${iter.tableName}`);
    }

    const entries = this.changeFeedsByTable.get(iter.tableName) || [];
    const limit = input.limit || 1000;
    const recordsToReturn = entries.slice(iter.position, iter.position + limit);

    const records = recordsToReturn.map(entry =>
      projectStreamRecord(entry, stream.streamViewType, schema)
    );

    let nextShardIterator: string | undefined;
    if (recordsToReturn.length > 0) {
      nextShardIterator = this.iteratorManager.advanceIterator(
        input.shardIterator,
        recordsToReturn.length
      );
    }

    return {
      records,
      nextShardIterator,
    };
  }

  private generateStreamArn(tableName: string): string {
    const timestamp = new Date().toISOString();
    return `arn:aws:dynamodb:local:000000000000:table/${tableName}/stream/${timestamp}`;
  }
}
