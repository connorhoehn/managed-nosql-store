import { Item, TableSchema } from '../types';
import { ShardIteratorManager, ShardIteratorType } from './ShardIteratorManager';
import { ChangeFeedEntry, EventName, projectStreamRecord, StreamRecord, StreamViewType } from './projections';
import { ResourceNotFoundException, ValidationException } from '../errors';

export { StreamViewType };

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
  private streamArnByTable = new Map<string, string>();
  private changeFeedsByTable = new Map<string, ChangeFeedEntry[]>();
  private schemasByTable = new Map<string, TableSchema>();
  private iteratorManager = new ShardIteratorManager();
  private seqCounter = 0;

  constructor() {}

  enableStream(tableName: string, schemaOrViewType?: TableSchema | StreamViewType, explicitViewType?: StreamViewType): string {
    let schema: TableSchema | undefined;
    let viewType: StreamViewType;

    if (typeof schemaOrViewType === 'string') {
      schema = undefined;
      viewType = schemaOrViewType;
    } else {
      schema = schemaOrViewType;
      viewType = explicitViewType ?? (schema?.streamViewType as StreamViewType | undefined) ?? 'NEW_AND_OLD_IMAGES';
    }

    const streamArn = this.generateStreamArn(tableName);
    const stream: Stream = {
      streamArn,
      tableName,
      streamLabel: new Date().toISOString(),
      streamStatus: 'ENABLED',
      streamViewType: viewType,
      creationRequestDateTime: Date.now(),
    };
    this.streams.set(streamArn, stream);
    this.streamArnByTable.set(tableName, streamArn);
    this.changeFeedsByTable.set(tableName, []);
    if (schema) this.schemasByTable.set(tableName, schema);
    return streamArn;
  }

  getStreamArn(tableName: string): string | undefined {
    return this.streamArnByTable.get(tableName);
  }

  removeStream(tableName: string): void {
    const arn = this.streamArnByTable.get(tableName);
    if (arn) this.streams.delete(arn);
    this.streamArnByTable.delete(tableName);
    this.changeFeedsByTable.delete(tableName);
    this.schemasByTable.delete(tableName);
  }

  listStreams(): Array<{ streamArn: string; tableName: string; streamLabel: string }> {
    return Array.from(this.streams.values()).map(s => ({
      streamArn: s.streamArn,
      tableName: s.tableName,
      streamLabel: s.streamLabel,
    }));
  }

  addRecord(tableName: string, schema: TableSchema, eventName: EventName, newItem?: Item, oldItem?: Item): void {
    const seq = String(this.seqCounter++).padStart(21, '0');
    const entry: ChangeFeedEntry = {
      tableName,
      eventName,
      newImage: newItem,
      oldImage: oldItem,
      sequenceNumber: seq,
      approximateCreationDateTime: Math.floor(Date.now() / 1000),
    };
    if (!this.schemasByTable.has(tableName)) this.schemasByTable.set(tableName, schema);
    this.appendToChangeFeed(entry);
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

  getShardIterator(input: GetShardIteratorInput): string;
  getShardIterator(streamArn: string, shardId: string, shardIteratorType: ShardIteratorType, sequenceNumber?: string): string;
  getShardIterator(arg1: GetShardIteratorInput | string, shardId?: string, shardIteratorType?: ShardIteratorType, sequenceNumber?: string): string {
    const input: GetShardIteratorInput = typeof arg1 === 'string'
      ? { streamArn: arg1, shardId: shardId!, shardIteratorType: shardIteratorType!, sequenceNumber }
      : arg1;

    const stream = this.streams.get(input.streamArn);
    if (!stream) {
      throw new ResourceNotFoundException(`Stream not found: ${input.streamArn}`);
    }

    const entries = this.changeFeedsByTable.get(stream.tableName) || [];
    return this.iteratorManager.createIterator(
      stream.tableName,
      input.shardId,
      input.shardIteratorType,
      input.sequenceNumber,
      0,
      entries.length
    );
  }

  getRecords(input: GetRecordsInput, schema: TableSchema): GetRecordsOutput;
  getRecords(shardIterator: string, viewTypeOverride: StreamViewType, limit?: number): GetRecordsOutput;
  getRecords(arg1: GetRecordsInput | string, arg2: TableSchema | StreamViewType, arg3?: number): GetRecordsOutput {
    let shardIterator: string;
    let viewTypeOverride: StreamViewType | undefined;
    let limit: number;
    let schema: TableSchema | undefined;

    if (typeof arg1 === 'string') {
      shardIterator = arg1;
      viewTypeOverride = arg2 as StreamViewType;
      limit = arg3 ?? 1000;
    } else {
      shardIterator = arg1.shardIterator;
      limit = arg1.limit ?? 1000;
      schema = arg2 as TableSchema;
    }

    const iter = this.iteratorManager.getIterator(shardIterator);
    if (!iter) {
      throw new ValidationException('Iterator expired or invalid');
    }

    const stream = Array.from(this.streams.values()).find(s => s.tableName === iter.tableName);
    if (!stream) {
      throw new ResourceNotFoundException(`Stream not found for table: ${iter.tableName}`);
    }

    const effectiveSchema = schema ?? this.schemasByTable.get(iter.tableName);
    if (!effectiveSchema) {
      throw new ValidationException(`No schema stored for table: ${iter.tableName}`);
    }

    const viewType = viewTypeOverride ?? stream.streamViewType;
    const entries = this.changeFeedsByTable.get(iter.tableName) || [];
    const recordsToReturn = entries.slice(iter.position, iter.position + limit);

    const records = recordsToReturn.map(entry => projectStreamRecord(entry, viewType, effectiveSchema));

    let nextShardIterator: string | undefined;
    if (recordsToReturn.length > 0) {
      nextShardIterator = this.iteratorManager.advanceIterator(shardIterator, recordsToReturn.length);
    }

    return { records, nextShardIterator };
  }

  private generateStreamArn(tableName: string): string {
    const timestamp = new Date().toISOString();
    return `arn:aws:dynamodb:local:000000000000:table/${tableName}/stream/${timestamp}`;
  }
}
