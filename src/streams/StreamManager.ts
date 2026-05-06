import { Item, Key, TableSchema } from '../types';

export type StreamViewType = 'KEYS_ONLY' | 'NEW_IMAGE' | 'OLD_IMAGE' | 'NEW_AND_OLD_IMAGES';
export type EventName = 'INSERT' | 'MODIFY' | 'REMOVE';

export interface ChangeRecord {
  sequenceNumber: string;
  eventName: EventName;
  keys: Key;
  newImage?: Item;
  oldImage?: Item;
  approximateCreationDateTime: number;
  sizeBytes: number;
}

interface ShardIteratorState {
  tableName: string;
  position: number; // index into the records array
  expiresAt: number;
}

/** In-memory streams implementation covering all 4 projection types and 4 iterator types. */
export class StreamManager {
  private records = new Map<string, ChangeRecord[]>(); // tableName → records
  private streamArns = new Map<string, string>();       // tableName → streamArn
  private iterators = new Map<string, ShardIteratorState>(); // iteratorId → state
  private sequences = new Map<string, number>();        // tableName → counter

  private static readonly ITERATOR_TTL_MS = 15 * 60 * 1000; // 15 minutes
  private static readonly MAX_RECORDS = 1000;               // per shard, in-memory cap

  enableStream(tableName: string): string {
    if (!this.streamArns.has(tableName)) {
      const ts = new Date().toISOString();
      const arn = `arn:aws:dynamodb:local:000000000000:table/${tableName}/stream/${ts}`;
      this.streamArns.set(tableName, arn);
      this.records.set(tableName, []);
      this.sequences.set(tableName, 0);
    }
    return this.streamArns.get(tableName)!;
  }

  getStreamArn(tableName: string): string | undefined {
    return this.streamArns.get(tableName);
  }

  addRecord(
    tableName: string,
    schema: TableSchema,
    eventName: EventName,
    newItem?: Item,
    oldItem?: Item,
  ): void {
    if (!this.streamArns.has(tableName)) return;

    const seq = (this.sequences.get(tableName) ?? 0) + 1;
    this.sequences.set(tableName, seq);
    const sequenceNumber = String(seq).padStart(21, '0');

    const keys = extractKeys(schema, newItem ?? oldItem!);

    const record: ChangeRecord = {
      sequenceNumber,
      eventName,
      keys,
      newImage: newItem,
      oldImage: oldItem,
      approximateCreationDateTime: Math.floor(Date.now() / 1000),
      sizeBytes: estimateSize(newItem ?? oldItem ?? {}),
    };

    const list = this.records.get(tableName) ?? [];
    list.push(record);
    // Trim to cap to avoid unbounded memory
    if (list.length > StreamManager.MAX_RECORDS) list.shift();
    this.records.set(tableName, list);
  }

  listStreams(): Array<{ streamArn: string; tableName: string }> {
    return Array.from(this.streamArns.entries()).map(([tableName, streamArn]) => ({
      streamArn,
      tableName,
    }));
  }

  describeStream(streamArn: string): { streamArn: string; tableName: string; shardId: string; sequenceNumberRange: { startingSequenceNumber: string; endingSequenceNumber?: string } } | undefined {
    for (const [tableName, arn] of this.streamArns.entries()) {
      if (arn === streamArn) {
        const records = this.records.get(tableName) ?? [];
        const start = records[0]?.sequenceNumber ?? '000000000000000000001';
        return {
          streamArn,
          tableName,
          shardId: `shardId-${tableName}-0`,
          sequenceNumberRange: { startingSequenceNumber: start },
        };
      }
    }
    return undefined;
  }

  /** Returns table name for a stream ARN, or undefined if not found. */
  tableNameForArn(streamArn: string): string | undefined {
    for (const [tableName, arn] of this.streamArns.entries()) {
      if (arn === streamArn) return tableName;
    }
    return undefined;
  }

  getShardIterator(
    streamArn: string,
    shardId: string,
    iteratorType: 'TRIM_HORIZON' | 'LATEST' | 'AT_SEQUENCE_NUMBER' | 'AFTER_SEQUENCE_NUMBER',
    sequenceNumber?: string,
  ): string {
    const tableName = this.tableNameForArn(streamArn);
    if (!tableName) throw new Error(`Stream not found: ${streamArn}`);

    const records = this.records.get(tableName) ?? [];
    let position: number;

    switch (iteratorType) {
      case 'TRIM_HORIZON':
        position = 0;
        break;
      case 'LATEST':
        position = records.length;
        break;
      case 'AT_SEQUENCE_NUMBER': {
        const idx = records.findIndex(r => r.sequenceNumber === sequenceNumber);
        position = idx >= 0 ? idx : records.length;
        break;
      }
      case 'AFTER_SEQUENCE_NUMBER': {
        const idx = records.findIndex(r => r.sequenceNumber === sequenceNumber);
        position = idx >= 0 ? idx + 1 : records.length;
        break;
      }
    }

    const iteratorId = `iter-${tableName}-${Date.now()}-${Math.random().toString(36).slice(2)}`;
    this.iterators.set(iteratorId, {
      tableName,
      position,
      expiresAt: Date.now() + StreamManager.ITERATOR_TTL_MS,
    });
    return iteratorId;
  }

  getRecords(
    iteratorId: string,
    viewType: StreamViewType,
    limit = 1000,
  ): { records: ChangeRecord[]; nextShardIterator?: string } {
    this.pruneExpiredIterators();
    const state = this.iterators.get(iteratorId);
    if (!state) throw new Error(`Shard iterator expired or not found: ${iteratorId}`);
    if (Date.now() > state.expiresAt) {
      this.iterators.delete(iteratorId);
      throw new Error(`Shard iterator expired: ${iteratorId}`);
    }

    const allRecords = this.records.get(state.tableName) ?? [];
    const batch = allRecords.slice(state.position, state.position + limit);
    const newPosition = state.position + batch.length;

    state.position = newPosition;
    state.expiresAt = Date.now() + StreamManager.ITERATOR_TTL_MS;

    const projected = batch.map(r => projectRecord(r, viewType));

    // Always return a next iterator unless shard is sealed
    const nextIteratorId = `iter-${state.tableName}-${Date.now()}-${Math.random().toString(36).slice(2)}`;
    this.iterators.set(nextIteratorId, {
      tableName: state.tableName,
      position: newPosition,
      expiresAt: Date.now() + StreamManager.ITERATOR_TTL_MS,
    });

    return { records: projected, nextShardIterator: nextIteratorId };
  }

  private pruneExpiredIterators(): void {
    const now = Date.now();
    for (const [id, state] of this.iterators.entries()) {
      if (now > state.expiresAt) this.iterators.delete(id);
    }
  }
}

function extractKeys(schema: TableSchema, item: Item): Key {
  const keys: Key = { [schema.hashKey.name]: item[schema.hashKey.name] };
  if (schema.sortKey) keys[schema.sortKey.name] = item[schema.sortKey.name];
  return keys;
}

function estimateSize(item: Item): number {
  return JSON.stringify(item).length;
}

function projectRecord(record: ChangeRecord, viewType: StreamViewType): ChangeRecord {
  switch (viewType) {
    case 'KEYS_ONLY':
      return { ...record, newImage: undefined, oldImage: undefined };
    case 'NEW_IMAGE':
      return { ...record, oldImage: undefined };
    case 'OLD_IMAGE':
      return { ...record, newImage: undefined };
    case 'NEW_AND_OLD_IMAGES':
      return record;
  }
}
