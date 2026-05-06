#!/usr/bin/env tsx
/**
 * Example DDB Streams consumer with checkpointing and crash recovery.
 *
 * Usage:
 *   tsx examples/stream-consumer.ts
 */
import fs from 'fs';
import { StreamManager } from '../src/streams/StreamManager';
import { StreamRecord } from '../src/streams/projections';
import { TableSchema } from '../src/types';

const CHECKPOINT_FILE = './stream-checkpoint.json';

interface Checkpoint {
  sequenceNumber: string;
  processedAt: number;
}

function loadCheckpoint(): Checkpoint | null {
  try {
    return JSON.parse(fs.readFileSync(CHECKPOINT_FILE, 'utf8'));
  } catch {
    return null;
  }
}

function saveCheckpoint(seqNum: string): void {
  fs.writeFileSync(
    CHECKPOINT_FILE,
    JSON.stringify({ sequenceNumber: seqNum, processedAt: Date.now() })
  );
  console.log(`[CHECKPOINT] Saved: ${seqNum}`);
}

async function processRecord(record: StreamRecord): Promise<void> {
  // Your business logic here
  console.log(`[PROCESS] ${record.eventName}:`, record.dynamodb.Keys);

  if (record.dynamodb.NewImage) {
    console.log('  NewImage:', JSON.stringify(record.dynamodb.NewImage));
  }
  if (record.dynamodb.OldImage) {
    console.log('  OldImage:', JSON.stringify(record.dynamodb.OldImage));
  }

  // Simulate processing delay
  await new Promise(r => setTimeout(r, 100));
}

async function main() {
  const manager = new StreamManager();
  const schema: TableSchema = {
    tableName: 'orders',
    hashKey: { name: 'orderId', type: 'S' },
  };

  // Enable stream (in production, this would already be enabled)
  const streamArn = manager.enableStream('orders', 'NEW_AND_OLD_IMAGES');
  const desc = manager.describeStream(streamArn);
  const shardId = desc.streamDescription.shards[0].shardId;

  // Resume from checkpoint or start from beginning
  const checkpoint = loadCheckpoint();
  let shardIterator: string;

  if (checkpoint) {
    console.log(`[RESUME] From checkpoint: ${checkpoint.sequenceNumber}`);
    shardIterator = manager.getShardIterator({
      streamArn,
      shardId,
      shardIteratorType: 'AFTER_SEQUENCE_NUMBER',
      sequenceNumber: checkpoint.sequenceNumber,
    });
  } else {
    console.log('[START] From TRIM_HORIZON');
    shardIterator = manager.getShardIterator({
      streamArn,
      shardId,
      shardIteratorType: 'TRIM_HORIZON',
    });
  }

  // Poll loop
  let recordsProcessed = 0;
  while (true) {
    const result = manager.getRecords({ shardIterator, limit: 10 }, schema);

    if (result.records.length === 0) {
      console.log('[POLL] No new records, sleeping...');
      await new Promise(r => setTimeout(r, 1000));
      if (!result.nextShardIterator) break;
      shardIterator = result.nextShardIterator;
      continue;
    }

    console.log(`[BATCH] Processing ${result.records.length} records`);
    for (const record of result.records) {
      await processRecord(record);
      saveCheckpoint(record.dynamodb.SequenceNumber);
      recordsProcessed++;
    }

    if (!result.nextShardIterator) {
      console.log('[END] Reached end of stream');
      break;
    }

    shardIterator = result.nextShardIterator;
  }

  console.log(`[SUMMARY] Processed ${recordsProcessed} records total`);
}

main().catch(err => {
  console.error('[ERROR]', err);
  process.exit(1);
});
