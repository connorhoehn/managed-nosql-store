# DDB Streams Consumer Guide

This guide explains how to consume DDB Streams from managed-nosql-store with at-least-once delivery guarantees.

## Implementation: InMemoryChangeFeed

Under the hood, `StreamManager` (`src/streams/StreamManager.ts`) backs each
streamed table with one `InMemoryChangeFeed` from distributed-core — a
bounded in-memory ring of mutations. Wire-level `SequenceNumber`s are minted
from the feed's monotonic per-table seq, projected to the DDB
21-digit zero-padded decimal format. `appendToChangeFeed()` is preserved as a
public surface for tests and for callers injecting pre-shaped entries (e.g.
cross-DC replication).

Because the feed is a bounded ring, **records that have been evicted before a
consumer reads them are gone**. The HTTP `GetRecords` path detects this
up-front and surfaces it as `ValidationException` with a message of the form:

```
Shard iterator points to evicted data (cursor=<N>, oldest=<M>)
```

When using `StreamManager` programmatically, the underlying primitive throws
`CursorEvictedError` (re-exported from `managed-nosql-store/streams`); the
HTTP layer translates this into the validation error above so AWS SDK
clients see a familiar shape. A consumer that hits this should re-acquire a
fresh iterator with `TRIM_HORIZON` (replay all retained data) or `LATEST`
(skip to the live tail) and accept that the gap of evicted records will not
be redelivered.

## At-Least-Once Delivery Pattern

DDB Streams provide **at-least-once delivery**: the same record may be delivered multiple times (e.g., after consumer crash/restart). Consumers must implement **deduplication** to handle duplicate records idempotently.

### Checkpointing Strategy

1. **Read records** from GetRecords
2. **Process each record** (write to database, send notification, etc.)
3. **Save checkpoint** (sequence number of last successfully processed record)
4. On **crash/restart**, resume from checkpoint using `AFTER_SEQUENCE_NUMBER`

### Deduplication

Deduplicate using composite key: `(PK, SK, sequenceNumber)`. If your processing is idempotent (e.g., upsert to database keyed by PK+SK), explicit deduplication may not be needed.

---

## Sample Consumer (TypeScript)

See `examples/stream-consumer.ts` for a full example.

### Basic Consumer

```typescript
import { StreamManager } from 'managed-nosql-store/streams';
import { TableSchema } from 'managed-nosql-store';

const manager = new StreamManager();
const schema: TableSchema = {
  tableName: 'orders',
  hashKey: { name: 'orderId', type: 'S' },
};

// Enable stream
const streamArn = manager.enableStream('orders', 'NEW_AND_OLD_IMAGES');
const desc = manager.describeStream(streamArn);
const shardId = desc.streamDescription.shards[0].shardId;

// Get iterator (start from oldest record)
let shardIterator = manager.getShardIterator({
  streamArn,
  shardId,
  shardIteratorType: 'TRIM_HORIZON',
});

// Poll loop
while (true) {
  const result = manager.getRecords({ shardIterator }, schema);
  
  for (const record of result.records) {
    console.log(`Processing ${record.eventName}:`, record.dynamodb.Keys);
    // Process record...
  }
  
  if (!result.nextShardIterator) break; // End of stream
  shardIterator = result.nextShardIterator;
  
  await new Promise(r => setTimeout(r, 1000)); // Poll delay
}
```

### Consumer with Checkpointing

```typescript
import fs from 'fs';

const CHECKPOINT_FILE = './checkpoint.json';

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
}

async function consumeWithCheckpointing() {
  const checkpoint = loadCheckpoint();
  
  let shardIterator = checkpoint
    ? manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'AFTER_SEQUENCE_NUMBER',
        sequenceNumber: checkpoint.sequenceNumber,
      })
    : manager.getShardIterator({
        streamArn,
        shardId,
        shardIteratorType: 'TRIM_HORIZON',
      });

  while (true) {
    const result = manager.getRecords({ shardIterator }, schema);
    
    for (const record of result.records) {
      await processRecord(record);
      saveCheckpoint(record.dynamodb.SequenceNumber);
    }
    
    if (!result.nextShardIterator) break;
    shardIterator = result.nextShardIterator;
    
    await new Promise(r => setTimeout(r, 1000));
  }
}

async function processRecord(record: StreamRecord): Promise<void> {
  // Your processing logic
  console.log(`Processing ${record.eventName}:`, record.dynamodb.Keys);
}
```

### Consumer with Deduplication

```typescript
const processedRecords = new Set<string>();

function dedupeKey(record: StreamRecord): string {
  const keys = record.dynamodb.Keys;
  return `${JSON.stringify(keys)}:${record.dynamodb.SequenceNumber}`;
}

async function consumeWithDeduplication() {
  let shardIterator = manager.getShardIterator({
    streamArn,
    shardId,
    shardIteratorType: 'TRIM_HORIZON',
  });

  while (true) {
    const result = manager.getRecords({ shardIterator }, schema);
    
    for (const record of result.records) {
      const key = dedupeKey(record);
      if (processedRecords.has(key)) {
        console.log('Skipping duplicate:', key);
        continue;
      }
      
      await processRecord(record);
      processedRecords.add(key);
      saveCheckpoint(record.dynamodb.SequenceNumber);
    }
    
    if (!result.nextShardIterator) break;
    shardIterator = result.nextShardIterator;
    
    await new Promise(r => setTimeout(r, 1000));
  }
}
```

---

## Crash Recovery

When the consumer crashes:

1. **Load checkpoint** from persistent storage (file, database, etc.)
2. **Resume** using `AFTER_SEQUENCE_NUMBER` with checkpoint's sequence number
3. **Reprocess** from that point forward

If the checkpoint is stale (> 15 minutes), the iterator may have expired. Start from `TRIM_HORIZON` or `LATEST` and accept some duplicate processing.

If the checkpoint points to a sequence number older than the change feed's
oldest retained record, `GetRecords` raises `ValidationException("Shard
iterator points to evicted data ...")` (the wire surface for the underlying
`CursorEvictedError`). Treat this as "checkpoint too old" and recover by
calling `GetShardIterator` with `TRIM_HORIZON` (or `LATEST`) and accepting
that the evicted prefix will not be redelivered.

---

## Best Practices

1. **Checkpoint frequently** (after every batch or every N records)
2. **Make processing idempotent** (use upsert, not insert)
3. **Deduplicate explicitly** if processing is not idempotent
4. **Handle iterator expiry** (15-minute TTL)
5. **Monitor lag** (difference between last sequence number and checkpoint)

---

## Integration Test

See `test/stream-consumer-integration.test.ts` for a full integration test that:
- Simulates crash by stopping mid-stream
- Resumes from checkpoint
- Verifies no lost writes
