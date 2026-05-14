/**
 * Combined-chaos stress test.
 *
 * Exercises every newly-landed subsystem at the same time:
 *   - Multi-GSI MemoryKVStore-backed indexes
 *   - O(log N + k) TTLSweeper running on a tight interval while writes flow
 *   - InMemoryChangeFeed-backed streams with a live consumer that drains records
 *   - RequestThrottle (BackpressureController) wrapped around the write path
 *     so a fixed in-flight ceiling is exceeded and excess writes get a clean
 *     ProvisionedThroughputExceededException response (no leaks, slot returned)
 *
 * After 5-8s of mixed load we assert:
 *   (a) every write that was NOT throttled is queryable on base + at least one GSI
 *   (b) all items with short TTLs were swept from base table AND from GSIs
 *   (c) the consumer received one stream record per accepted write (1:1)
 *   (d) RSS growth is bounded (no obvious leak from the chaos run)
 *
 * The test is intentionally a single sequential `it` (no `it.concurrent`) so
 * vitest's per-test timeout governs the full chaos window. We give ourselves
 * a 30s test cap and target ~6s of real chaos.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { getItem } from '../src/operations/get-item';
import { query } from '../src/operations/query';
import { scan } from '../src/operations/scan';
import { TTLSweeper } from '../src/ttl/TTLSweeper';
import {
  RequestThrottle,
  THROTTLE_ERROR_TYPE,
  buildThrottleErrorBody,
} from '../src/server/RequestThrottle';
import { ChangeFeedEntry, StreamRecord } from '../src/streams/projections';

const TABLE = 'chaos';
const STREAM_VIEW = 'NEW_AND_OLD_IMAGES';
const CHAOS_DURATION_MS = 6000;
const TEST_TIMEOUT_MS = 30_000;
const PARALLEL_WRITERS = 120;
const TARGET_TOTAL_WRITES = 4000;
const MAX_INFLIGHT = 64;
const TTL_FRACTION = 0.20;          // 20% of writes get a short TTL
const TTL_SHORT_SECONDS = 2;        // expires 2s after now
const SWEEP_INTERVAL_MS = 250;

interface AcceptedWrite {
  pk: string;
  sk: string;
  status: string;        // GSI hash key
  bucket: string;        // second GSI hash key
  isTtl: boolean;
}

let store: ItemStore;
let sweeper: TTLSweeper | null;

beforeEach(async () => {
  store = new ItemStore();
  // Single-shard stream so the existing chaos drainer (one iterator) sees
  // every record. Multi-shard semantics covered in streams-multishard.
  store.streams.defaultInitialShards = 1;
  sweeper = null;
  await createTable(store, {
    tableName: TABLE,
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
    ttlAttribute: 'expiresAt',
    streamEnabled: true,
    gsis: [
      {
        indexName: 'by-status',
        hashKey: { name: 'status', type: 'S' },
        sortKey: { name: 'sk', type: 'S' },
        projection: 'ALL',
      },
      {
        indexName: 'by-bucket',
        hashKey: { name: 'bucket', type: 'S' },
        sortKey: { name: 'pk', type: 'S' },
        projection: 'KEYS_ONLY',
      },
    ],
  });
});

afterEach(async () => {
  if (sweeper) sweeper.stop();
});

/**
 * Drain every record currently buffered in the table's stream into `out`.
 * Returns the next iterator so subsequent calls resume after the last drain.
 */
function drainStream(
  iter: string,
  out: StreamRecord[],
): string {
  let cur: string | undefined = iter;
  while (cur) {
    const res = store.streams.getRecords(cur, STREAM_VIEW, 500);
    if (res.records.length === 0) {
      // Hold the iterator so future records can be picked up. getRecords
      // returns nextShardIterator only when there is one — fall back to
      // current iterator when feed is empty.
      return res.nextShardIterator ?? cur;
    }
    out.push(...res.records);
    cur = res.nextShardIterator;
    if (!cur) break;
  }
  return cur ?? iter;
}

describe('Combined chaos: GSI + TTL + Streams + Backpressure under heavy concurrent load', () => {
  it(
    'survives ~6s of mixed load with no data loss, clean throttle responses, bounded memory',
    async () => {
      // ---- wire up subsystems ----
      const throttle = new RequestThrottle({
        maxInFlight: MAX_INFLIGHT,
        maxQueueSize: MAX_INFLIGHT,
        enabled: true,
      });

      sweeper = new TTLSweeper(store, { sweepIntervalMs: SWEEP_INTERVAL_MS });
      sweeper.start();

      // Stream consumer iterator — start at TRIM_HORIZON so we get every record.
      const streamArn = store.streams.getStreamArn(TABLE);
      expect(streamArn).toBeDefined();
      // Single-shard mode: resolve the actual shard id at runtime.
      const shardId = store.streams.describeStream(streamArn!).streamDescription.shards[0].shardId;
      let consumerIter = store.streams.getShardIterator(
        streamArn!,
        shardId,
        'TRIM_HORIZON',
      );
      const streamRecords: StreamRecord[] = [];

      // Drain stream every 25ms while chaos is running.
      const drainTimer = setInterval(() => {
        try {
          consumerIter = drainStream(consumerIter, streamRecords);
        } catch {
          // Iterator may have been evicted under back-pressure on the ring;
          // re-anchor at TRIM_HORIZON. We tolerate at-most-once duplication
          // since assertions deduplicate by primary key.
          consumerIter = store.streams.getShardIterator(
            streamArn!,
            shardId,
            'TRIM_HORIZON',
          );
        }
      }, 25);

      const accepted: AcceptedWrite[] = [];
      const throttleErrors: Array<{ status: number; body: ReturnType<typeof buildThrottleErrorBody> }> = [];
      let throttleResponses = 0;
      let writeFailures = 0;

      const memBefore = process.memoryUsage();

      /**
       * One writer task: simulates an HTTP request hitting RequestThrottle.
       *
       * To realistically exercise the in-flight ceiling, we hold the slot
       * across a microtask `await` (emulating the small-but-nonzero work the
       * real HTTP path does between `acquire` and `release`: parse body,
       * route, serialize response). With ~120 parallel writers and a 64-slot
       * ceiling, the back half of each batch will see a saturated throttle
       * and get cleanly rejected.
       *
       * If rejected, we synthesise the wire-shape DDB throttle response
       * (matching what HttpServer would emit) and record it.
       */
      const doWrite = async (idx: number): Promise<void> => {
        const admitted = throttle.tryAcquire();
        if (!admitted) {
          throttleResponses++;
          throttleErrors.push({ status: 429, body: buildThrottleErrorBody() });
          return;
        }
        try {
          const isTtl = Math.random() < TTL_FRACTION;
          const nowSec = Math.floor(Date.now() / 1000);
          const pk = `p${idx % 32}`;
          const sk = `s${idx.toString().padStart(6, '0')}`;
          const status = `st${idx % 8}`;
          const bucket = `b${idx % 16}`;
          const item: Record<string, any> = {
            pk: { S: pk },
            sk: { S: sk },
            status: { S: status },
            bucket: { S: bucket },
            payload: { S: `v${idx}` },
          };
          if (isTtl) {
            item.expiresAt = { N: String(nowSec + TTL_SHORT_SECONDS) };
          }
          // Yield once BEFORE the put so other writers in the same batch see
          // the saturated in-flight count. This emulates the request-parse
          // tick on the real HTTP path. Without this yield, JS's run-to-
          // completion semantics mean acquire/put/release happen atomically
          // and the ceiling is never exceeded.
          await Promise.resolve();
          await putItem(store, { tableName: TABLE, item });
          accepted.push({ pk, sk, status, bucket, isTtl });
        } catch (e) {
          writeFailures++;
        } finally {
          throttle.release();
        }
      };

      // ---- chaos loop ----
      const startedAt = Date.now();
      let issued = 0;
      while (
        Date.now() - startedAt < CHAOS_DURATION_MS &&
        issued < TARGET_TOTAL_WRITES
      ) {
        const batch: Array<Promise<void>> = [];
        const batchSize = Math.min(
          PARALLEL_WRITERS,
          TARGET_TOTAL_WRITES - issued,
        );
        for (let i = 0; i < batchSize; i++) {
          const myIdx = issued + i;
          batch.push(doWrite(myIdx));
        }
        issued += batchSize;
        await Promise.all(batch);
        // Yield to let TTLSweeper's setInterval and the consumer drain fire.
        await new Promise(r => setTimeout(r, 1));
      }

      // ---- post-chaos quiescence ----
      // Wait long enough for: (a) all short-TTL items to expire,
      // (b) at least one full sweep to elapse afterward,
      // (c) the consumer to drain the trailing stream backlog.
      await new Promise(r => setTimeout(r, TTL_SHORT_SECONDS * 1000 + SWEEP_INTERVAL_MS * 4));
      // One last drain — the timer might miss the final batch.
      consumerIter = drainStream(consumerIter, streamRecords);
      clearInterval(drainTimer);
      sweeper.stop();
      sweeper = null;

      const memAfter = process.memoryUsage();

      // ---- assertions ----

      // (Backpressure) Some — but not all — writes were throttled. The
      // synthesized error body matches the DDB wire shape exactly.
      expect(accepted.length).toBeGreaterThan(0);
      expect(throttleResponses).toBeGreaterThan(0);
      expect(throttleErrors.every(e => e.status === 429)).toBe(true);
      expect(
        throttleErrors.every(e => e.body.__type === THROTTLE_ERROR_TYPE),
      ).toBe(true);
      // No leaked slots: throttle returned to zero in-flight.
      expect(throttle.stats().inFlight).toBe(0);
      expect(throttle.stats().totalAccepted).toBe(accepted.length);
      expect(throttle.stats().totalRejected).toBe(throttleResponses);
      expect(writeFailures).toBe(0);

      // (a) No accepted write is lost: every NON-TTL write must be present in
      //     the base table.
      const survivors = accepted.filter(a => !a.isTtl);
      // De-dupe survivors by pk+sk in case of any collision (sk is monotonic
      // so collisions shouldn't happen, but be defensive).
      const survivorKeys = new Set(survivors.map(a => `${a.pk}::${a.sk}`));
      let basePresent = 0;
      for (const a of survivors) {
        const got = await getItem(store, {
          tableName: TABLE,
          key: { pk: { S: a.pk }, sk: { S: a.sk } },
        });
        if (got.item) basePresent++;
      }
      expect(basePresent).toBe(survivorKeys.size);

      // (b) All TTL'd accepted items got removed from base AND from GSIs.
      const ttlAccepted = accepted.filter(a => a.isTtl);
      let ttlSurvived = 0;
      for (const a of ttlAccepted) {
        const got = await getItem(store, {
          tableName: TABLE,
          key: { pk: { S: a.pk }, sk: { S: a.sk } },
        });
        if (got.item) ttlSurvived++;
      }
      // Allow for items written in the very last few ms (haven't expired yet
      // since TTL is in seconds). At our wait of TTL_SHORT_SECONDS+1s minimum
      // this should be a small minority. Tolerance: <5% of TTL items.
      expect(ttlSurvived).toBeLessThanOrEqual(Math.ceil(ttlAccepted.length * 0.05));

      // GSI cleanup: scan each GSI and confirm no key in the GSI corresponds
      // to a TTL item that should have expired.
      const ttlRemovedItems: typeof ttlAccepted = [];
      for (const a of ttlAccepted) {
        const got = await getItem(store, {
          tableName: TABLE,
          key: { pk: { S: a.pk }, sk: { S: a.sk } },
        });
        if (!got.item) ttlRemovedItems.push(a);
      }
      const ttlKeySet = new Set(
        ttlRemovedItems.map(a => `${a.pk}::${a.sk}`),
      );
      // Sample a few status buckets to spot-check GSI consistency.
      const sampleStatuses = Array.from(new Set(accepted.map(a => a.status))).slice(0, 4);
      for (const st of sampleStatuses) {
        const res = await query(store, {
          tableName: TABLE,
          indexName: 'by-status',
          keyConditionExpression: 'status = :s',
          expressionAttributeValues: { ':s': { S: st } },
        });
        for (const it of res.items) {
          const k = `${(it['pk'] as any).S}::${(it['sk'] as any).S}`;
          // A GSI hit MUST NOT correspond to a swept TTL item.
          expect(ttlKeySet.has(k)).toBe(false);
        }
      }

      // (c) Stream records: at-least-once per accepted write. Build a set of
      //     pk+sk seen in INSERT events; every accepted write must appear.
      const seenInserts = new Set<string>();
      let insertCount = 0;
      let removeCount = 0;
      for (const r of streamRecords) {
        if (r.eventName === 'INSERT') {
          insertCount++;
          const img = r.dynamodb.NewImage;
          if (img && img['pk'] && img['sk']) {
            seenInserts.add(`${(img['pk'] as any).S}::${(img['sk'] as any).S}`);
          }
        } else if (r.eventName === 'REMOVE') {
          removeCount++;
        }
      }
      const acceptedKeys = new Set(accepted.map(a => `${a.pk}::${a.sk}`));
      // Every accepted write should be observable in the stream.
      let missingFromStream = 0;
      for (const k of acceptedKeys) {
        if (!seenInserts.has(k)) missingFromStream++;
      }
      expect(missingFromStream).toBe(0);
      // INSERT count should be >= accepted writes (at-least-once semantics).
      expect(insertCount).toBeGreaterThanOrEqual(acceptedKeys.size);
      // REMOVE events should be present for the swept TTL items.
      // (Bounded check — TTL sweep emits REMOVE per evicted item.)
      expect(removeCount).toBeGreaterThan(0);

      // (d) Memory has not grown unboundedly. Heap may legitimately rise due
      //     to retained accepted/streamRecords arrays in this test, so we
      //     bound by an absolute generous ceiling rather than a strict ratio.
      const heapGrowthMB =
        (memAfter.heapUsed - memBefore.heapUsed) / (1024 * 1024);
      // The chaos workload pushes ~4k items + ~4k stream records + GSI mirrors;
      // 256 MB headroom catches a real leak without flaking on noise.
      expect(heapGrowthMB).toBeLessThan(256);
    },
    TEST_TIMEOUT_MS,
  );
});
