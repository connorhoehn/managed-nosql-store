#!/usr/bin/env tsx
/**
 * Memory baseline benchmark for managed-nosql-store
 *
 * Goal: produce deterministic `process.memoryUsage()` numbers at well-defined
 * phases so we can track regressions in the storage (MemoryKVStore-backed
 * ItemStore) and streams (InMemoryChangeFeed-backed StreamManager) layers.
 *
 * Phases (each preceded by `global.gc()` calls so the heapUsed reading
 * reflects retained — not transient — memory):
 *
 *   0 baseline           — fresh process, no store created yet
 *   1 store-empty        — ItemStore + StreamManager constructed
 *   2 table-created      — single table with 3 GSIs created
 *   3 100k-puts          — 100k items written
 *   4 100k-stream-drain  — 100k stream records consumed
 *   5 50k-ttl-sweep      — 50k expired items reaped via TTL sweep
 *   6 table-deleted      — deleteTable called
 *   7 final-gc           — second global.gc() after deleteTable
 *
 * Phase (7) measures whether deleteTable actually frees memory; heapUsed
 * should drop close to phase (1)'s reading. If not, document — likely a
 * leak in StreamManager / GSI store retention.
 *
 * Run:
 *   node --expose-gc node_modules/.bin/tsx bench/memory-baseline.ts
 *   # or
 *   npm run bench:memory
 *
 * `--expose-gc` is REQUIRED. The script aborts with a helpful message if
 * `global.gc` is not available.
 */
import { ItemStore } from '../src/store/ItemStore';
import { StreamManager } from '../src/streams/StreamManager';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { deleteTable } from '../src/operations/delete-table';
import { TTLSweeper } from '../src/ttl/TTLSweeper';

interface PhaseSnapshot {
  phase: string;
  rss: number;
  heapTotal: number;
  heapUsed: number;
  external: number;
  arrayBuffers: number;
  elapsedMs: number;
}

const TABLE = 'mem-bench-table';
const PUTS = 100_000;
const STREAM_RECORDS = 100_000;
const TTL_EXPIRED = 50_000;
const STREAM_DRAIN_BATCH = 1000;

function ensureGc(): void {
  if (typeof global.gc !== 'function') {
    console.error(
      'ERROR: global.gc is not exposed. Re-run with `node --expose-gc` ' +
        '(e.g. `npm run bench:memory`).',
    );
    process.exit(1);
  }
}

/**
 * Force three GC cycles. Two passes are usually enough for V8 to settle
 * (one to mark, one to compact); a third is cheap insurance against
 * weak-ref churn from the freshly evicted ItemStore data.
 */
function settleGc(): void {
  for (let i = 0; i < 3; i++) global.gc!();
}

function snapshot(phase: string, t0: number): PhaseSnapshot {
  settleGc();
  const m = process.memoryUsage();
  return {
    phase,
    rss: m.rss,
    heapTotal: m.heapTotal,
    heapUsed: m.heapUsed,
    external: m.external,
    arrayBuffers: m.arrayBuffers,
    elapsedMs: Math.round(performance.now() - t0),
  };
}

function fmtBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  if (n < 1024 * 1024 * 1024) return `${(n / 1024 / 1024).toFixed(1)} MB`;
  return `${(n / 1024 / 1024 / 1024).toFixed(2)} GB`;
}

function printTable(snaps: PhaseSnapshot[]): void {
  const baseline = snaps[0].heapUsed;
  console.log('\nPhase                    | elapsed |     rss |  heapTot | heapUsed |  external | arrBufs |    delta-vs-baseline');
  console.log('-------------------------|---------|---------|----------|----------|-----------|---------|---------------------');
  for (const s of snaps) {
    const delta = s.heapUsed - baseline;
    const sign = delta >= 0 ? '+' : '-';
    const phase = s.phase.padEnd(24);
    const elapsed = `${s.elapsedMs}ms`.padStart(7);
    const rss = fmtBytes(s.rss).padStart(7);
    const heapTotal = fmtBytes(s.heapTotal).padStart(8);
    const heapUsed = fmtBytes(s.heapUsed).padStart(8);
    const external = fmtBytes(s.external).padStart(9);
    const arrayBuffers = fmtBytes(s.arrayBuffers).padStart(7);
    const deltaStr = `${sign}${fmtBytes(Math.abs(delta))}`.padStart(20);
    console.log(`${phase} | ${elapsed} | ${rss} | ${heapTotal} | ${heapUsed} | ${external} | ${arrayBuffers} | ${deltaStr}`);
  }
}

function leakAnalysis(snaps: PhaseSnapshot[]): void {
  const byPhase = new Map(snaps.map(s => [s.phase, s]));
  const baseline = byPhase.get('baseline')!;
  const storeEmpty = byPhase.get('store-empty')!;
  const peak = byPhase.get('50k-ttl-sweep')!;
  const afterDelete = byPhase.get('table-deleted')!;
  const finalGc = byPhase.get('final-gc')!;

  const peakHeap = Math.max(
    byPhase.get('100k-puts')!.heapUsed,
    byPhase.get('100k-stream-drain')!.heapUsed,
    peak.heapUsed,
  );

  // What we expect after dropping the table: heap should fall close to the
  // store-empty baseline. Allow 8 MB of slack for V8 fragmentation + the
  // small structures that survive (Maps for the unused stream registry, etc.)
  const SLACK_BYTES = 8 * 1024 * 1024;
  const residualVsEmpty = finalGc.heapUsed - storeEmpty.heapUsed;
  const releasedFraction = (peakHeap - finalGc.heapUsed) / Math.max(1, peakHeap - storeEmpty.heapUsed);

  console.log('\nLeak analysis');
  console.log('-------------');
  console.log(`  baseline (no store):       ${fmtBytes(baseline.heapUsed)}`);
  console.log(`  store created (empty):     ${fmtBytes(storeEmpty.heapUsed)}  (+${fmtBytes(storeEmpty.heapUsed - baseline.heapUsed)})`);
  console.log(`  peak heapUsed during run:  ${fmtBytes(peakHeap)}`);
  console.log(`  after deleteTable:         ${fmtBytes(afterDelete.heapUsed)}`);
  console.log(`  after final GC:            ${fmtBytes(finalGc.heapUsed)}`);
  console.log(`  residual vs store-empty:   ${fmtBytes(residualVsEmpty)} (slack budget: ${fmtBytes(SLACK_BYTES)})`);
  console.log(`  fraction of peak released: ${(releasedFraction * 100).toFixed(1)}%`);

  if (residualVsEmpty > SLACK_BYTES) {
    console.log(`  WARN: residual heap exceeds slack budget — possible leak in deleteTable path.`);
  } else {
    console.log(`  OK: heap returned to within slack of empty-store baseline after deleteTable.`);
  }

  if (releasedFraction < 0.85) {
    console.log(`  WARN: less than 85% of peak heap was released — investigate StreamManager / GSI retention.`);
  } else {
    console.log(`  OK: ${(releasedFraction * 100).toFixed(1)}% of peak heap was released.`);
  }
}

function recommendThresholds(snaps: PhaseSnapshot[]): void {
  // Recommended CI thresholds: take observed heapUsed at each phase and
  // suggest a +20% headroom ceiling. CI should fail if a future build's
  // heapUsed at the same phase exceeds the ceiling.
  console.log('\nRecommended CI regression thresholds (heapUsed +20% headroom)');
  console.log('-------------------------------------------------------------');
  for (const s of snaps) {
    const ceiling = Math.round(s.heapUsed * 1.2);
    console.log(`  ${s.phase.padEnd(24)} max heapUsed = ${fmtBytes(ceiling)}`);
  }
}

async function main(): Promise<void> {
  ensureGc();
  const t0 = performance.now();
  const snaps: PhaseSnapshot[] = [];

  console.log('=== managed-nosql-store memory baseline ===');
  console.log(`PUTS=${PUTS}  STREAM_RECORDS=${STREAM_RECORDS}  TTL_EXPIRED=${TTL_EXPIRED}`);
  console.log('Note: requires `--expose-gc` (already verified).');

  snaps.push(snapshot('baseline', t0));

  // (1) Construct the store + stream manager.
  const streams = new StreamManager();
  const store = new ItemStore(streams);
  snaps.push(snapshot('store-empty', t0));

  // (2) Create one table with 3 GSIs and TTL + streams enabled.
  createTable(store, {
    tableName: TABLE,
    hashKey: { name: 'pk', type: 'S' },
    sortKey: { name: 'sk', type: 'S' },
    ttlAttribute: 'expiresAt',
    streamEnabled: true,
    streamViewType: 'NEW_AND_OLD_IMAGES',
    gsis: [
      { indexName: 'gsi-status',  hashKey: { name: 'status',  type: 'S' }, projection: 'ALL' },
      { indexName: 'gsi-tenant',  hashKey: { name: 'tenant',  type: 'S' }, sortKey: { name: 'sk', type: 'S' }, projection: 'ALL' },
      { indexName: 'gsi-bucket',  hashKey: { name: 'bucket',  type: 'S' }, projection: 'KEYS_ONLY' },
    ],
  });
  snaps.push(snapshot('table-created', t0));

  // (3) 100k puts. Deterministic payload — no randomness so memory numbers
  // are repeatable across runs. The first 50k are TTL-expired so phase (5)
  // can sweep them; the rest expire in the far future.
  const now = Math.floor(Date.now() / 1000);
  const PAYLOAD = 'x'.repeat(96); // ~96 B payload + key/index attrs
  for (let i = 0; i < PUTS; i++) {
    const expiresAt = i < TTL_EXPIRED ? now - 60 : now + 86_400;
    putItem(store, {
      tableName: TABLE,
      item: {
        pk: { S: `pk-${i.toString().padStart(7, '0')}` },
        sk: { S: 'v1' },
        status: { S: i % 4 === 0 ? 'active' : 'pending' },
        tenant: { S: `tenant-${(i % 50).toString().padStart(3, '0')}` },
        bucket: { S: `bucket-${(i % 200).toString().padStart(3, '0')}` },
        expiresAt: { N: String(expiresAt) },
        payload: { S: PAYLOAD },
      },
    });
  }
  snaps.push(snapshot('100k-puts', t0));

  // (4) Produce STREAM_RECORDS additional change events and drain them.
  // The InMemoryChangeFeed used by StreamManager defaults to a 10k bounded
  // ring (see distributed-core), so we interleave produce/consume in batches
  // of STREAM_DRAIN_BATCH to avoid CursorEvictedError. The 100k puts above
  // already produced 100k stream events that mostly fell out of the ring;
  // we explicitly wanted to measure consumer-path retention here, not the
  // ring's mid-flight backlog.
  const streamArn = streams.getStreamArn(TABLE);
  if (!streamArn) throw new Error('stream not enabled — bench misconfigured');
  const desc = streams.describeStream(streamArn);
  const shardId = desc.streamDescription.shards[0].shardId;
  const schema = store.describeTable(TABLE);

  // Start the iterator at LATEST so we only see newly-published records and
  // the bench is deterministic regardless of how much of the (1)..(3) backlog
  // happens to remain in the ring.
  let iterator: string | undefined = streams.getShardIterator({
    streamArn,
    shardId,
    shardIteratorType: 'LATEST',
  });

  let consumed = 0;
  let producedSeq = PUTS; // continue numbering past the put-phase records
  const seenRecords: unknown[] = []; // hold references so V8 can't elide
  for (let batch = 0; batch < STREAM_RECORDS / STREAM_DRAIN_BATCH; batch++) {
    // Produce a batch directly via appendToChangeFeed (deterministic, no
    // base-table mutation involved).
    for (let j = 0; j < STREAM_DRAIN_BATCH; j++) {
      const i = producedSeq++;
      streams.appendToChangeFeed({
        tableName: TABLE,
        eventName: 'INSERT',
        newImage: {
          pk: { S: `stream-${i.toString().padStart(7, '0')}` },
          sk: { S: 'v1' },
          payload: { S: PAYLOAD },
        },
        sequenceNumber: String(i).padStart(21, '0'),
        approximateCreationDateTime: now,
      });
    }
    // Drain. Loop in case a single getRecords call doesn't return the whole
    // batch (limit param caps at STREAM_DRAIN_BATCH, which matches what we
    // produced, so usually a single call suffices).
    let drained = 0;
    while (drained < STREAM_DRAIN_BATCH && iterator) {
      const out = streams.getRecords(
        { shardIterator: iterator, limit: STREAM_DRAIN_BATCH },
        schema,
      );
      if (out.records.length === 0) break;
      drained += out.records.length;
      consumed += out.records.length;
      seenRecords.push(out.records[out.records.length - 1]);
      iterator = out.nextShardIterator;
    }
  }
  console.log(`(consumed ${consumed} stream records; held refs: ${seenRecords.length})`);
  // Discard held refs before measuring — phase (4) measures retention in the
  // StreamManager / change feed, not in user code.
  seenRecords.length = 0;
  snaps.push(snapshot('100k-stream-drain', t0));

  // (5) Sweep the 50k expired items via TTLSweeper (the legacy store.sweepExpired
  // was removed in the wave-5 distributed-core adoption — TTLSweeper now owns the
  // O(log N + k) sorted-by-expiry index). Long sweepIntervalMs disables the
  // background timer; we trigger manually via sweepNow().
  const sweeper = new TTLSweeper(store, { sweepIntervalMs: 60 * 60 * 1000 });
  const sweptBefore = store.scan(TABLE).length;
  sweeper.sweepNow();
  const sweptAfter = store.scan(TABLE).length;
  console.log(`(swept ${sweptBefore - sweptAfter} TTL-expired items)`);
  sweeper.stop();
  snaps.push(snapshot('50k-ttl-sweep', t0));

  // (6) Drop the table. This is the critical phase — if heap doesn't fall,
  // GSI stores or stream feeds are being retained somewhere.
  deleteTable(store, { tableName: TABLE });
  snaps.push(snapshot('table-deleted', t0));

  // (7) Second GC pass — sometimes V8 holds older-gen pages until pressure.
  // settleGc() inside snapshot() handles this; we capture again to be sure.
  snaps.push(snapshot('final-gc', t0));

  printTable(snaps);
  leakAnalysis(snaps);
  recommendThresholds(snaps);

  console.log('\nDone.');
}

main().catch(err => {
  console.error('Memory baseline failed:', err);
  process.exit(1);
});
