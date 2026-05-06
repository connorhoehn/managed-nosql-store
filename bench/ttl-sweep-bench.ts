/**
 * Quick complexity-class benchmark for the new InMemoryTTLStore-backed sweep.
 *
 * Setup: 10,000 items in a TTL-enabled table, of which 100 are expired.
 * The sweep should be O(log N + k) — i.e., dominated by the 100 expired
 * items, NOT the full 10k. Run with `npx tsx bench/ttl-sweep-bench.ts`.
 */
import { ItemStore } from '../src/store/ItemStore';
import { createTable } from '../src/operations/create-table';
import { putItem } from '../src/operations/put-item';
import { TTLSweeper } from '../src/ttl/TTLSweeper';

const store = new ItemStore();
createTable(store, {
  tableName: 'bench',
  hashKey: { name: 'pk', type: 'S' },
  ttlAttribute: 'expiresAt',
});

const now = Math.floor(Date.now() / 1000);
const TOTAL = 10_000;
const EXPIRED = 100;

for (let i = 0; i < TOTAL; i++) {
  const ttl = i < EXPIRED ? now - 100 : now + 3600;
  putItem(store, {
    tableName: 'bench',
    item: {
      pk: { S: `k${i.toString().padStart(6, '0')}` },
      expiresAt: { N: String(ttl) },
      payload: { S: 'x'.repeat(64) },
    },
  });
}

const sweeper = new TTLSweeper(store, { sweepIntervalMs: 300_000 });

const sweepStart = process.hrtime.bigint();
sweeper.sweepNow();
const sweepEnd = process.hrtime.bigint();
const sweepMs = Number(sweepEnd - sweepStart) / 1e6;

const remaining = store.scan('bench').length;
console.log(`total=${TOTAL} expired=${EXPIRED} sweepMs=${sweepMs.toFixed(3)} remaining=${remaining}`);

// Second sweep should be ~free (no expired items).
const s2 = process.hrtime.bigint();
sweeper.sweepNow();
const e2 = process.hrtime.bigint();
console.log(`second-sweep (0 expired) ms=${(Number(e2 - s2) / 1e6).toFixed(3)}`);

sweeper.stop();
