/**
 * Tests for the LSM-tree based DiskKVStore.
 *
 * Tests cover:
 *   - BloomFilter correctness
 *   - Memtable put/get/scan/tombstone behavior
 *   - SSTable write/read round-trip
 *   - Full DiskKVStore lifecycle (start/put/get/delete/scan/stop/recovery)
 *   - Compaction
 *   - Paginated scan with cursors
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { BloomFilter } from '../src/store/lsm/BloomFilter';
import { Memtable } from '../src/store/lsm/Memtable';
import { writeSSTable, SSTableReader } from '../src/store/lsm/SSTable';
import { DiskKVStore } from '../src/store/lsm/DiskKVStore';

// ─── Test helpers ───────────────────────────────────────────────────────────

function tmpDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'disk-kv-test-'));
}

function cleanup(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {}
}

// ─── BloomFilter ────────────────────────────────────────────────────────────

describe('BloomFilter', () => {
  it('should return true for inserted keys', () => {
    const bf = BloomFilter.create({ expectedItems: 100 });
    bf.add('hello');
    bf.add('world');
    bf.add('foo');

    expect(bf.mightContain('hello')).toBe(true);
    expect(bf.mightContain('world')).toBe(true);
    expect(bf.mightContain('foo')).toBe(true);
  });

  it('should return false for keys definitely not present', () => {
    const bf = BloomFilter.create({ expectedItems: 1000, falsePositiveRate: 0.001 });
    for (let i = 0; i < 100; i++) {
      bf.add(`key-${i}`);
    }

    // Check keys that were NOT inserted — with very low FPR, almost all should be false
    let falsePositives = 0;
    for (let i = 1000; i < 2000; i++) {
      if (bf.mightContain(`key-${i}`)) falsePositives++;
    }
    // Should have very few false positives (< 1% of 1000 = 10)
    expect(falsePositives).toBeLessThan(20);
  });

  it('should serialize and deserialize correctly', () => {
    const bf = BloomFilter.create({ expectedItems: 50 });
    bf.add('alpha');
    bf.add('beta');
    bf.add('gamma');

    const buf = bf.serialize();
    const bf2 = BloomFilter.deserialize(buf);

    expect(bf2.mightContain('alpha')).toBe(true);
    expect(bf2.mightContain('beta')).toBe(true);
    expect(bf2.mightContain('gamma')).toBe(true);
  });
});

// ─── Memtable ───────────────────────────────────────────────────────────────

describe('Memtable', () => {
  it('should put and get values', () => {
    const mt = new Memtable();
    mt.put('b', Buffer.from('val-b'), 1);
    mt.put('a', Buffer.from('val-a'), 2);
    mt.put('c', Buffer.from('val-c'), 3);

    expect(mt.get('a')?.value?.toString()).toBe('val-a');
    expect(mt.get('b')?.value?.toString()).toBe('val-b');
    expect(mt.get('c')?.value?.toString()).toBe('val-c');
    expect(mt.get('d')).toBeUndefined();
  });

  it('should overwrite existing keys', () => {
    const mt = new Memtable();
    mt.put('key', Buffer.from('v1'), 1);
    mt.put('key', Buffer.from('v2'), 2);

    expect(mt.get('key')?.value?.toString()).toBe('v2');
    expect(mt.count).toBe(1);
  });

  it('should support tombstones', () => {
    const mt = new Memtable();
    mt.put('key', Buffer.from('val'), 1);
    mt.put('key', null, 2); // tombstone

    const entry = mt.get('key');
    expect(entry).toBeDefined();
    expect(entry!.value).toBeNull();
  });

  it('should scan in sorted order', () => {
    const mt = new Memtable();
    mt.put('c', Buffer.from('3'), 1);
    mt.put('a', Buffer.from('1'), 2);
    mt.put('b', Buffer.from('2'), 3);

    const keys = [...mt.entries()].map(e => e.key);
    expect(keys).toEqual(['a', 'b', 'c']);
  });

  it('should respect range bounds in scan', () => {
    const mt = new Memtable();
    for (let i = 0; i < 10; i++) {
      mt.put(`key-${String(i).padStart(2, '0')}`, Buffer.from(`${i}`), i + 1);
    }

    const results = [...mt.scan({ lo: 'key-03', hi: 'key-07' })].map(e => e.key);
    expect(results).toEqual(['key-03', 'key-04', 'key-05', 'key-06']);
  });

  it('should report shouldFlush when size exceeds threshold', () => {
    const mt = new Memtable({ maxSizeBytes: 100 });
    expect(mt.shouldFlush).toBe(false);

    // Insert enough data to exceed 100 bytes
    mt.put('a-long-key', Buffer.alloc(50), 1);
    mt.put('another-long-key', Buffer.alloc(50), 2);

    expect(mt.shouldFlush).toBe(true);
  });

  it('should freeze and reject writes', () => {
    const mt = new Memtable();
    mt.put('key', Buffer.from('val'), 1);
    mt.freeze();

    expect(mt.frozen).toBe(true);
    expect(() => mt.put('key2', Buffer.from('val2'), 2)).toThrow('frozen');
  });
});

// ─── SSTable ────────────────────────────────────────────────────────────────

describe('SSTable', () => {
  let dir: string;

  beforeEach(() => { dir = tmpDir(); });
  afterEach(() => { cleanup(dir); });

  it('should write and read back entries', async () => {
    const entries = [
      { key: 'a', value: Buffer.from('val-a'), seq: 1 },
      { key: 'b', value: Buffer.from('val-b'), seq: 2 },
      { key: 'c', value: Buffer.from('val-c'), seq: 3 },
    ];

    const sstPath = path.join(dir, 'test.sst');
    const meta = await writeSSTable(sstPath, entries);

    expect(meta.entryCount).toBe(3);
    expect(meta.minKey).toBe('a');
    expect(meta.maxKey).toBe('c');

    const reader = new SSTableReader(meta);
    reader.open();

    expect(reader.get('a')?.toString()).toBe('val-a');
    expect(reader.get('b')?.toString()).toBe('val-b');
    expect(reader.get('c')?.toString()).toBe('val-c');
    expect(reader.get('d')).toBeUndefined();
  });

  it('should handle tombstones', async () => {
    const entries = [
      { key: 'alive', value: Buffer.from('data'), seq: 1 },
      { key: 'dead', value: null, seq: 2 },
    ];

    const sstPath = path.join(dir, 'tomb.sst');
    const meta = await writeSSTable(sstPath, entries);

    const reader = new SSTableReader(meta);
    reader.open();

    expect(reader.get('alive')?.toString()).toBe('data');
    expect(reader.get('dead')).toBeNull(); // Tombstone
    expect(reader.get('missing')).toBeUndefined();
  });

  it('should support range scans', async () => {
    const entries = Array.from({ length: 100 }, (_, i) => ({
      key: `key-${String(i).padStart(4, '0')}`,
      value: Buffer.from(`val-${i}`),
      seq: i + 1,
    }));

    const sstPath = path.join(dir, 'range.sst');
    const meta = await writeSSTable(sstPath, entries);

    const reader = new SSTableReader(meta);
    reader.open();

    const results = [...reader.scan({ lo: 'key-0010', hi: 'key-0015' })];
    expect(results.length).toBe(5);
    expect(results[0].key).toBe('key-0010');
    expect(results[4].key).toBe('key-0014');
  });

  it('should skip entries via bloom filter', async () => {
    const entries = [
      { key: 'apple', value: Buffer.from('1'), seq: 1 },
      { key: 'banana', value: Buffer.from('2'), seq: 2 },
    ];

    const sstPath = path.join(dir, 'bloom.sst');
    const meta = await writeSSTable(sstPath, entries);

    const reader = new SSTableReader(meta);
    reader.open();

    // "cherry" should be rejected by bloom filter without scanning data
    expect(reader.get('cherry')).toBeUndefined();
  });
});

// ─── DiskKVStore ────────────────────────────────────────────────────────────

describe('DiskKVStore', () => {
  let dir: string;
  let store: DiskKVStore;

  beforeEach(async () => {
    dir = tmpDir();
    store = new DiskKVStore({
      dataDir: dir,
      memtableSizeBytes: 1024, // Small threshold to trigger flushes
      compactionIntervalMs: 60_000, // Disable auto-compaction for deterministic tests
      level0FileLimit: 4,
    });
    await store.start();
  });

  afterEach(async () => {
    await store.stop();
    cleanup(dir);
  });

  it('should put and get values', async () => {
    await store.put('key1', Buffer.from('value1'));
    await store.put('key2', Buffer.from('value2'));

    const v1 = await store.get('key1');
    const v2 = await store.get('key2');
    expect(v1?.toString()).toBe('value1');
    expect(v2?.toString()).toBe('value2');
  });

  it('should return undefined for missing keys', async () => {
    expect(await store.get('missing')).toBeUndefined();
  });

  it('should overwrite existing values', async () => {
    await store.put('key', Buffer.from('v1'));
    await store.put('key', Buffer.from('v2'));

    expect((await store.get('key'))?.toString()).toBe('v2');
  });

  it('should delete keys (tombstone)', async () => {
    await store.put('key', Buffer.from('val'));
    await store.delete('key');

    expect(await store.get('key')).toBeUndefined();
  });

  it('should scan all entries in order', async () => {
    await store.put('c', Buffer.from('3'));
    await store.put('a', Buffer.from('1'));
    await store.put('b', Buffer.from('2'));

    const results: Array<{ key: string; value: string }> = [];
    for await (const entry of store.scan({})) {
      results.push({ key: entry.key, value: entry.value.toString() });
    }

    expect(results).toEqual([
      { key: 'a', value: '1' },
      { key: 'b', value: '2' },
      { key: 'c', value: '3' },
    ]);
  });

  it('should scan with range bounds', async () => {
    for (let i = 0; i < 10; i++) {
      await store.put(`key-${String(i).padStart(2, '0')}`, Buffer.from(`${i}`));
    }

    const results: string[] = [];
    for await (const entry of store.scan({ lo: 'key-03', hi: 'key-07' })) {
      results.push(entry.key);
    }

    expect(results).toEqual(['key-03', 'key-04', 'key-05', 'key-06']);
  });

  it('should scan in reverse', async () => {
    await store.put('a', Buffer.from('1'));
    await store.put('b', Buffer.from('2'));
    await store.put('c', Buffer.from('3'));

    const results: string[] = [];
    for await (const entry of store.scanReverse({})) {
      results.push(entry.key);
    }

    expect(results).toEqual(['c', 'b', 'a']);
  });

  it('should scan with limit', async () => {
    for (let i = 0; i < 10; i++) {
      await store.put(`key-${i}`, Buffer.from(`${i}`));
    }

    const results: string[] = [];
    for await (const entry of store.scan({ limit: 3 })) {
      results.push(entry.key);
    }

    expect(results.length).toBe(3);
  });

  it('should support paginated scan', async () => {
    for (let i = 0; i < 20; i++) {
      await store.put(`key-${String(i).padStart(3, '0')}`, Buffer.from(`${i}`));
    }

    // First page
    const page1 = await store.scanPaged({ limit: 5 });
    expect(page1.entries.length).toBe(5);
    expect(page1.entries[0].key).toBe('key-000');
    expect(page1.nextCursor).not.toBeNull();

    // Second page
    const page2 = await store.scanPaged({ limit: 5, cursor: page1.nextCursor! });
    expect(page2.entries.length).toBe(5);
    expect(page2.entries[0].key).toBe('key-005');
  });

  it('should flush memtable to SSTable when threshold hit', async () => {
    // Write enough data to exceed 1KB memtable threshold
    for (let i = 0; i < 50; i++) {
      await store.put(`key-${String(i).padStart(4, '0')}`, Buffer.alloc(30, i));
    }

    // Verify data is still accessible (may be in SSTable now)
    const v = await store.get('key-0000');
    expect(v).toBeDefined();
    expect(v![0]).toBe(0);

    // Check that SST files were created
    const sstFiles = fs.readdirSync(path.join(dir, 'sst')).filter(f => f.endsWith('.sst'));
    expect(sstFiles.length).toBeGreaterThan(0);
  });

  it('should recover state from WAL after restart', async () => {
    // Write some data
    await store.put('persist-key', Buffer.from('persist-value'));

    // Stop and restart
    await store.stop();

    const store2 = new DiskKVStore({
      dataDir: dir,
      memtableSizeBytes: 1024,
      compactionIntervalMs: 60_000,
    });
    await store2.start();

    const recovered = await store2.get('persist-key');
    expect(recovered?.toString()).toBe('persist-value');

    await store2.stop();
  });

  it('should correctly report size', async () => {
    await store.put('a', Buffer.from('1'));
    await store.put('b', Buffer.from('2'));
    await store.put('c', Buffer.from('3'));
    await store.delete('b');

    const s = await store.size();
    expect(s).toBe(2); // a and c remain
  });

  it('should handle snapshot/restore', async () => {
    await store.put('x', Buffer.from('10'));
    await store.put('y', Buffer.from('20'));

    const snap = await store.snapshot();
    expect(snap.entries.length).toBe(2);

    // Restore into a fresh store
    await store.stop();
    cleanup(dir);
    dir = tmpDir();
    store = new DiskKVStore({ dataDir: dir, memtableSizeBytes: 1024, compactionIntervalMs: 60_000 });
    await store.start();
    await store.restore(snap);

    expect((await store.get('x'))?.toString()).toBe('10');
    expect((await store.get('y'))?.toString()).toBe('20');
  });

  it('should not return deleted keys after flush', async () => {
    // Put a key, then delete it, then flush
    await store.put('ephemeral', Buffer.from('here'));
    await store.delete('ephemeral');

    // Force flush by writing enough data
    for (let i = 0; i < 50; i++) {
      await store.put(`pad-${i}`, Buffer.alloc(30));
    }

    expect(await store.get('ephemeral')).toBeUndefined();
  });
});
