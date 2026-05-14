/**
 * DiskKVStore — LSM-tree backed implementation of distributed-core's
 * `PaginatedKVStore<string, Buffer>`.
 *
 * Architecture:
 *   1. Writes go to the active Memtable (+ WAL for durability)
 *   2. When the Memtable hits its size threshold, it is frozen and flushed
 *      to a new Level-0 SSTable
 *   3. The CompactionScheduler (from distributed-core) periodically merges
 *      SSTables using LeveledCompactionPolicy
 *   4. Reads merge results from the active memtable, any frozen memtable
 *      pending flush, and SSTables (newest first) — first match wins
 *
 * Key encoding for DynamoDB use: `<table>\x00<pk>\x00<sk>` with
 * lexicographic ordering — handled by the consumer layer, not here.
 * This store operates on opaque string keys.
 *
 * Uses distributed-core primitives:
 *   - WALWriterImpl / WALReaderImpl for memtable WAL
 *   - LeveledCompactionPolicy + CompactionScheduler for SSTable compaction
 *   - atomicWriteFile (via SSTable writer) for crash-safe flushes
 *
 * NO native dependencies. Pure TypeScript.
 */

import * as fs from 'fs';
import * as path from 'path';
import {
  WALWriterImpl,
  WALReaderImpl,
} from 'distributed-core';
import { LeveledCompactionPolicy } from 'distributed-core/dist/persistence/kv/lsm/LeveledCompactionPolicy';
import { CompactionScheduler } from 'distributed-core/dist/persistence/kv/lsm/CompactionScheduler';
import type {
  KVStore,
  KVEntry,
  KVSnapshot,
  ScanOptions,
  PaginatedKVStore,
  PagedScanOptions,
  PagedScanResult,
  ScanCursor,
  EntityUpdate,
} from 'distributed-core';
import type {
  CompactionState,
  CompactionTask,
  SegmentMeta,
  LevelStats,
} from 'distributed-core/dist/persistence/kv/lsm/CompactionPolicy';

import { Memtable, MemtableEntry } from './Memtable';
import { SSTableReader, SSTableMeta, writeSSTable, openSSTable, SSTableEntry } from './SSTable';

// ─── Configuration ──────────────────────────────────────────────────────────

export interface DiskKVStoreOptions {
  /** Directory for all persistent data (WAL + SSTables). */
  dataDir: string;
  /** Memtable size threshold in bytes before flush. Default 4MB. */
  memtableSizeBytes?: number;
  /** Compaction check interval in ms. Default 10000. */
  compactionIntervalMs?: number;
  /** L0 file count to trigger compaction. Default 4. */
  level0FileLimit?: number;
  /** Level size multiplier. Default 10. */
  levelSizeMultiplier?: number;
  /** Maximum levels. Default 7. */
  maxLevels?: number;
  /** SSTable index interval. Default 16. */
  indexInterval?: number;
}

// ─── WAL entry types ────────────────────────────────────────────────────────

interface DiskWALPut {
  op: 'PUT';
  key: string;
  /** Base64-encoded value. */
  value: string;
  seq: number;
}

interface DiskWALDelete {
  op: 'DELETE';
  key: string;
  seq: number;
}

type DiskWALEntry = DiskWALPut | DiskWALDelete;

// ─── DiskKVStore ────────────────────────────────────────────────────────────

export class DiskKVStore implements PaginatedKVStore<string, Buffer> {
  private readonly dataDir: string;
  private readonly sstDir: string;
  private readonly walPath: string;
  private readonly opts: Required<Omit<DiskKVStoreOptions, 'dataDir'>>;

  private memtable: Memtable;
  private frozenMemtable: Memtable | null = null;
  private sstables: SSTableReader[] = []; // sorted: newest first per level
  private sstMeta: SSTableMeta[] = [];

  private walWriter: WALWriterImpl | null = null;
  private compactionScheduler: CompactionScheduler | null = null;
  private seq = 0;
  private sstCounter = 0;
  private flushing = false;
  private started = false;

  constructor(options: DiskKVStoreOptions) {
    this.dataDir = options.dataDir;
    this.sstDir = path.join(options.dataDir, 'sst');
    this.walPath = path.join(options.dataDir, 'memtable.wal');
    this.opts = {
      memtableSizeBytes: options.memtableSizeBytes ?? 4 * 1024 * 1024,
      compactionIntervalMs: options.compactionIntervalMs ?? 10_000,
      level0FileLimit: options.level0FileLimit ?? 4,
      levelSizeMultiplier: options.levelSizeMultiplier ?? 10,
      maxLevels: options.maxLevels ?? 7,
      indexInterval: options.indexInterval ?? 16,
    };

    this.memtable = new Memtable({ maxSizeBytes: this.opts.memtableSizeBytes });
  }

  // ─── Lifecycle ──────────────────────────────────────────────────────────

  async start(): Promise<void> {
    if (this.started) return;

    // Ensure directories exist
    fs.mkdirSync(this.dataDir, { recursive: true });
    fs.mkdirSync(this.sstDir, { recursive: true });

    // Recover existing SSTables
    await this.recoverSSTables();

    // Recover WAL -> rebuild memtable
    await this.recoverWAL();

    // Initialize WAL writer
    this.walWriter = new WALWriterImpl({
      filePath: this.walPath,
      maxFileSize: 64 * 1024 * 1024, // 64MB WAL segments
      syncInterval: 1000,
      checksumEnabled: true,
    });
    await this.walWriter.initialize();

    // Start compaction scheduler
    const policy = new LeveledCompactionPolicy({
      level0FileLimit: this.opts.level0FileLimit,
      levelSizeMultiplier: this.opts.levelSizeMultiplier,
      maxLevels: this.opts.maxLevels,
    });

    this.compactionScheduler = new CompactionScheduler({
      policy,
      readState: () => this.readCompactionState(),
      execute: (task) => this.executeCompaction(task),
      intervalMs: this.opts.compactionIntervalMs,
      onExecuteError: (err) => {
        // Log but continue — scheduler handles this gracefully
        console.error('[DiskKVStore] compaction error:', err);
      },
    });
    await this.compactionScheduler.start();

    this.started = true;
  }

  async stop(): Promise<void> {
    if (!this.started) return;

    // Stop compaction first
    if (this.compactionScheduler) {
      await this.compactionScheduler.stop();
      this.compactionScheduler = null;
    }

    // Flush remaining memtable to SSTable
    if (this.memtable.count > 0) {
      await this.flushMemtable();
    }

    // Close WAL
    if (this.walWriter) {
      await this.walWriter.sync();
      await this.walWriter.close();
      this.walWriter = null;
    }

    this.started = false;
  }

  // ─── KVStore interface ──────────────────────────────────────────────────

  async get(key: string): Promise<Buffer | undefined> {
    // 1. Check active memtable
    const memEntry = this.memtable.get(key);
    if (memEntry !== undefined) {
      return memEntry.value === null ? undefined : memEntry.value;
    }

    // 2. Check frozen memtable (if flush in progress)
    if (this.frozenMemtable) {
      const frozenEntry = this.frozenMemtable.get(key);
      if (frozenEntry !== undefined) {
        return frozenEntry.value === null ? undefined : frozenEntry.value;
      }
    }

    // 3. Check SSTables (newest first — first match wins)
    for (const sst of this.sstables) {
      const result = sst.get(key);
      if (result !== undefined) {
        // null = tombstone, treat as deleted
        return result === null ? undefined : result;
      }
    }

    return undefined;
  }

  async put(key: string, value: Buffer): Promise<void> {
    this.seq++;

    // Write to WAL first (durability)
    if (this.walWriter) {
      await this.logToWAL({ op: 'PUT', key, value: value.toString('base64'), seq: this.seq });
    }

    // Write to memtable
    this.memtable.put(key, value, this.seq);

    // Check if flush is needed
    if (this.memtable.shouldFlush && !this.flushing) {
      await this.flushMemtable();
    }
  }

  async delete(key: string): Promise<void> {
    this.seq++;

    // Write tombstone to WAL
    if (this.walWriter) {
      await this.logToWAL({ op: 'DELETE', key, seq: this.seq });
    }

    // Write tombstone to memtable
    this.memtable.put(key, null, this.seq);

    // Check if flush is needed
    if (this.memtable.shouldFlush && !this.flushing) {
      await this.flushMemtable();
    }
  }

  scan(opts: ScanOptions<string>): AsyncIterable<KVEntry<string, Buffer>> {
    const self = this;
    return {
      [Symbol.asyncIterator]() {
        return self.scanIterator(opts, false);
      },
    };
  }

  scanReverse(opts: ScanOptions<string>): AsyncIterable<KVEntry<string, Buffer>> {
    const self = this;
    return {
      [Symbol.asyncIterator]() {
        return self.scanIterator(opts, true);
      },
    };
  }

  async size(): Promise<number> {
    // Count all unique live keys — O(n) scan required
    let count = 0;
    for await (const _ of this.scan({})) {
      count++;
    }
    return count;
  }

  async snapshot(): Promise<KVSnapshot<string, Buffer>> {
    const entries: KVEntry<string, Buffer>[] = [];
    for await (const entry of this.scan({})) {
      entries.push(entry);
    }
    // Compute checksum
    const crypto = await import('crypto');
    const hash = crypto.createHash('sha256');
    for (const e of entries) {
      hash.update(e.key);
      hash.update(e.value);
    }
    return { entries, checksum: hash.digest('hex') };
  }

  async restore(snap: KVSnapshot<string, Buffer>): Promise<void> {
    // Clear everything and rebuild from snapshot
    this.memtable = new Memtable({ maxSizeBytes: this.opts.memtableSizeBytes });
    this.frozenMemtable = null;

    // Remove all SSTables
    for (const meta of this.sstMeta) {
      try { fs.unlinkSync(meta.path); } catch {}
    }
    this.sstables = [];
    this.sstMeta = [];
    this.seq = 0;

    // Insert all entries
    for (const entry of snap.entries) {
      this.seq++;
      this.memtable.put(entry.key, entry.value, this.seq);
    }

    // Flush to SSTable
    if (this.memtable.count > 0) {
      await this.flushMemtable();
    }
  }

  // ─── PaginatedKVStore interface ─────────────────────────────────────────

  async scanPaged(opts: PagedScanOptions<string>): Promise<PagedScanResult<string, Buffer>> {
    return this.scanPagedImpl(opts, false);
  }

  async scanPagedReverse(opts: PagedScanOptions<string>): Promise<PagedScanResult<string, Buffer>> {
    return this.scanPagedImpl(opts, true);
  }

  // ─── Flush & Compaction ─────────────────────────────────────────────────

  private async flushMemtable(): Promise<void> {
    if (this.flushing) return;
    if (this.memtable.count === 0) return;

    this.flushing = true;
    try {
      // Freeze current memtable and create a new one
      this.memtable.freeze();
      this.frozenMemtable = this.memtable;
      this.memtable = new Memtable({ maxSizeBytes: this.opts.memtableSizeBytes });

      // Write frozen memtable to SSTable
      this.sstCounter++;
      const sstId = `L0_${String(this.sstCounter).padStart(8, '0')}`;
      const sstPath = path.join(this.sstDir, `${sstId}.sst`);

      const rawMeta = await writeSSTable(sstPath, this.frozenMemtable.entries(), {
        indexInterval: this.opts.indexInterval,
      });
      const fixedMeta: SSTableMeta = { ...rawMeta, id: sstId, level: 0 };

      // Open the new SSTable
      const reader = new SSTableReader(fixedMeta);
      reader.open();

      // Add to front (newest first)
      this.sstables.unshift(reader);
      this.sstMeta.unshift(fixedMeta);

      // Clear frozen memtable
      this.frozenMemtable = null;

      // Truncate WAL (all entries are now durable in SSTable)
      if (this.walWriter) {
        await this.walWriter.truncateBefore(this.seq + 1);
      }
    } finally {
      this.flushing = false;
    }
  }

  private readCompactionState(): CompactionState {
    const segments: SegmentMeta[] = this.sstMeta.map(m => ({
      id: m.id,
      level: m.level,
      sizeBytes: m.sizeBytes,
      keyRange: { lo: m.minKey, hi: m.maxKey },
      tombstoneCount: m.tombstoneCount,
      createdAtMs: m.createdAtMs,
    }));

    // Compute per-level stats
    const levelMap = new Map<number, { sizeBytes: number; segmentCount: number }>();
    for (const m of this.sstMeta) {
      const existing = levelMap.get(m.level) ?? { sizeBytes: 0, segmentCount: 0 };
      existing.sizeBytes += m.sizeBytes;
      existing.segmentCount += 1;
      levelMap.set(m.level, existing);
    }

    const levels: LevelStats[] = [];
    for (const [level, stats] of levelMap.entries()) {
      levels.push({ level, sizeBytes: stats.sizeBytes, segmentCount: stats.segmentCount });
    }
    levels.sort((a, b) => a.level - b.level);

    return { segments, levels };
  }

  private async executeCompaction(task: CompactionTask): Promise<void> {
    const inputIds = new Set(task.inputSegmentIds);

    // Gather input readers
    const inputReaders: SSTableReader[] = [];
    for (const sst of this.sstables) {
      if (inputIds.has(sst.meta.id)) {
        inputReaders.push(sst);
      }
    }

    if (inputReaders.length === 0) return;

    // Merge all input SSTables into a single sorted stream
    const merged = this.mergeSSTables(inputReaders);

    // Write output SSTable at the target level
    this.sstCounter++;
    const outputId = `L${task.outputLevel}_${String(this.sstCounter).padStart(8, '0')}`;
    const outputPath = path.join(this.sstDir, `${outputId}.sst`);

    // Collect merged entries, dropping tombstones at the highest level
    const entries: MemtableEntry[] = [];
    let seq = 0;
    for (const e of merged) {
      // Keep tombstones unless at the max level (where they can be safely dropped)
      if (e.value === null && task.outputLevel >= this.opts.maxLevels - 1) {
        continue; // Safe to drop tombstone at deepest level
      }
      entries.push({ key: e.key, value: e.value, seq: seq++ });
    }

    if (entries.length === 0) {
      // All entries were tombstones dropped at deepest level — just remove inputs
      this.removeSSTablesByIds(inputIds);
      return;
    }

    const meta = await writeSSTable(outputPath, entries, {
      indexInterval: this.opts.indexInterval,
    });
    const fixedMeta: SSTableMeta = { ...meta, id: outputId, level: task.outputLevel };

    const reader = new SSTableReader(fixedMeta);
    reader.open();

    // Remove input SSTables, add output
    this.removeSSTablesByIds(inputIds);
    this.sstables.push(reader);
    this.sstMeta.push(fixedMeta);

    // Re-sort: newer/higher-level first for read priority
    this.sortSSTables();

    // Delete input SSTable files
    for (const r of inputReaders) {
      try { fs.unlinkSync(r.meta.path); } catch {}
    }
  }

  // ─── Recovery ───────────────────────────────────────────────────────────

  private async recoverSSTables(): Promise<void> {
    let files: string[];
    try {
      files = fs.readdirSync(this.sstDir).filter(f => f.endsWith('.sst'));
    } catch {
      return; // No SST directory yet
    }

    for (const file of files) {
      const filePath = path.join(this.sstDir, file);
      try {
        // Parse level from filename: L<level>_<counter>.sst
        const match = file.match(/^L(\d+)_(\d+)\.sst$/);
        const level = match ? parseInt(match[1], 10) : 0;
        const counter = match ? parseInt(match[2], 10) : 0;
        if (counter >= this.sstCounter) {
          this.sstCounter = counter;
        }

        const reader = openSSTable(filePath, level);
        this.sstables.push(reader);
        this.sstMeta.push(reader.meta);
      } catch (err) {
        console.error(`[DiskKVStore] Failed to open SSTable ${file}:`, err);
      }
    }

    this.sortSSTables();
  }

  private async recoverWAL(): Promise<void> {
    // Check if WAL files exist
    try {
      fs.accessSync(this.walPath);
    } catch {
      return; // No WAL to recover
    }

    try {
      const reader = new WALReaderImpl(this.walPath);
      await reader.initialize();
      const entries = await reader.readAll();
      await reader.close();

      for (const walEntry of entries) {
        const payload = walEntry.data.metadata as DiskWALEntry | undefined;
        if (!payload) continue;

        if (payload.seq > this.seq) this.seq = payload.seq;

        switch (payload.op) {
          case 'PUT': {
            const value = Buffer.from(payload.value, 'base64');
            this.memtable.put(payload.key, value, payload.seq);
            break;
          }
          case 'DELETE': {
            this.memtable.put(payload.key, null, payload.seq);
            break;
          }
        }
      }
    } catch (err) {
      console.error('[DiskKVStore] WAL recovery error (continuing with partial state):', err);
    }
  }

  // ─── Scan implementation ────────────────────────────────────────────────

  private async *scanIterator(
    opts: ScanOptions<string>,
    reverse: boolean,
  ): AsyncIterableIterator<KVEntry<string, Buffer>> {
    const { limit } = opts;
    let yielded = 0;

    // Merge all sources: memtable + frozen + SSTables
    const merged = this.mergeAllSources(opts, reverse);

    for (const entry of merged) {
      if (limit !== undefined && yielded >= limit) break;
      // Skip tombstones
      if (entry.value === null) continue;
      yield { key: entry.key, value: entry.value };
      yielded++;
    }
  }

  private async scanPagedImpl(
    opts: PagedScanOptions<string>,
    reverse: boolean,
  ): Promise<PagedScanResult<string, Buffer>> {
    const { limit = 1000, cursor } = opts;

    // Decode cursor (just the last key seen)
    let adjustedOpts = { ...opts };
    if (cursor) {
      const decoded = JSON.parse(Buffer.from(cursor.opaque, 'base64').toString('utf-8')) as {
        lastKey: string;
        direction: 'forward' | 'reverse';
      };

      if ((decoded.direction === 'forward') !== !reverse) {
        throw new Error('Cursor direction mismatch');
      }

      if (reverse) {
        // Resume before the last key
        adjustedOpts = { ...adjustedOpts, hi: decoded.lastKey, hiInclusive: false };
      } else {
        // Resume after the last key
        adjustedOpts = { ...adjustedOpts, lo: decoded.lastKey, loInclusive: false };
      }
    }

    const entries: KVEntry<string, Buffer>[] = [];
    // Fetch limit + 1 to determine if there's more
    let count = 0;
    const merged = this.mergeAllSources(adjustedOpts, reverse);
    let hasMore = false;

    for (const entry of merged) {
      if (entry.value === null) continue; // Skip tombstones
      if (count >= limit) {
        hasMore = true;
        break;
      }
      entries.push({ key: entry.key, value: entry.value });
      count++;
    }

    let nextCursor: ScanCursor | null = null;
    if (hasMore && entries.length > 0) {
      const lastEntry = entries[entries.length - 1];
      const cursorData = JSON.stringify({
        lastKey: lastEntry.key,
        direction: reverse ? 'reverse' : 'forward',
      });
      nextCursor = { opaque: Buffer.from(cursorData, 'utf-8').toString('base64') };
    }

    return { entries, nextCursor };
  }

  // ─── Merge logic ────────────────────────────────────────────────────────

  /**
   * Merge all data sources (memtable, frozen memtable, SSTables) into a
   * single sorted stream. For each unique key, the newest version wins.
   */
  private *mergeAllSources(
    opts: ScanOptions<string>,
    reverse: boolean,
  ): IterableIterator<SSTableEntry> {
    // Collect iterators from all sources
    type Source = { key: string; value: Buffer | null; sourceIdx: number };

    // Build arrays of entries from each source (already sorted)
    const sources: Array<Iterator<{ key: string; value: Buffer | null }>> = [];

    // Source 0: active memtable (highest priority)
    const memScanOpts = { lo: opts.lo, hi: opts.hi, loInclusive: opts.loInclusive, hiInclusive: opts.hiInclusive };
    if (reverse) {
      sources.push(this.memtableToIterator(this.memtable.scanReverse(memScanOpts)));
    } else {
      sources.push(this.memtableToIterator(this.memtable.scan(memScanOpts)));
    }

    // Source 1: frozen memtable (if exists)
    if (this.frozenMemtable) {
      if (reverse) {
        sources.push(this.memtableToIterator(this.frozenMemtable.scanReverse(memScanOpts)));
      } else {
        sources.push(this.memtableToIterator(this.frozenMemtable.scan(memScanOpts)));
      }
    }

    // Sources 2+: SSTables (already ordered newest-first)
    for (const sst of this.sstables) {
      if (reverse) {
        sources.push(sst.scanReverse(memScanOpts));
      } else {
        sources.push(sst.scan(memScanOpts));
      }
    }

    // k-way merge with dedup (first occurrence of each key wins)
    // For simplicity and correctness, use a heap-based merge
    yield* this.kWayMerge(sources, reverse);
  }

  private *memtableToIterator(
    iter: IterableIterator<MemtableEntry>,
  ): IterableIterator<{ key: string; value: Buffer | null }> {
    for (const e of iter) {
      yield { key: e.key, value: e.value };
    }
  }

  /**
   * K-way merge of sorted iterators with deduplication.
   * For each key, the entry from the lowest source index wins (newest source).
   */
  private *kWayMerge(
    sources: Array<Iterator<{ key: string; value: Buffer | null }>>,
    reverse: boolean,
  ): IterableIterator<SSTableEntry> {
    // Initialize heap entries
    interface HeapEntry {
      key: string;
      value: Buffer | null;
      sourceIdx: number;
    }

    const heap: HeapEntry[] = [];
    const iters = sources.map(s => s);

    // Initialize: get first element from each source
    for (let i = 0; i < iters.length; i++) {
      const result = iters[i].next();
      if (!result.done) {
        heap.push({ key: result.value.key, value: result.value.value, sourceIdx: i });
      }
    }

    // Build initial heap
    const compare = reverse
      ? (a: HeapEntry, b: HeapEntry) => {
          if (a.key > b.key) return -1;
          if (a.key < b.key) return 1;
          return a.sourceIdx - b.sourceIdx; // Lower source index = newer
        }
      : (a: HeapEntry, b: HeapEntry) => {
          if (a.key < b.key) return -1;
          if (a.key > b.key) return 1;
          return a.sourceIdx - b.sourceIdx; // Lower source index = newer
        };

    // Simple array-based min-heap (sufficient for typical < 20 sources)
    heap.sort(compare);

    let lastKey: string | undefined;

    while (heap.length > 0) {
      // Pop the smallest/largest entry
      const entry = heap.shift()!;

      // Advance that source's iterator
      const result = iters[entry.sourceIdx].next();
      if (!result.done) {
        // Insert into sorted position
        const newEntry: HeapEntry = {
          key: result.value.key,
          value: result.value.value,
          sourceIdx: entry.sourceIdx,
        };
        const insertIdx = this.binarySearchInsert(heap, newEntry, compare);
        heap.splice(insertIdx, 0, newEntry);
      }

      // Dedup: skip if same key as last yielded
      if (entry.key === lastKey) continue;
      lastKey = entry.key;

      yield { key: entry.key, value: entry.value };
    }
  }

  private binarySearchInsert<T>(arr: T[], item: T, compare: (a: T, b: T) => number): number {
    let lo = 0;
    let hi = arr.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (compare(arr[mid], item) <= 0) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  /**
   * Merge multiple SSTables for compaction. Returns entries in sorted order,
   * with the newest value for each key.
   */
  private *mergeSSTables(readers: SSTableReader[]): IterableIterator<SSTableEntry> {
    const sources: Array<Iterator<SSTableEntry>> = readers.map(r => r.scan());
    yield* this.kWayMerge(sources, false);
  }

  // ─── Helpers ────────────────────────────────────────────────────────────

  private removeSSTablesByIds(ids: Set<string>): void {
    this.sstables = this.sstables.filter(s => !ids.has(s.meta.id));
    this.sstMeta = this.sstMeta.filter(m => !ids.has(m.id));
  }

  /**
   * Sort SSTables for read priority:
   * - Level 0 SSTables are ordered by creation time descending (newest first)
   * - Higher level SSTables are ordered by level ascending, then creation time descending
   * This ensures newer data shadows older data in reads.
   */
  private sortSSTables(): void {
    const combined = this.sstables.map((reader, i) => ({ reader, meta: this.sstMeta[i] }));
    combined.sort((a, b) => {
      // L0 always comes first (newest data)
      if (a.meta.level === 0 && b.meta.level !== 0) return -1;
      if (a.meta.level !== 0 && b.meta.level === 0) return 1;
      // Within same level, newer first
      if (a.meta.level === b.meta.level) {
        return b.meta.createdAtMs - a.meta.createdAtMs;
      }
      // Lower levels first (they have newer data)
      return a.meta.level - b.meta.level;
    });
    this.sstables = combined.map(c => c.reader);
    this.sstMeta = combined.map(c => c.meta);
  }

  private async logToWAL(entry: DiskWALEntry): Promise<void> {
    if (!this.walWriter) return;
    const update: EntityUpdate = {
      entityId: `kv:${entry.key}`,
      version: entry.seq,
      timestamp: Date.now(),
      operation: entry.op === 'PUT' ? 'UPDATE' : 'DELETE',
      metadata: entry as unknown as Record<string, unknown>,
    };
    await this.walWriter.append(update);
  }
}
