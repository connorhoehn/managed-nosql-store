import fs from 'fs';
import path from 'path';
import { WALWriterImpl, WALReaderImpl } from 'distributed-core';
import type { EntityUpdate } from 'distributed-core';
import { Item, Key } from '../types';
import { ItemStore } from '../store/ItemStore';
import { putItem } from '../operations/put-item';
import { deleteItem } from '../operations/delete-item';
import { SnapshotManager, SnapshotMetadata } from './SnapshotManager';


export type WalOpType = 'PUT' | 'DELETE';

export interface WalEntry {
  timestamp: number;
  tableName: string;
  op: WalOpType;
  item?: Item;
  key?: Key;
}

/**
 * Append-only write-ahead log for point-in-time restore (PITR).
 *
 * Backed by `WALWriterImpl`/`WALReaderImpl` from distributed-core, which
 * gives us per-entry checksums, segmentation (atomic rotation at
 * `maxFileSize`), corruption events, and LSN-ordered append.  The
 * `WalEntry` payload is packed into `EntityUpdate.metadata` so the
 * existing PITR shape (timestamp, tableName, op, item, key) is preserved
 * while the on-disk envelope upgrades.
 *
 * PITR restore = load nearest snapshot before target time + replay WAL
 * entries up to target.  Retention: `pruneOldEntries()` truncates entries
 * older than retentionDays via the WAL's LSN truncation primitive.
 */
export class WalManager {
  private writer: WALWriterImpl;
  private walPath: string;
  private retentionDays: number;
  private initialized = false;

  constructor(options: { walDir: string; retentionDays?: number }) {
    if (!fs.existsSync(options.walDir)) {
      fs.mkdirSync(options.walDir, { recursive: true });
    }
    this.walPath = `${options.walDir}/mutations.wal`;
    this.retentionDays = options.retentionDays ?? 35;
    this.writer = new WALWriterImpl({
      filePath: this.walPath,
      checksumEnabled: true,
      syncInterval: 1000,
      maxFileSize: 100 * 1024 * 1024, // 100MB segment cap
    });
  }

  /** Lazy-initialize the writer; safe to call repeatedly. */
  private async ensureInit(): Promise<void> {
    if (!this.initialized) {
      await this.writer.initialize();
      this.initialized = true;
    }
  }

  async append(entry: WalEntry): Promise<void> {
    await this.ensureInit();
    const update: EntityUpdate = {
      entityId: `${entry.tableName}:${entry.op}`,
      version: 1,
      timestamp: entry.timestamp,
      operation: entry.op === 'PUT' ? 'UPDATE' : 'DELETE',
      metadata: entry as unknown as Record<string, unknown>,
    };
    await this.writer.append(update);
  }

  async recordPut(tableName: string, item: Item): Promise<void> {
    await this.append({ timestamp: Date.now(), tableName, op: 'PUT', item });
  }

  async recordDelete(tableName: string, key: Key): Promise<void> {
    await this.append({ timestamp: Date.now(), tableName, op: 'DELETE', key });
  }

  /** Read entries in [fromMs, toMs] window; defaults: retention cutoff to +inf. */
  async readEntries(fromMs?: number, toMs?: number): Promise<WalEntry[]> {
    if (!fs.existsSync(this.walPath)) return [];
    await this.ensureInit();
    const reader = new WALReaderImpl(this.walPath);
    try {
      const cutoff = Date.now() - this.retentionDays * 24 * 60 * 60 * 1000;
      const all = await reader.readAll();
      return all
        .map(e => e.data.metadata as unknown as WalEntry)
        .filter((e): e is WalEntry => !!e)
        .filter(e => e.timestamp >= (fromMs ?? cutoff))
        .filter(e => toMs == null || e.timestamp <= toMs);
    } finally {
      await reader.close();
    }
  }

  /**
   * PITR: restore store to state at targetMs using snapshotManager for the base snapshot.
   * Finds the latest snapshot created before targetMs, rebuilds it, then replays WAL.
   */
  async restoreToTime(targetMs: number, snapshotManager: SnapshotManager): Promise<ItemStore> {
    const snapshots = snapshotManager.listSnapshots().filter(s => s.timestamp <= targetMs);
    if (snapshots.length === 0) {
      throw new Error(`No snapshot found at or before ${new Date(targetMs).toISOString()}`);
    }
    const best: SnapshotMetadata = snapshots[0];

    const data = snapshotManager.restoreSnapshot(best.snapshotId);
    const store = await snapshotManager.rebuildStore(data);

    const walEntries = await this.readEntries(best.timestamp, targetMs);
    for (const entry of walEntries) {
      if (entry.op === 'PUT' && entry.item) {
        await putItem(store, { tableName: entry.tableName, item: entry.item });
      } else if (entry.op === 'DELETE' && entry.key) {
        try {
          await deleteItem(store, { tableName: entry.tableName, key: entry.key });
        } catch {
          // Item may not exist if WAL entry precedes the snapshot item
        }
      }
    }

    return store;
  }

  /**
   * Prune WAL entries older than retentionDays. Uses the WAL's LSN-based
   * truncation primitive: walks current entries, finds the highest LSN whose
   * timestamp is below the cutoff, then truncates everything ≤ that LSN.
   * Returns the count of pruned entries.
   */
  async pruneOldEntries(): Promise<number> {
    if (!fs.existsSync(this.walPath)) return 0;
    await this.ensureInit();
    const reader = new WALReaderImpl(this.walPath);
    let cutoffLSN = 0;
    let prunedCount = 0;
    try {
      const cutoff = Date.now() - this.retentionDays * 24 * 60 * 60 * 1000;
      const all = await reader.readAll();
      for (const e of all) {
        const meta = e.data.metadata as unknown as WalEntry | undefined;
        if (meta && meta.timestamp < cutoff) {
          cutoffLSN = e.logSequenceNumber;
          prunedCount++;
        }
      }
    } finally {
      await reader.close();
    }
    if (cutoffLSN > 0) {
      // truncateBefore(N) keeps entries with LSN >= N, so pass cutoffLSN+1.
      await this.writer.truncateBefore(cutoffLSN + 1);
    }
    return prunedCount;
  }

  /**
   * Flush pending WAL entries to disk without closing the writer.
   * Call before taking a snapshot to ensure in-flight writes are persisted
   * so they become visible to the sync reader during PITR restore.
   */
  async flush(): Promise<void> {
    if (this.initialized) {
      await this.writer.flush();
    }
  }

  /** Flush + close the underlying writer.  Safe to omit; writer also auto-syncs. */
  async close(): Promise<void> {
    if (this.initialized) {
      await this.writer.close();
      this.initialized = false;
    }
  }

  /**
   * Synchronous WAL replay — used by HTTP-handler-dispatched RestoreTableToPointInTime
   * since `dispatch()` is sync (multiple sync callers in tests + RaftClusterServer).
   *
   * Reads all on-disk JSON-line segments produced by `WALWriterImpl`, parses each
   * line as JSON, recovers our `WalEntry` from `data.metadata`, and filters by
   * the provided timestamp window. Matches the logic of `WALSegmentManager.
   * readAllEntries` + `WalManager.readEntries`, just sync.
   *
   * Caller is responsible for flushing pending writes (via `await close()` or
   * by relying on the syncInterval) before invoking — entries still buffered
   * in the writer's in-memory queue are not visible to a sync reader.
   */
  readEntriesSync(fromMs?: number, toMs?: number): WalEntry[] {
    const dir = path.dirname(this.walPath);
    const baseName = path.basename(this.walPath);
    if (!fs.existsSync(dir)) return [];
    const files = fs.readdirSync(dir);
    // Active segment + rotated segments (`<base>.NNNN`) — sort rotations by
    // numeric suffix, append the active file last.
    const rotated: Array<{ num: number; file: string }> = [];
    let activeExists = false;
    for (const f of files) {
      if (f === baseName) { activeExists = true; continue; }
      if (!f.startsWith(`${baseName}.`)) continue;
      const suffix = f.slice(baseName.length + 1);
      const n = Number.parseInt(suffix, 10);
      if (!Number.isFinite(n)) continue;
      rotated.push({ num: n, file: f });
    }
    rotated.sort((a, b) => a.num - b.num);
    const segPaths: string[] = rotated.map(r => path.join(dir, r.file));
    if (activeExists) segPaths.push(this.walPath);
    const out: WalEntry[] = [];
    const cutoff = fromMs ?? Date.now() - this.retentionDays * 24 * 60 * 60 * 1000;
    for (const p of segPaths) {
      let content: string;
      try {
        content = fs.readFileSync(p, 'utf-8');
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === 'ENOENT') continue;
        throw err;
      }
      for (const rawLine of content.split('\n')) {
        const line = rawLine.trim();
        if (!line) continue;
        let entry: { data?: { metadata?: WalEntry } };
        try {
          entry = JSON.parse(line);
        } catch {
          // Malformed line — skip. (Async path emits a 'corruption' event;
          // sync path quietly drops since we have no event channel.)
          continue;
        }
        const meta = entry?.data?.metadata;
        if (!meta || typeof meta.timestamp !== 'number') continue;
        if (meta.timestamp < cutoff) continue;
        if (toMs != null && meta.timestamp > toMs) continue;
        out.push(meta);
      }
    }
    // Replay order = LSN order = insertion order across segments. Within a
    // segment they're already in append order; rotated segments precede the
    // active one (built via segPaths above), so the concatenation is correct.
    return out;
  }

  /**
   * Sync variant of `restoreToTime` for HTTP-handler dispatch. See
   * `readEntriesSync` for the rationale.
   */
  restoreToTimeSync(targetMs: number, snapshotManager: SnapshotManager): ItemStore {
    const snapshots = snapshotManager.listSnapshots().filter(s => s.timestamp <= targetMs);
    if (snapshots.length === 0) {
      throw new Error(`No snapshot found at or before ${new Date(targetMs).toISOString()}`);
    }
    const best: SnapshotMetadata = snapshots[0];

    const data = snapshotManager.restoreSnapshot(best.snapshotId);
    const store = snapshotManager.rebuildStore(data);

    const walEntries = this.readEntriesSync(best.timestamp, targetMs);
    for (const entry of walEntries) {
      if (entry.op === 'PUT' && entry.item) {
        putItem(store, { tableName: entry.tableName, item: entry.item });
      } else if (entry.op === 'DELETE' && entry.key) {
        try {
          deleteItem(store, { tableName: entry.tableName, key: entry.key });
        } catch {
          // Item may not exist if WAL entry precedes the snapshot item
        }
      }
    }
    return store;
  }
}
