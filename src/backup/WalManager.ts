import fs from 'fs';
import path from 'path';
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
 * PITR restore = load nearest snapshot before target time + replay WAL entries up to target.
 * Retention: WAL entries older than retentionDays are pruned on load.
 */
export class WalManager {
  private walPath: string;
  private retentionDays: number;

  constructor(options: { walDir: string; retentionDays?: number }) {
    if (!fs.existsSync(options.walDir)) {
      fs.mkdirSync(options.walDir, { recursive: true });
    }
    this.walPath = path.join(options.walDir, 'wal.jsonl');
    this.retentionDays = options.retentionDays ?? 35;
  }

  append(entry: WalEntry): void {
    fs.appendFileSync(this.walPath, JSON.stringify(entry) + '\n', 'utf8');
  }

  recordPut(tableName: string, item: Item): void {
    this.append({ timestamp: Date.now(), tableName, op: 'PUT', item });
  }

  recordDelete(tableName: string, key: Key): void {
    this.append({ timestamp: Date.now(), tableName, op: 'DELETE', key });
  }

  readEntries(fromMs?: number, toMs?: number): WalEntry[] {
    if (!fs.existsSync(this.walPath)) return [];
    const cutoff = Date.now() - this.retentionDays * 24 * 60 * 60 * 1000;
    return fs.readFileSync(this.walPath, 'utf8')
      .split('\n')
      .filter(l => l.trim())
      .map(l => JSON.parse(l) as WalEntry)
      .filter(e => e.timestamp >= (fromMs ?? cutoff))
      .filter(e => toMs == null || e.timestamp <= toMs);
  }

  /**
   * PITR: restore store to state at targetMs using snapshotManager for the base snapshot.
   * Finds the latest snapshot created before targetMs, rebuilds it, then replays WAL.
   */
  restoreToTime(targetMs: number, snapshotManager: SnapshotManager): ItemStore {
    // Find best snapshot: latest one at or before targetMs
    const snapshots = snapshotManager.listSnapshots().filter(s => s.timestamp <= targetMs);
    if (snapshots.length === 0) {
      throw new Error(`No snapshot found at or before ${new Date(targetMs).toISOString()}`);
    }
    const best: SnapshotMetadata = snapshots[0]; // Already sorted most recent first

    // Rebuild store from snapshot
    const data = snapshotManager.restoreSnapshot(best.snapshotId);
    const store = snapshotManager.rebuildStore(data);

    // Replay WAL entries from snapshot time to targetMs
    const walEntries = this.readEntries(best.timestamp, targetMs);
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

  /** Prune WAL entries older than retentionDays. Rewrites the WAL file. */
  pruneOldEntries(): number {
    if (!fs.existsSync(this.walPath)) return 0;
    const cutoff = Date.now() - this.retentionDays * 24 * 60 * 60 * 1000;
    const all = fs.readFileSync(this.walPath, 'utf8')
      .split('\n')
      .filter(l => l.trim())
      .map(l => JSON.parse(l) as WalEntry);
    const kept = all.filter(e => e.timestamp >= cutoff);
    fs.writeFileSync(this.walPath, kept.map(e => JSON.stringify(e)).join('\n') + (kept.length ? '\n' : ''), 'utf8');
    return all.length - kept.length;
  }
}
