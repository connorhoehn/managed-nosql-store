import fs from 'fs';
import path from 'path';
import { ItemStore } from '../store/ItemStore';
import { createTable } from '../operations/create-table';
import { putItem } from '../operations/put-item';

function atomicWriteSync(finalPath: string, data: string): void {
  const tmpPath = `${finalPath}.tmp.${process.pid}.${Date.now()}`;
  let fd: number | undefined;
  try {
    fd = fs.openSync(tmpPath, 'w');
    fs.writeSync(fd, data, 0, 'utf8');
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = undefined;
    fs.renameSync(tmpPath, finalPath);
  } catch (err) {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch {} }
    try { fs.unlinkSync(tmpPath); } catch {}
    throw err;
  }
}

/**
 * Snapshot-based backup manager
 *
 * Current implementation: full snapshots only (no WAL, no PITR)
 * Phase 8 evolution: add WAL tracking for point-in-time restore
 */
export interface SnapshotMetadata {
  snapshotId: string;
  timestamp: number;
  tableNames: string[];
  totalItems: number;
  sizeBytes: number;
}

export interface SnapshotData {
  tables: Array<{
    tableName: string;
    schema: any;
    items: any[];
  }>;
}

export interface BackupOptions {
  backupDir: string;
  retentionDays?: number; // Default 35
}

export class SnapshotManager {
  private backupDir: string;
  private retentionDays: number;

  constructor(options: BackupOptions) {
    this.backupDir = options.backupDir;
    this.retentionDays = options.retentionDays || 35;

    // Create backup directory if it doesn't exist
    if (!fs.existsSync(this.backupDir)) {
      fs.mkdirSync(this.backupDir, { recursive: true });
    }
  }

  /**
   * Create a full snapshot of the store
   */
  createSnapshot(store: ItemStore): SnapshotMetadata {
    const snapshotId = `snapshot-${Date.now()}-${Math.random().toString(36).substring(7)}`;
    const timestamp = Date.now();

    // Export all tables via Scan
    const tableNames = store.listTables();
    const snapshotData: SnapshotData = { tables: [] };
    let totalItems = 0;

    for (const tableName of tableNames) {
      const schema = store.getSchema(tableName);
      // Hot-tier only via the direct `store.scan` — cold-tier items
      // already have their own durability story (the cold backend's WAL +
      // SSTables), and a logical snapshot here would double-write what
      // the LSM is already persisting. Bypasses the public `scan` op
      // (which is async) so this method stays sync.
      const items = store.scan(tableName);

      snapshotData.tables.push({
        tableName,
        schema,
        items,
      });

      totalItems += items.length;
    }

    const serialized = JSON.stringify(snapshotData, null, 2);
    const sizeBytes = Buffer.byteLength(serialized, 'utf8');

    // Write snapshot to disk atomically (write-temp → fsync → rename) so a
    // crash mid-write can't leave a partial JSON file at the final path.
    // Sync mirror of distributed-core's `atomicWriteFile`; switch to that
    // when this method goes async.
    const snapshotPath = path.join(this.backupDir, `${snapshotId}.json`);
    atomicWriteSync(snapshotPath, serialized);

    // Write metadata
    const metadata: SnapshotMetadata = {
      snapshotId,
      timestamp,
      tableNames,
      totalItems,
      sizeBytes,
    };

    const metadataPath = path.join(this.backupDir, `${snapshotId}.meta.json`);
    atomicWriteSync(metadataPath, JSON.stringify(metadata, null, 2));

    // Cleanup old snapshots
    this.cleanupOldSnapshots();

    return metadata;
  }

  /** Returns true if the snapshot file exists locally on this node's disk. */
  snapshotExists(snapshotId: string): boolean {
    return fs.existsSync(path.join(this.backupDir, `${snapshotId}.json`));
  }

  /**
   * Read the raw bytes of a snapshot file. Used by the snapshot-replication
   * endpoint to stream the payload to peers.
   *
   * Throws if the snapshot does not exist.
   */
  readSnapshotBytes(snapshotId: string): Buffer {
    const p = path.join(this.backupDir, `${snapshotId}.json`);
    if (!fs.existsSync(p)) {
      throw new Error(`Snapshot not found: ${snapshotId}`);
    }
    return fs.readFileSync(p);
  }

  /**
   * Write snapshot bytes received from the leader to disk. Idempotent when the
   * file already exists with identical content (compare-by-checksum). The
   * checksum is the caller's responsibility — this method just does the write.
   *
   * Uses the same atomic-write path as createSnapshot so a crash mid-write
   * can't leave a partial JSON file.
   */
  writeSnapshotBytes(snapshotId: string, bytes: Buffer): void {
    const finalPath = path.join(this.backupDir, `${snapshotId}.json`);
    // Idempotent: if the file already exists we leave it untouched.
    // The caller already verified the checksum matches so re-writing would
    // be a no-op at best and a race at worst.
    if (fs.existsSync(finalPath)) return;
    atomicWriteSync(finalPath, bytes.toString('utf8'));
  }

  /**
   * Restore store from a snapshot
   */
  restoreSnapshot(snapshotId: string): SnapshotData {
    const snapshotPath = path.join(this.backupDir, `${snapshotId}.json`);

    if (!fs.existsSync(snapshotPath)) {
      throw new Error(`Snapshot not found: ${snapshotId}`);
    }

    const serialized = fs.readFileSync(snapshotPath, 'utf8');
    return JSON.parse(serialized) as SnapshotData;
  }

  /**
   * List all available snapshots
   */
  listSnapshots(): SnapshotMetadata[] {
    const files = fs.readdirSync(this.backupDir).filter(f => f.endsWith('.meta.json'));

    return files.map(file => {
      const metadataPath = path.join(this.backupDir, file);
      const content = fs.readFileSync(metadataPath, 'utf8');
      return JSON.parse(content) as SnapshotMetadata;
    }).sort((a, b) => b.timestamp - a.timestamp); // Most recent first
  }

  /**
   * Delete a snapshot
   */
  deleteSnapshot(snapshotId: string): void {
    const snapshotPath = path.join(this.backupDir, `${snapshotId}.json`);
    const metadataPath = path.join(this.backupDir, `${snapshotId}.meta.json`);

    if (fs.existsSync(snapshotPath)) {
      fs.unlinkSync(snapshotPath);
    }
    if (fs.existsSync(metadataPath)) {
      fs.unlinkSync(metadataPath);
    }
  }

  /**
   * Reconstruct an ItemStore from snapshot data (returned by restoreSnapshot).
   */
  rebuildStore(data: SnapshotData): ItemStore {
    const store = new ItemStore();
    for (const table of data.tables) {
      createTable(store, {
        tableName: table.schema.tableName,
        hashKey: table.schema.hashKey,
        sortKey: table.schema.sortKey,
        gsis: table.schema.gsis?.map((g: any) => ({
          indexName: g.indexName,
          hashKey: g.hashKey,
          sortKey: g.sortKey,
          projection: g.projection?.type === 'INCLUDE'
            ? { INCLUDE: g.projection.nonKeyAttributes ?? [] }
            : (g.projection?.type ?? 'ALL'),
        })),
        lsis: table.schema.lsis?.map((l: any) => ({
          indexName: l.indexName,
          sortKey: l.sortKey,
          projection: l.projection?.type === 'INCLUDE'
            ? { INCLUDE: l.projection.nonKeyAttributes ?? [] }
            : (l.projection?.type ?? 'ALL'),
        })),
        ttlAttribute: table.schema.ttlAttribute,
      });
      for (const item of table.items) {
        putItem(store, { tableName: table.schema.tableName, item });
      }
    }
    return store;
  }

  /**
   * Cleanup snapshots older than retention period
   */
  private cleanupOldSnapshots(): void {
    const cutoffTime = Date.now() - this.retentionDays * 24 * 60 * 60 * 1000;
    const snapshots = this.listSnapshots();

    for (const snapshot of snapshots) {
      if (snapshot.timestamp < cutoffTime) {
        this.deleteSnapshot(snapshot.snapshotId);
      }
    }
  }
}
