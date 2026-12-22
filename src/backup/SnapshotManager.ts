import fs from 'fs';
import path from 'path';
import zlib from 'zlib';
import type { EncryptionProvider } from 'distributed-core';
import { ItemStore } from '../store/ItemStore';
import { createTable } from '../operations/create-table';
import { putItem } from '../operations/put-item';
import { withLegacyNumbers } from '../expressions/decimal';

// Gzip magic bytes: 0x1f 0x8b
const GZIP_MAGIC = Buffer.from([0x1f, 0x8b]);

/** Returns true if `buf` begins with the gzip magic header. */
function isGzipped(buf: Buffer): boolean {
  return buf.length >= 2 && buf[0] === GZIP_MAGIC[0] && buf[1] === GZIP_MAGIC[1];
}

/**
 * Write `data` to `finalPath` atomically (tmp → fsync → rename).
 * Accepts either a string or a pre-encoded Buffer so the gzip path
 * can pass bytes directly without a round-trip through utf8.
 */
function atomicWriteSync(finalPath: string, data: string | Buffer): void {
  const tmpPath = `${finalPath}.tmp.${process.pid}.${Date.now()}`;
  let fd: number | undefined;
  try {
    fd = fs.openSync(tmpPath, 'w');
    if (typeof data === 'string') {
      fs.writeSync(fd, data, 0, 'utf8');
    } else {
      // Write raw bytes — used for gzip-compressed snapshots.
      fs.writeSync(fd, data);
    }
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
  private encryptionProvider: EncryptionProvider | null;

  constructor(options: BackupOptions, encryptionProvider: EncryptionProvider | null = null) {
    this.backupDir = options.backupDir;
    this.retentionDays = options.retentionDays || 35;
    this.encryptionProvider = encryptionProvider;

    // Create backup directory if it doesn't exist
    if (!fs.existsSync(this.backupDir)) {
      fs.mkdirSync(this.backupDir, { recursive: true });
    }
  }

  /**
   * Create a full snapshot of the store.
   *
   * Default: writes `<id>.json.gz` (gzip-compressed JSON) so large snapshots
   * transfer ~10x faster during cross-leader replication.
   * Set SNAPSHOT_COMPRESSION_DISABLED=1 to write uncompressed `<id>.json`
   * instead (useful for debugging raw snapshot content).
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

    const compressionDisabled = process.env['SNAPSHOT_COMPRESSION_DISABLED'] === '1';

    let snapshotPath: string;
    let onDiskBytes: number;

    if (compressionDisabled) {
      // Uncompressed path — write raw JSON (or encrypted JSON) for debugging.
      snapshotPath = path.join(this.backupDir, `${snapshotId}.json`);
      let bytes: Buffer = Buffer.from(serialized, 'utf8');
      if (this.encryptionProvider) {
        const aad = Buffer.from(`snapshot:${snapshotId}`, 'utf8');
        bytes = this.encryptionProvider.encrypt(bytes, aad);
      }
      atomicWriteSync(snapshotPath, bytes);
      onDiskBytes = bytes.length;
    } else {
      // Compressed path — gzip then optionally encrypt, then write atomically.
      // Order: JSON → gzip → [encrypt] → disk.
      // Read order (restoreSnapshot): disk → [decrypt] → gunzip → JSON.parse.
      snapshotPath = path.join(this.backupDir, `${snapshotId}.json.gz`);
      let bytes: Buffer = zlib.gzipSync(Buffer.from(serialized, 'utf8'));
      if (this.encryptionProvider) {
        const aad = Buffer.from(`snapshot:${snapshotId}`, 'utf8');
        bytes = this.encryptionProvider.encrypt(bytes, aad);
      }
      atomicWriteSync(snapshotPath, bytes);
      onDiskBytes = bytes.length;
    }

    // sizeBytes reflects the on-disk (compressed) footprint so DescribeBackup
    // reports an accurate transfer/storage cost rather than the inflated
    // in-memory JSON size.
    const metadata: SnapshotMetadata = {
      snapshotId,
      timestamp,
      tableNames,
      totalItems,
      sizeBytes: onDiskBytes,
    };

    const metadataPath = path.join(this.backupDir, `${snapshotId}.meta.json`);
    atomicWriteSync(metadataPath, JSON.stringify(metadata, null, 2));

    // Cleanup old snapshots
    this.cleanupOldSnapshots();

    return metadata;
  }

  /**
   * Returns true if a snapshot file exists locally on this node's disk.
   * Checks `.json.gz` first (preferred/compressed), then `.json` (legacy).
   */
  snapshotExists(snapshotId: string): boolean {
    return (
      fs.existsSync(path.join(this.backupDir, `${snapshotId}.json.gz`)) ||
      fs.existsSync(path.join(this.backupDir, `${snapshotId}.json`))
    );
  }

  /**
   * Read the raw bytes of a snapshot file. Used by the snapshot-replication
   * endpoint to stream the payload to peers.
   *
   * Prefers `.json.gz` over `.json` so compressed snapshots are shipped as-is
   * (no re-compression in the hot replication path). The receiver calls
   * `writeSnapshotBytes` which auto-detects the format from the gzip magic
   * bytes and chooses the correct extension.
   *
   * Throws if the snapshot does not exist.
   */
  readSnapshotBytes(snapshotId: string): Buffer {
    const gzPath = path.join(this.backupDir, `${snapshotId}.json.gz`);
    if (fs.existsSync(gzPath)) return fs.readFileSync(gzPath);

    const jsonPath = path.join(this.backupDir, `${snapshotId}.json`);
    if (fs.existsSync(jsonPath)) return fs.readFileSync(jsonPath);

    throw new Error(`Snapshot not found: ${snapshotId}`);
  }

  /**
   * Write snapshot bytes received from the leader to disk. Idempotent when a
   * file for the same snapshotId already exists. The checksum is the caller's
   * responsibility — this method just does the write.
   *
   * Auto-detects the format from the gzip magic bytes (`1f 8b`) so a receiver
   * always writes to the correct extension regardless of which format the
   * sender used. This survives format drift in mixed-version clusters.
   *
   * Uses the same atomic-write path as createSnapshot so a crash mid-write
   * can't leave a partial file.
   */
  writeSnapshotBytes(snapshotId: string, bytes: Buffer): void {
    // Auto-detect format from magic bytes; the sender may be on any version.
    const compressed = isGzipped(bytes);
    const finalPath = path.join(
      this.backupDir,
      compressed ? `${snapshotId}.json.gz` : `${snapshotId}.json`,
    );

    // Idempotent: if the file already exists we leave it untouched.
    // The caller already verified the checksum matches so re-writing would
    // be a no-op at best and a race at worst.
    if (fs.existsSync(finalPath)) return;

    atomicWriteSync(finalPath, bytes);
  }

  /**
   * Restore store from a snapshot.
   *
   * Read order: disk → [decrypt] → maybe-gunzip → JSON.parse
   *
   * Reads `.json.gz` first (preferred), then falls back to `.json` so that
   * legacy uncompressed snapshots written by older versions keep working
   * without any migration step.
   *
   * When encryption is enabled the on-disk bytes are opaque (the encrypted
   * envelope wraps the gzip), so gzip detection must happen AFTER decryption.
   * This also handles replication: `writeSnapshotBytes` uses magic-byte
   * detection which fails for encrypted bytes (no gzip magic in the envelope),
   * so an encrypted+gzip file may arrive stored under `.json`. After decrypt
   * we probe the actual bytes for gzip regardless of extension.
   */
  restoreSnapshot(snapshotId: string): SnapshotData {
    const aad = this.encryptionProvider
      ? Buffer.from(`snapshot:${snapshotId}`, 'utf8')
      : undefined;

    const gzPath = path.join(this.backupDir, `${snapshotId}.json.gz`);
    const jsonPath = path.join(this.backupDir, `${snapshotId}.json`);

    let bytes: Buffer;
    if (fs.existsSync(gzPath)) {
      bytes = fs.readFileSync(gzPath);
    } else if (fs.existsSync(jsonPath)) {
      bytes = fs.readFileSync(jsonPath);
    } else {
      throw new Error(`Snapshot not found: ${snapshotId}`);
    }

    // Decrypt first (throws on auth failure, wrong key, or tampered bytes).
    if (this.encryptionProvider) {
      bytes = this.encryptionProvider.decrypt(bytes, aad);
    }

    // Probe for gzip AFTER decryption: encrypted files look opaque until
    // decrypted, and encrypted+gzip bytes may be stored under .json when
    // received via writeSnapshotBytes (which infers extension from magic bytes).
    if (isGzipped(bytes)) {
      const decompressed = zlib.gunzipSync(bytes);
      return JSON.parse(decompressed.toString('utf8')) as SnapshotData;
    }

    return JSON.parse(bytes.toString('utf8')) as SnapshotData;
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
   * Delete a snapshot (both compressed and uncompressed variants, if present).
   */
  deleteSnapshot(snapshotId: string): void {
    for (const ext of ['.json.gz', '.json']) {
      const p = path.join(this.backupDir, `${snapshotId}${ext}`);
      if (fs.existsSync(p)) fs.unlinkSync(p);
    }
    const metadataPath = path.join(this.backupDir, `${snapshotId}.meta.json`);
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
        // Keep every item under the key spelling it was saved with.
        withLegacyNumbers(true, () => putItem(store, { tableName: table.schema.tableName, item }));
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
