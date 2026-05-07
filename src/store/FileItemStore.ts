/**
 * File-backed disk store for cold-tier items.
 *
 * Each table gets a directory, and items are stored as individual JSON files
 * keyed by a filesystem-safe encoding of the item key. This is intentionally
 * simple and works without RocksDB — when RocksDB becomes available (Stream B),
 * the disk tier can be swapped to use it via the same interface.
 *
 * Design choices:
 * - Individual files per item for simplicity and crash safety (atomic rename)
 * - Keys are hex-encoded to avoid filesystem path issues
 * - Synchronous I/O for consistency with the synchronous ItemStore interface
 *   (Node.js fs sync operations are fine for a cold path)
 */

import * as fs from 'fs';
import * as path from 'path';
import { Item } from '../types';

/**
 * Encode a key string to a filesystem-safe filename.
 * Uses hex encoding to avoid issues with special characters, path separators, etc.
 */
function keyToFilename(key: string): string {
  return Buffer.from(key, 'utf-8').toString('hex') + '.json';
}

/**
 * Decode a filename back to the original key string.
 */
function filenameToKey(filename: string): string {
  const hex = filename.replace(/\.json$/, '');
  return Buffer.from(hex, 'hex').toString('utf-8');
}

export interface FileItemStoreMetrics {
  reads: number;
  writes: number;
  deletes: number;
  itemCount: number;
}

export class FileItemStore {
  private baseDir: string;
  private _reads = 0;
  private _writes = 0;
  private _deletes = 0;

  constructor(baseDir: string) {
    this.baseDir = baseDir;
  }

  get metrics(): FileItemStoreMetrics {
    return {
      reads: this._reads,
      writes: this._writes,
      deletes: this._deletes,
      itemCount: this.countItems(),
    };
  }

  /**
   * Ensure the base directory and a table subdirectory exist.
   */
  ensureTableDir(tableName: string): void {
    const dir = this.tableDir(tableName);
    fs.mkdirSync(dir, { recursive: true });
  }

  /**
   * Write an item to disk for the given table and key.
   */
  put(tableName: string, key: string, item: Item): void {
    this.ensureTableDir(tableName);
    const filePath = this.itemPath(tableName, key);
    // Write to a temp file then rename for atomicity
    const tmpPath = filePath + '.tmp';
    fs.writeFileSync(tmpPath, JSON.stringify(item), 'utf-8');
    fs.renameSync(tmpPath, filePath);
    this._writes++;
  }

  /**
   * Read an item from disk. Returns undefined if not found.
   */
  get(tableName: string, key: string): Item | undefined {
    this._reads++;
    const filePath = this.itemPath(tableName, key);
    try {
      const data = fs.readFileSync(filePath, 'utf-8');
      return JSON.parse(data) as Item;
    } catch (err: any) {
      if (err.code === 'ENOENT') return undefined;
      throw err;
    }
  }

  /**
   * Check if an item exists on disk without reading its full content.
   */
  has(tableName: string, key: string): boolean {
    return fs.existsSync(this.itemPath(tableName, key));
  }

  /**
   * Delete an item from disk.
   */
  delete(tableName: string, key: string): boolean {
    this._deletes++;
    const filePath = this.itemPath(tableName, key);
    try {
      fs.unlinkSync(filePath);
      return true;
    } catch (err: any) {
      if (err.code === 'ENOENT') return false;
      throw err;
    }
  }

  /**
   * Remove all items for a given table.
   */
  deleteTable(tableName: string): void {
    const dir = this.tableDir(tableName);
    try {
      fs.rmSync(dir, { recursive: true, force: true });
    } catch (err: any) {
      if (err.code === 'ENOENT') return;
      throw err;
    }
  }

  /**
   * Scan all items in a table. Returns (key, item) pairs.
   * Used for scans — not performance-critical (cold data).
   */
  *scan(tableName: string): IterableIterator<{ key: string; item: Item }> {
    const dir = this.tableDir(tableName);
    let files: string[];
    try {
      files = fs.readdirSync(dir);
    } catch (err: any) {
      if (err.code === 'ENOENT') return;
      throw err;
    }
    for (const file of files) {
      if (!file.endsWith('.json') || file.endsWith('.tmp')) continue;
      const key = filenameToKey(file);
      try {
        const data = fs.readFileSync(path.join(dir, file), 'utf-8');
        yield { key, item: JSON.parse(data) as Item };
      } catch {
        // Skip corrupted or concurrently deleted files
      }
    }
  }

  /**
   * Count the total number of items on disk across all tables.
   */
  countItems(): number {
    let count = 0;
    try {
      const tables = fs.readdirSync(this.baseDir);
      for (const table of tables) {
        const dir = path.join(this.baseDir, table);
        try {
          const stat = fs.statSync(dir);
          if (!stat.isDirectory()) continue;
          const files = fs.readdirSync(dir);
          count += files.filter(f => f.endsWith('.json') && !f.endsWith('.tmp')).length;
        } catch {
          // Skip inaccessible dirs
        }
      }
    } catch {
      // Base dir doesn't exist yet
    }
    return count;
  }

  /**
   * Count items for a specific table on disk.
   */
  countTableItems(tableName: string): number {
    const dir = this.tableDir(tableName);
    try {
      const files = fs.readdirSync(dir);
      return files.filter(f => f.endsWith('.json') && !f.endsWith('.tmp')).length;
    } catch {
      return 0;
    }
  }

  /**
   * List all table names that have directories on disk.
   */
  listTables(): string[] {
    try {
      const entries = fs.readdirSync(this.baseDir, { withFileTypes: true });
      return entries.filter(e => e.isDirectory()).map(e => e.name);
    } catch {
      return [];
    }
  }

  // ─── Private helpers ───────────────────────────────────────────────────

  private tableDir(tableName: string): string {
    // Sanitize table name for filesystem safety
    const safe = tableName.replace(/[^a-zA-Z0-9_-]/g, '_');
    return path.join(this.baseDir, safe);
  }

  private itemPath(tableName: string, key: string): string {
    return path.join(this.tableDir(tableName), keyToFilename(key));
  }
}
