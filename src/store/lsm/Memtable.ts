/**
 * Memtable — sorted in-memory write buffer for the LSM tree.
 *
 * All writes go to the memtable first. When the memtable exceeds its
 * configured size threshold, it is frozen (becomes immutable) and flushed
 * to an SSTable on disk.
 *
 * Internally uses a sorted array + Map for O(log n) insertions and
 * O(log n + k) range scans. This mirrors distributed-core's MemoryKVStore
 * internals but without the Promise wrapper (memtable ops are always sync).
 *
 * Tombstones (value = null) are stored to support deletes in the LSM.
 */

export interface MemtableEntry {
  readonly key: string;
  /** null represents a tombstone (deletion marker). */
  readonly value: Buffer | null;
  /** Sequence number for ordering concurrent writes to the same key. */
  readonly seq: number;
}

export interface MemtableOptions {
  /** Maximum size in bytes before flush is triggered. Default 4MB. */
  maxSizeBytes?: number;
}

export class Memtable {
  private map = new Map<string, MemtableEntry>();
  private sortedKeys: string[] = [];
  private _sizeBytes = 0;
  private _frozen = false;
  private readonly maxSizeBytes: number;

  constructor(opts?: MemtableOptions) {
    this.maxSizeBytes = opts?.maxSizeBytes ?? 4 * 1024 * 1024; // 4MB default
  }

  /**
   * Current approximate size in bytes (keys + values).
   */
  get sizeBytes(): number {
    return this._sizeBytes;
  }

  /**
   * Number of entries (including tombstones).
   */
  get count(): number {
    return this.map.size;
  }

  /**
   * Whether the memtable has hit its size threshold and should be flushed.
   */
  get shouldFlush(): boolean {
    return this._sizeBytes >= this.maxSizeBytes;
  }

  /**
   * Whether this memtable is frozen (immutable, pending flush).
   */
  get frozen(): boolean {
    return this._frozen;
  }

  /**
   * Freeze the memtable. No further writes allowed.
   */
  freeze(): void {
    this._frozen = true;
  }

  /**
   * Put a key-value pair. Returns the old entry if the key existed.
   * Throws if the memtable is frozen.
   */
  put(key: string, value: Buffer | null, seq: number): MemtableEntry | undefined {
    if (this._frozen) {
      throw new Error('Cannot write to a frozen memtable');
    }

    const old = this.map.get(key);

    if (old) {
      // Update existing: adjust size
      const oldSize = key.length + (old.value ? old.value.length : 0);
      const newSize = key.length + (value ? value.length : 0);
      this._sizeBytes += (newSize - oldSize);
      this.map.set(key, { key, value, seq });
    } else {
      // New entry: insert into sorted position
      const idx = this.lowerBound(key);
      this.sortedKeys.splice(idx, 0, key);
      this._sizeBytes += key.length + (value ? value.length : 0);
      this.map.set(key, { key, value, seq });
    }

    return old;
  }

  /**
   * Get the entry for a key. Returns undefined if absent.
   * Returns tombstone entries (value = null) — caller decides how to handle.
   */
  get(key: string): MemtableEntry | undefined {
    return this.map.get(key);
  }

  /**
   * Iterate all entries in sorted key order.
   */
  *entries(): IterableIterator<MemtableEntry> {
    for (const key of this.sortedKeys) {
      yield this.map.get(key)!;
    }
  }

  /**
   * Range scan: yields entries where lo <= key < hi (or as specified by options).
   */
  *scan(opts: {
    lo?: string | null;
    hi?: string | null;
    loInclusive?: boolean;
    hiInclusive?: boolean;
  }): IterableIterator<MemtableEntry> {
    const { lo, hi, loInclusive = true, hiInclusive = false } = opts;

    let startIdx = 0;
    if (lo != null) {
      startIdx = loInclusive ? this.lowerBound(lo) : this.upperBound(lo);
    }

    for (let i = startIdx; i < this.sortedKeys.length; i++) {
      const k = this.sortedKeys[i];
      if (hi != null) {
        if (hiInclusive ? k > hi : k >= hi) break;
      }
      yield this.map.get(k)!;
    }
  }

  /**
   * Reverse range scan: yields entries in descending key order.
   */
  *scanReverse(opts: {
    lo?: string | null;
    hi?: string | null;
    loInclusive?: boolean;
    hiInclusive?: boolean;
  }): IterableIterator<MemtableEntry> {
    const { lo, hi, loInclusive = true, hiInclusive = false } = opts;

    let endIdx = this.sortedKeys.length - 1;
    if (hi != null) {
      endIdx = hiInclusive ? this.upperBound(hi) - 1 : this.lowerBound(hi) - 1;
    }

    for (let i = endIdx; i >= 0; i--) {
      const k = this.sortedKeys[i];
      if (lo != null) {
        if (loInclusive ? k < lo : k <= lo) break;
      }
      yield this.map.get(k)!;
    }
  }

  /**
   * Get the first key (for SSTable key range).
   */
  get firstKey(): string | undefined {
    return this.sortedKeys[0];
  }

  /**
   * Get the last key (for SSTable key range).
   */
  get lastKey(): string | undefined {
    return this.sortedKeys[this.sortedKeys.length - 1];
  }

  // ─── Binary search helpers ────────────────────────────────────────────

  /** First index where sortedKeys[i] >= target. */
  private lowerBound(target: string): number {
    let lo = 0;
    let hi = this.sortedKeys.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.sortedKeys[mid] < target) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  /** First index where sortedKeys[i] > target. */
  private upperBound(target: string): number {
    let lo = 0;
    let hi = this.sortedKeys.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.sortedKeys[mid] <= target) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }
}
