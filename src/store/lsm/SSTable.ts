/**
 * SSTable (Sorted String Table) — on-disk sorted key-value file format.
 *
 * File format (all lengths are little-endian u32 unless noted):
 *
 *   ┌────────────────────────────────────────────────────┐
 *   │ Data Block                                         │
 *   │   For each entry:                                  │
 *   │     [keyLen: u16] [key: utf8] [valueLen: u32]      │
 *   │     [value: bytes | TOMBSTONE if len=0xFFFFFFFF]   │
 *   ├────────────────────────────────────────────────────┤
 *   │ Index Block                                        │
 *   │   [entryCount: u32]                                │
 *   │   For each index entry (every indexInterval-th):   │
 *   │     [keyLen: u16] [key: utf8] [offset: u32]        │
 *   ├────────────────────────────────────────────────────┤
 *   │ Bloom Filter Block                                 │
 *   │   [bloomLen: u32] [bloom: bytes]                   │
 *   ├────────────────────────────────────────────────────┤
 *   │ Fixed Footer (16 bytes)                            │
 *   │   [indexBlockOffset: u32]                          │
 *   │   [bloomBlockOffset: u32]                          │
 *   │   [entryCount: u32]                                │
 *   │   [magic: u32 = 0x53535401]                        │
 *   └────────────────────────────────────────────────────┘
 *
 * The file is written atomically via distributed-core's `atomicWriteFile`.
 * Index entries are spaced every `indexInterval` data entries for binary
 * search on reads.
 *
 * Tombstones are stored with valueLen = 0xFFFFFFFF (sentinel) to allow
 * compaction to propagate deletes through levels.
 */

import * as fs from 'fs';
import * as path from 'path';
import { BloomFilter } from './BloomFilter';
import { MemtableEntry } from './Memtable';

const MAGIC = 0x53535401;
const TOMBSTONE_SENTINEL = 0xFFFFFFFF;

export interface SSTableMeta {
  readonly id: string;
  readonly level: number;
  readonly path: string;
  readonly entryCount: number;
  readonly sizeBytes: number;
  readonly minKey: string;
  readonly maxKey: string;
  readonly createdAtMs: number;
  /** Number of tombstone entries in this SSTable. */
  readonly tombstoneCount: number;
}

export interface SSTableEntry {
  readonly key: string;
  /** null = tombstone. */
  readonly value: Buffer | null;
}

interface IndexEntry {
  key: string;
  offset: number;
}

export interface SSTableWriterOptions {
  /** Interval between index entries. Default 16. */
  indexInterval?: number;
  /** Bloom filter false positive rate. Default 0.01. */
  bloomFPR?: number;
}

// ─── Writer ─────────────────────────────────────────────────────────────────

/**
 * Write a sorted sequence of entries to a new SSTable file.
 * Uses write-temp-then-rename for atomicity.
 */
export async function writeSSTable(
  filePath: string,
  entries: Iterable<MemtableEntry>,
  opts?: SSTableWriterOptions,
): Promise<SSTableMeta> {
  const indexInterval = opts?.indexInterval ?? 16;
  const bloomFPR = opts?.bloomFPR ?? 0.01;

  // Collect entries to determine counts for bloom filter sizing
  const entryList: MemtableEntry[] = [];
  for (const e of entries) {
    entryList.push(e);
  }

  if (entryList.length === 0) {
    throw new Error('Cannot write an empty SSTable');
  }

  const bloom = BloomFilter.create({
    expectedItems: entryList.length,
    falsePositiveRate: bloomFPR,
  });

  const indexEntries: IndexEntry[] = [];
  const dataChunks: Buffer[] = [];
  let offset = 0;
  let tombstoneCount = 0;
  let minKey = entryList[0].key;
  let maxKey = entryList[entryList.length - 1].key;

  for (let i = 0; i < entryList.length; i++) {
    const entry = entryList[i];
    bloom.add(entry.key);

    if (entry.value === null) tombstoneCount++;

    // Record index entry every indexInterval entries
    if (i % indexInterval === 0) {
      indexEntries.push({ key: entry.key, offset });
    }

    // Write data entry
    const keyBuf = Buffer.from(entry.key, 'utf-8');
    const keyLen = keyBuf.length;

    // Header: keyLen (u16) + key + valueLen (u32) + value
    const headerBuf = Buffer.alloc(2 + keyLen + 4);
    headerBuf.writeUInt16LE(keyLen, 0);
    keyBuf.copy(headerBuf, 2);

    if (entry.value === null) {
      headerBuf.writeUInt32LE(TOMBSTONE_SENTINEL, 2 + keyLen);
      dataChunks.push(headerBuf);
      offset += headerBuf.length;
    } else {
      headerBuf.writeUInt32LE(entry.value.length, 2 + keyLen);
      dataChunks.push(headerBuf);
      dataChunks.push(entry.value);
      offset += headerBuf.length + entry.value.length;
    }
  }

  const dataBlockEnd = offset;

  // ─── Index Block ──────────────────────────────────────────────────────
  const indexChunks: Buffer[] = [];
  // Entry count header
  const indexHeader = Buffer.alloc(4);
  indexHeader.writeUInt32LE(indexEntries.length, 0);
  indexChunks.push(indexHeader);

  for (const ie of indexEntries) {
    const keyBuf = Buffer.from(ie.key, 'utf-8');
    const entryBuf = Buffer.alloc(2 + keyBuf.length + 4);
    entryBuf.writeUInt16LE(keyBuf.length, 0);
    keyBuf.copy(entryBuf, 2);
    entryBuf.writeUInt32LE(ie.offset, 2 + keyBuf.length);
    indexChunks.push(entryBuf);
  }

  const indexBlock = Buffer.concat(indexChunks);
  const bloomBlockOffset = dataBlockEnd + indexBlock.length;

  // ─── Bloom Filter Block ───────────────────────────────────────────────
  const bloomData = bloom.serialize();
  const bloomHeader = Buffer.alloc(4);
  bloomHeader.writeUInt32LE(bloomData.length, 0);
  const bloomBlock = Buffer.concat([bloomHeader, bloomData]);

  // ─── Footer (fixed 16 bytes) ────────────────────────────────────────────
  const footer = Buffer.alloc(16);
  footer.writeUInt32LE(dataBlockEnd, 0);          // indexBlockOffset
  footer.writeUInt32LE(bloomBlockOffset, 4);       // bloomBlockOffset
  footer.writeUInt32LE(entryList.length, 8);       // entryCount
  footer.writeUInt32LE(MAGIC, 12);                 // magic

  // Write atomically: write to .tmp then rename
  const tmpPath = filePath + '.tmp';
  const fullData = Buffer.concat([
    ...dataChunks,
    indexBlock,
    bloomBlock,
    footer,
  ]);

  const dir = path.dirname(filePath);
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(tmpPath, fullData);
  fs.renameSync(tmpPath, filePath);

  const id = path.basename(filePath, '.sst');

  return {
    id,
    level: 0, // Caller sets correct level
    path: filePath,
    entryCount: entryList.length,
    sizeBytes: fullData.length,
    minKey,
    maxKey,
    createdAtMs: Date.now(),
    tombstoneCount,
  };
}

// ─── Reader ─────────────────────────────────────────────────────────────────

/**
 * SSTable reader. Loads index + bloom filter on open; data blocks are read
 * on-demand for point queries and sequential scans.
 */
export class SSTableReader {
  readonly meta: SSTableMeta;
  private filePath: string;
  private bloom: BloomFilter | null = null;
  private index: IndexEntry[] = [];
  private indexBlockOffset = 0;
  private dataSize = 0;

  constructor(meta: SSTableMeta) {
    this.meta = meta;
    this.filePath = meta.path;
  }

  /**
   * Load the index and bloom filter into memory (called once at open).
   */
  open(): void {
    const fd = fs.openSync(this.filePath, 'r');
    try {
      const stat = fs.fstatSync(fd);
      const fileSize = stat.size;

      // Read full file (typical SSTable < 64MB; for larger files this could be
      // optimized to read only trailer + index + bloom)
      const fullBuf = Buffer.alloc(fileSize);
      fs.readSync(fd, fullBuf, 0, fileSize, 0);

      // Fixed 16-byte trailer at end:
      //   [indexBlockOffset:4][bloomBlockOffset:4][entryCount:4][magic:4]
      const trailerStart = fileSize - 16;
      const magic = fullBuf.readUInt32LE(trailerStart + 12);
      if (magic !== MAGIC) {
        throw new Error(`Invalid SSTable magic: 0x${magic.toString(16)} (expected 0x${MAGIC.toString(16)})`);
      }

      this.indexBlockOffset = fullBuf.readUInt32LE(trailerStart);
      const bloomBlockOff = fullBuf.readUInt32LE(trailerStart + 4);
      this.dataSize = this.indexBlockOffset;

      // Parse bloom filter: [bloomLen:4][bloomData]
      const bloomLen = fullBuf.readUInt32LE(bloomBlockOff);
      const bloomData = fullBuf.slice(bloomBlockOff + 4, bloomBlockOff + 4 + bloomLen);
      this.bloom = BloomFilter.deserialize(bloomData);

      // Parse index block: [entryCount:4] then [keyLen:2][key][offset:4] per entry
      let iPos = this.indexBlockOffset;
      const indexCount = fullBuf.readUInt32LE(iPos); iPos += 4;
      this.index = [];
      for (let i = 0; i < indexCount; i++) {
        const keyLen = fullBuf.readUInt16LE(iPos); iPos += 2;
        const key = fullBuf.slice(iPos, iPos + keyLen).toString('utf-8'); iPos += keyLen;
        const entryOffset = fullBuf.readUInt32LE(iPos); iPos += 4;
        this.index.push({ key, offset: entryOffset });
      }
    } finally {
      fs.closeSync(fd);
    }
  }

  /**
   * Point lookup. Returns the value for the key, or undefined if absent.
   * Returns null for tombstones.
   */
  get(key: string): Buffer | null | undefined {
    // Bloom filter check
    if (this.bloom && !this.bloom.mightContain(key)) {
      return undefined;
    }

    // Binary search index to find the block containing this key
    const blockOffset = this.findBlockOffset(key);
    if (blockOffset === -1) return undefined;

    // Scan the data block from blockOffset looking for the key
    const buf = this.readDataBlock(blockOffset);
    let pos = 0;

    while (pos < buf.length) {
      const keyLen = buf.readUInt16LE(pos); pos += 2;
      const entryKey = buf.slice(pos, pos + keyLen).toString('utf-8'); pos += keyLen;
      const valueLen = buf.readUInt32LE(pos); pos += 4;

      if (entryKey === key) {
        if (valueLen === TOMBSTONE_SENTINEL) return null;
        return buf.slice(pos, pos + valueLen);
      }

      if (entryKey > key) return undefined; // Past it in sorted order

      if (valueLen !== TOMBSTONE_SENTINEL) {
        pos += valueLen;
      }
    }

    return undefined;
  }

  /**
   * Scan all entries in key order. Yields (key, value|null) pairs.
   */
  *scan(opts?: {
    lo?: string | null;
    hi?: string | null;
    loInclusive?: boolean;
    hiInclusive?: boolean;
  }): IterableIterator<SSTableEntry> {
    const { lo, hi, loInclusive = true, hiInclusive = false } = opts ?? {};

    // Quick range check using meta
    if (lo != null && (loInclusive ? lo > this.meta.maxKey : lo >= this.meta.maxKey)) return;
    if (hi != null && (hiInclusive ? hi < this.meta.minKey : hi <= this.meta.minKey)) return;

    const buf = this.readDataBlock(0, this.dataSize);
    let pos = 0;

    while (pos < buf.length) {
      const keyLen = buf.readUInt16LE(pos); pos += 2;
      const key = buf.slice(pos, pos + keyLen).toString('utf-8'); pos += keyLen;
      const valueLen = buf.readUInt32LE(pos); pos += 4;

      let value: Buffer | null;
      if (valueLen === TOMBSTONE_SENTINEL) {
        value = null;
      } else {
        value = buf.slice(pos, pos + valueLen);
        pos += valueLen;
      }

      // Apply bounds
      if (lo != null) {
        if (loInclusive ? key < lo : key <= lo) continue;
      }
      if (hi != null) {
        if (hiInclusive ? key > hi : key >= hi) break;
      }

      yield { key, value };
    }
  }

  /**
   * Reverse scan all entries in descending key order.
   */
  *scanReverse(opts?: {
    lo?: string | null;
    hi?: string | null;
    loInclusive?: boolean;
    hiInclusive?: boolean;
  }): IterableIterator<SSTableEntry> {
    // For reverse scan, materialize then reverse (acceptable for SSTable sizes)
    const entries: SSTableEntry[] = [];
    for (const e of this.scan(opts)) {
      entries.push(e);
    }
    for (let i = entries.length - 1; i >= 0; i--) {
      yield entries[i];
    }
  }

  /**
   * Check if this SSTable's key range overlaps with [lo, hi].
   */
  overlapsRange(lo: string | null, hi: string | null): boolean {
    if (lo != null && lo > this.meta.maxKey) return false;
    if (hi != null && hi < this.meta.minKey) return false;
    return true;
  }

  // ─── Private helpers ──────────────────────────────────────────────────

  /**
   * Binary search the index to find the offset of the block that might contain `key`.
   */
  private findBlockOffset(key: string): number {
    if (this.index.length === 0) return 0;

    // Find the last index entry with key <= target
    let lo = 0;
    let hi = this.index.length - 1;
    let result = -1;

    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (this.index[mid].key <= key) {
        result = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }

    return result >= 0 ? this.index[result].offset : 0;
  }

  /**
   * Read a portion of the data block.
   */
  private readDataBlock(startOffset: number, endOffset?: number): Buffer {
    const end = endOffset ?? this.dataSize;
    const length = end - startOffset;
    if (length <= 0) return Buffer.alloc(0);

    const fd = fs.openSync(this.filePath, 'r');
    try {
      const buf = Buffer.alloc(length);
      fs.readSync(fd, buf, 0, length, startOffset);
      return buf;
    } finally {
      fs.closeSync(fd);
    }
  }
}

/**
 * Open an SSTable from disk (cold open, no prior meta).
 * Reads the footer to reconstruct metadata.
 */
export function openSSTable(filePath: string, level: number): SSTableReader {
  const stat = fs.statSync(filePath);
  const fileSize = stat.size;

  // Read the fixed 16-byte trailer
  const fd = fs.openSync(filePath, 'r');
  try {
    const trailer = Buffer.alloc(16);
    fs.readSync(fd, trailer, 0, 16, fileSize - 16);

    const indexBlockOffset = trailer.readUInt32LE(0);
    const bloomBlockOffset = trailer.readUInt32LE(4);
    const entryCount = trailer.readUInt32LE(8);
    const magic = trailer.readUInt32LE(12);

    if (magic !== MAGIC) {
      throw new Error(`Invalid SSTable magic at ${filePath}`);
    }

    // Read index block to find min/max keys
    const indexHeader = Buffer.alloc(4);
    fs.readSync(fd, indexHeader, 0, 4, indexBlockOffset);
    const indexCount = indexHeader.readUInt32LE(0);

    // Read first key from index for minKey approximation
    // For exact min/max, scan the data block start and end
    // Read first entry key
    const firstEntryBuf = Buffer.alloc(256);
    fs.readSync(fd, firstEntryBuf, 0, Math.min(256, indexBlockOffset), 0);
    const firstKeyLen = firstEntryBuf.readUInt16LE(0);
    const minKey = firstEntryBuf.slice(2, 2 + firstKeyLen).toString('utf-8');

    // Read last entry - scan from the end of data block backwards
    // This is expensive; for now, read the last index entry as an approximation
    // and scan forward from there
    let maxKey = minKey;
    if (indexCount > 0) {
      // Parse all index entries to find the last one, then scan from there
      const fullIndexBuf = Buffer.alloc(bloomBlockOffset - indexBlockOffset);
      fs.readSync(fd, fullIndexBuf, 0, fullIndexBuf.length, indexBlockOffset);
      let iPos = 4; // skip count
      let lastIndexKey = '';
      let lastIndexOffset = 0;
      for (let i = 0; i < indexCount; i++) {
        const kLen = fullIndexBuf.readUInt16LE(iPos); iPos += 2;
        lastIndexKey = fullIndexBuf.slice(iPos, iPos + kLen).toString('utf-8'); iPos += kLen;
        lastIndexOffset = fullIndexBuf.readUInt32LE(iPos); iPos += 4;
      }

      // Scan from lastIndexOffset to find the actual last key
      const remaining = indexBlockOffset - lastIndexOffset;
      const tailBuf = Buffer.alloc(remaining);
      fs.readSync(fd, tailBuf, 0, remaining, lastIndexOffset);
      let pos = 0;
      while (pos < tailBuf.length) {
        if (pos + 2 > tailBuf.length) break;
        const kLen = tailBuf.readUInt16LE(pos); pos += 2;
        if (pos + kLen > tailBuf.length) break;
        const k = tailBuf.slice(pos, pos + kLen).toString('utf-8'); pos += kLen;
        if (pos + 4 > tailBuf.length) break;
        const vLen = tailBuf.readUInt32LE(pos); pos += 4;
        maxKey = k;
        if (vLen !== TOMBSTONE_SENTINEL) {
          pos += vLen;
        }
      }
    }

    // Count tombstones (optional, set to 0 for cold open — will be corrected on full scan)
    const meta: SSTableMeta = {
      id: path.basename(filePath, '.sst'),
      level,
      path: filePath,
      entryCount,
      sizeBytes: fileSize,
      minKey,
      maxKey,
      createdAtMs: stat.mtimeMs,
      tombstoneCount: 0, // Will be populated on compaction
    };

    const reader = new SSTableReader(meta);
    reader.open();
    return reader;
  } finally {
    fs.closeSync(fd);
  }
}
