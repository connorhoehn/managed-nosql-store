/**
 * Pure-TypeScript Bloom filter for fast negative lookups on SSTables.
 *
 * Uses FNV-1a as the base hash with double-hashing (Kirsch-Mitzenmacker)
 * to derive k independent hash functions from two base hashes. This gives
 * near-optimal false-positive rates without needing k independent hash
 * functions.
 *
 * Serialization: the filter is stored as a header (bitCount: u32, hashCount: u8)
 * followed by the raw bit array as a Buffer. This format is deterministic and
 * can be embedded in SSTable index blocks.
 */

// ─── FNV-1a hash (32-bit) ──────────────────────────────────────────────────

const FNV_OFFSET_32 = 0x811c9dc5;
const FNV_PRIME_32 = 0x01000193;

function fnv1a32(data: Buffer): number {
  let hash = FNV_OFFSET_32;
  for (let i = 0; i < data.length; i++) {
    hash ^= data[i];
    hash = Math.imul(hash, FNV_PRIME_32) >>> 0;
  }
  return hash;
}

/**
 * Second hash function: FNV-1a seeded differently (xor with 0x5bd1e995).
 */
function fnv1a32_b(data: Buffer): number {
  let hash = (FNV_OFFSET_32 ^ 0x5bd1e995) >>> 0;
  for (let i = 0; i < data.length; i++) {
    hash ^= data[i];
    hash = Math.imul(hash, FNV_PRIME_32) >>> 0;
  }
  return hash;
}

// ─── BloomFilter ────────────────────────────────────────────────────────────

export interface BloomFilterOptions {
  /** Expected number of items. Used to calculate optimal bit count. */
  expectedItems: number;
  /** Desired false positive rate (e.g., 0.01 for 1%). Default 0.01. */
  falsePositiveRate?: number;
}

export class BloomFilter {
  private bits: Uint8Array;
  private readonly bitCount: number;
  private readonly hashCount: number;

  private constructor(bitCount: number, hashCount: number, bits?: Uint8Array) {
    this.bitCount = bitCount;
    this.hashCount = hashCount;
    this.bits = bits ?? new Uint8Array(Math.ceil(bitCount / 8));
  }

  /**
   * Create a new bloom filter sized for the expected number of items.
   */
  static create(opts: BloomFilterOptions): BloomFilter {
    const fpr = opts.falsePositiveRate ?? 0.01;
    const n = Math.max(opts.expectedItems, 1);

    // Optimal bit count: m = -n * ln(p) / (ln(2))^2
    const m = Math.ceil(-n * Math.log(fpr) / (Math.LN2 * Math.LN2));
    // Optimal hash count: k = (m / n) * ln(2)
    const k = Math.max(1, Math.round((m / n) * Math.LN2));

    return new BloomFilter(m, k);
  }

  /**
   * Add a key to the filter.
   */
  add(key: string): void {
    const buf = Buffer.from(key, 'utf-8');
    const h1 = fnv1a32(buf);
    const h2 = fnv1a32_b(buf);

    for (let i = 0; i < this.hashCount; i++) {
      const combinedHash = ((h1 + Math.imul(i, h2)) >>> 0) % this.bitCount;
      this.bits[combinedHash >>> 3] |= (1 << (combinedHash & 7));
    }
  }

  /**
   * Test if a key MIGHT be in the set.
   * Returns false => definitely NOT in the set.
   * Returns true => POSSIBLY in the set (subject to false positive rate).
   */
  mightContain(key: string): boolean {
    const buf = Buffer.from(key, 'utf-8');
    const h1 = fnv1a32(buf);
    const h2 = fnv1a32_b(buf);

    for (let i = 0; i < this.hashCount; i++) {
      const combinedHash = ((h1 + Math.imul(i, h2)) >>> 0) % this.bitCount;
      if ((this.bits[combinedHash >>> 3] & (1 << (combinedHash & 7))) === 0) {
        return false;
      }
    }
    return true;
  }

  /**
   * Serialize to Buffer for on-disk storage.
   * Format: [bitCount: 4 bytes LE] [hashCount: 1 byte] [bits: N bytes]
   */
  serialize(): Buffer {
    const header = Buffer.alloc(5);
    header.writeUInt32LE(this.bitCount, 0);
    header.writeUInt8(this.hashCount, 4);
    return Buffer.concat([header, Buffer.from(this.bits)]);
  }

  /**
   * Deserialize from Buffer.
   */
  static deserialize(buf: Buffer): BloomFilter {
    const bitCount = buf.readUInt32LE(0);
    const hashCount = buf.readUInt8(4);
    const bits = new Uint8Array(buf.slice(5));
    return new BloomFilter(bitCount, hashCount, bits);
  }
}
