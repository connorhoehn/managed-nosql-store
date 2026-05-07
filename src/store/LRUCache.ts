/**
 * O(1) LRU Cache backed by a doubly-linked list + Map.
 *
 * All operations (get, put, delete, evict) are O(1) time complexity.
 * The doubly-linked list maintains access order (most recent at tail,
 * least recent at head). The Map provides O(1) key lookups.
 */

interface LRUNode<K, V> {
  key: K;
  value: V;
  prev: LRUNode<K, V> | null;
  next: LRUNode<K, V> | null;
}

export interface LRUEvictionResult<K, V> {
  key: K;
  value: V;
}

export interface LRUCacheMetrics {
  hits: number;
  misses: number;
  evictions: number;
  size: number;
  maxSize: number;
}

export class LRUCache<K, V> {
  private map: Map<K, LRUNode<K, V>> = new Map();
  private head: LRUNode<K, V> | null = null; // LRU end (oldest)
  private tail: LRUNode<K, V> | null = null; // MRU end (newest)
  private _maxSize: number;

  // Metrics
  private _hits = 0;
  private _misses = 0;
  private _evictions = 0;

  constructor(maxSize: number) {
    if (maxSize < 1) throw new Error('LRUCache maxSize must be >= 1');
    this._maxSize = maxSize;
  }

  get size(): number {
    return this.map.size;
  }

  get maxSize(): number {
    return this._maxSize;
  }

  get metrics(): LRUCacheMetrics {
    return {
      hits: this._hits,
      misses: this._misses,
      evictions: this._evictions,
      size: this.map.size,
      maxSize: this._maxSize,
    };
  }

  /**
   * Get a value from the cache. Promotes the entry to MRU position.
   * Returns undefined if key is not present.
   */
  get(key: K): V | undefined {
    const node = this.map.get(key);
    if (!node) {
      this._misses++;
      return undefined;
    }
    this._hits++;
    this.moveToTail(node);
    return node.value;
  }

  /**
   * Check if key exists without promoting it (no side effects on ordering).
   */
  has(key: K): boolean {
    return this.map.has(key);
  }

  /**
   * Peek at a value without promoting it (for read-only inspection).
   */
  peek(key: K): V | undefined {
    return this.map.get(key)?.value;
  }

  /**
   * Insert or update a key-value pair. Promotes to MRU position.
   * If the cache exceeds maxSize, evicts the LRU entry and returns it.
   * Returns the evicted entry or undefined if no eviction occurred.
   */
  put(key: K, value: V): LRUEvictionResult<K, V> | undefined {
    const existing = this.map.get(key);
    if (existing) {
      existing.value = value;
      this.moveToTail(existing);
      return undefined;
    }

    const node: LRUNode<K, V> = { key, value, prev: null, next: null };
    this.map.set(key, node);
    this.appendToTail(node);

    if (this.map.size > this._maxSize) {
      return this.evictLRU();
    }
    return undefined;
  }

  /**
   * Remove a key from the cache. Returns the value if found, undefined otherwise.
   */
  delete(key: K): V | undefined {
    const node = this.map.get(key);
    if (!node) return undefined;
    this.removeNode(node);
    this.map.delete(key);
    return node.value;
  }

  /**
   * Evict the least-recently-used entry. Returns the evicted entry,
   * or undefined if the cache is empty.
   */
  evictLRU(): LRUEvictionResult<K, V> | undefined {
    if (!this.head) return undefined;
    const node = this.head;
    this.removeNode(node);
    this.map.delete(node.key);
    this._evictions++;
    return { key: node.key, value: node.value };
  }

  /**
   * Evict up to `count` LRU entries. Returns the evicted entries in
   * eviction order (oldest first).
   */
  evictBatch(count: number): Array<LRUEvictionResult<K, V>> {
    const evicted: Array<LRUEvictionResult<K, V>> = [];
    for (let i = 0; i < count && this.head; i++) {
      const result = this.evictLRU();
      if (result) evicted.push(result);
    }
    return evicted;
  }

  /**
   * Iterate all entries from LRU (oldest) to MRU (newest).
   */
  *entries(): IterableIterator<[K, V]> {
    let node = this.head;
    while (node) {
      yield [node.key, node.value];
      node = node.next;
    }
  }

  /**
   * Iterate all keys from LRU (oldest) to MRU (newest).
   */
  *keys(): IterableIterator<K> {
    let node = this.head;
    while (node) {
      yield node.key;
      node = node.next;
    }
  }

  /**
   * Iterate all values from LRU (oldest) to MRU (newest).
   */
  *values(): IterableIterator<V> {
    let node = this.head;
    while (node) {
      yield node.value;
      node = node.next;
    }
  }

  /**
   * Clear all entries from the cache.
   */
  clear(): void {
    this.map.clear();
    this.head = null;
    this.tail = null;
  }

  /**
   * Resize the cache. If the new size is smaller, evicts entries until
   * the cache fits. Returns the evicted entries.
   */
  resize(newMaxSize: number): Array<LRUEvictionResult<K, V>> {
    if (newMaxSize < 1) throw new Error('LRUCache maxSize must be >= 1');
    this._maxSize = newMaxSize;
    const evicted: Array<LRUEvictionResult<K, V>> = [];
    while (this.map.size > this._maxSize) {
      const result = this.evictLRU();
      if (result) evicted.push(result);
    }
    return evicted;
  }

  // ─── Private helpers ───────────────────────────────────────────────────

  private moveToTail(node: LRUNode<K, V>): void {
    if (node === this.tail) return; // Already MRU
    this.removeNode(node);
    this.appendToTail(node);
  }

  private appendToTail(node: LRUNode<K, V>): void {
    node.prev = this.tail;
    node.next = null;
    if (this.tail) {
      this.tail.next = node;
    } else {
      this.head = node; // List was empty
    }
    this.tail = node;
  }

  private removeNode(node: LRUNode<K, V>): void {
    if (node.prev) {
      node.prev.next = node.next;
    } else {
      this.head = node.next; // Removing head
    }
    if (node.next) {
      node.next.prev = node.prev;
    } else {
      this.tail = node.prev; // Removing tail
    }
    node.prev = null;
    node.next = null;
  }
}
