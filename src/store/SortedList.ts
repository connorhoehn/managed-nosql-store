/** Largest chunk. Inserting moves at most this many elements. */
const CHUNK = 1024;

/**
 * A sorted sequence that stays quick to change when it is long: the elements
 * are held in chunks, where one array would move half of them per insert.
 *
 * A position is a number that orders like the elements. It is valid until the
 * next change. Searches take a test that is false up to some element and true
 * from there on.
 */
export class SortedList<T> {
  /** None of them empty. */
  private readonly chunks: T[][] = [];

  get isEmpty(): boolean {
    return this.chunks.length === 0;
  }

  /** The position after the last element. */
  get end(): number {
    return this.chunks.length * CHUNK;
  }

  /** The element at a position returned by `find`; undefined at the end. */
  at(position: number): T | undefined {
    return this.chunks[Math.floor(position / CHUNK)]?.[position % CHUNK];
  }

  last(): T | undefined {
    return this.chunks[this.chunks.length - 1]?.at(-1);
  }

  /** Position of the first element that passes, or `end`. */
  find(test: (element: T) => boolean): number {
    const chunk = firstIndex(this.chunks, c => test(c[c.length - 1]));
    return chunk === this.chunks.length ? this.end : chunk * CHUNK + firstIndex(this.chunks[chunk], test);
  }

  replace(position: number, element: T): void {
    this.chunks[Math.floor(position / CHUNK)][position % CHUNK] = element;
  }

  /** Insert before the element at `position`. */
  insert(position: number, element: T): void {
    if (position === this.end) {
      const last = this.chunks[this.chunks.length - 1];
      if (last && last.length < CHUNK) last.push(element);
      else this.chunks.push([element]);
      return;
    }
    let index = Math.floor(position / CHUNK);
    let offset = position % CHUNK;
    const chunk = this.chunks[index];
    if (chunk.length === CHUNK) {
      const half = CHUNK / 2;
      this.chunks.splice(index + 1, 0, chunk.splice(half));
      if (offset > half) {
        index++;
        offset -= half;
      }
    }
    this.chunks[index].splice(offset, 0, element);
  }

  remove(position: number): void {
    const index = Math.floor(position / CHUNK);
    this.chunks[index].splice(position % CHUNK, 1);
    if (this.chunks[index].length === 0) this.chunks.splice(index, 1);
  }

  /** Elements from `start` up to but not including `end`. */
  *forward(start = 0, end = this.end): IterableIterator<T> {
    for (let index = Math.floor(start / CHUNK); index * CHUNK < end; index++) {
      const chunk = this.chunks[index];
      const stop = Math.min(chunk.length, end - index * CHUNK);
      for (let i = Math.max(0, start - index * CHUNK); i < stop; i++) yield chunk[i];
    }
  }

  /** The same elements, last one first. */
  *backward(start: number, end: number): IterableIterator<T> {
    for (let index = Math.ceil(end / CHUNK) - 1; index >= 0 && (index + 1) * CHUNK > start; index--) {
      const chunk = this.chunks[index];
      const stop = Math.max(0, start - index * CHUNK);
      for (let i = Math.min(chunk.length, end - index * CHUNK) - 1; i >= stop; i--) yield chunk[i];
    }
  }
}

function firstIndex<T>(sorted: T[], test: (element: T) => boolean): number {
  let lo = 0;
  let hi = sorted.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (test(sorted[mid])) hi = mid;
    else lo = mid + 1;
  }
  return lo;
}
