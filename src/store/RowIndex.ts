import type { AttributeValue, Item } from '../types';
import { canonicalAttribute, splitDecimal, withLegacyNumbers } from '../expressions/decimal';
import type { SortCondition } from '../expressions/key-condition';
import { SortedList } from './SortedList';

/** Where a row stands within its partition: by sort value, then by table key. */
export interface RowPosition {
  sortValue: AttributeValue | undefined;
  /** Table key string. It makes every position unique: an index can hold many items with one sort value. */
  key: string;
}

export interface RangeOptions {
  condition?: SortCondition;
  /** Same meaning as `condition`; decides when the condition is not one range of the order. */
  filter?: (item: Item) => boolean;
  /** Return the rows that follow this position, in the direction read. No row has to be there. */
  after?: RowPosition;
  reverse?: boolean;
}

interface Row {
  /** {@link orderString} of the sort value. */
  sort: string;
  key: string;
  item: Item;
}

/**
 * The rows of a table or of one secondary index, by hash value and in sort
 * order, so that a page of a Query reads only its own rows. Derived from the
 * items and held in memory only: it is not part of any snapshot or log.
 */
export class RowIndex {
  /** Canonical hash value -> its rows in order. */
  private readonly partitions = new Map<string, SortedList<Row>>();
  private count = 0;

  /**
   * @param project what the index stores of an item, or undefined if the
   *   index does not hold the item at all.
   */
  constructor(
    private readonly hashName: string,
    private readonly sortName: string | undefined,
    private readonly project: (item: Item) => Item | undefined,
  ) {}

  get size(): number {
    return this.count;
  }

  *items(): IterableIterator<Item> {
    for (const rows of this.partitions.values()) for (const row of rows.forward()) yield row.item;
  }

  /** The item stored under `key` changed from `old` to `item`; undefined means absent. */
  update(key: string, old: Item | undefined, item: Item | undefined): void {
    const before = old && this.locate(key, old);
    const after = item && this.locate(key, item);
    if (before && !(after && after.partition === before.partition && after.sort === before.sort)) this.remove(before);
    if (after) this.insert(after);
  }

  /** Items with this hash value that meet the condition, in order. Do not change the index while reading. */
  *range(hashValue: AttributeValue, options: RangeOptions = {}): IterableIterator<Item> {
    const { condition, filter, after, reverse } = options;
    const rows = this.partitions.get(partitionOf(hashValue));
    if (!rows) return;
    const seek = condition && condition.attrName === this.sortName ? sortBounds(rows, condition) : undefined;
    let [start, end] = seek ?? [0, rows.end];
    // Evaluate it on every row, not only on those read: it may be an error for one of them.
    const passed = !seek && filter && new Set([...rows.forward()].filter(row => filter(row.item)));
    if (after) {
      const sort = orderString(after.sortValue);
      if (reverse) end = Math.min(end, rows.find(r => !isBefore(r, sort, after.key)));
      else start = Math.max(start, rows.find(r => isBefore({ sort, key: after.key }, r.sort, r.key)));
    }
    for (const row of reverse ? rows.backward(start, end) : rows.forward(start, end)) {
      if (!passed || passed.has(row)) yield row.item;
    }
  }

  private locate(key: string, item: Item): (Row & { partition: string }) | undefined {
    const hashValue = item[this.hashName];
    const projected = hashValue && this.project(item);
    if (!projected) return undefined;
    const sort = orderString(this.sortName === undefined ? undefined : item[this.sortName]);
    return { partition: partitionOf(hashValue), sort, key, item: projected };
  }

  private insert({ partition, sort, key, item }: Row & { partition: string }): void {
    const row: Row = { sort, key, item };
    let rows = this.partitions.get(partition);
    if (!rows) this.partitions.set(partition, rows = new SortedList());
    const last = rows.last();
    // Rows often arrive in order; skip the search then.
    const at = !last || isBefore(last, sort, key) ? rows.end : rows.find(r => !isBefore(r, sort, key));
    const there = rows.at(at);
    if (there?.sort === sort && there.key === key) {
      rows.replace(at, row);
      return;
    }
    rows.insert(at, row);
    this.count++;
  }

  private remove({ partition, sort, key }: Row & { partition: string }): void {
    const rows = this.partitions.get(partition);
    if (!rows) return;
    const at = rows.find(r => !isBefore(r, sort, key));
    const there = rows.at(at);
    if (there?.sort !== sort || there.key !== key) return;
    rows.remove(at);
    this.count--;
    if (rows.isEmpty) this.partitions.delete(partition);
  }
}

/** 1 and 1.0 are the same hash value. */
function partitionOf(hashValue: AttributeValue): string {
  return JSON.stringify(canonicalAttribute(hashValue));
}

function isBefore(row: { sort: string; key: string }, sort: string, key: string): boolean {
  return row.sort < sort || (row.sort === sort && row.key < key);
}

/**
 * The rows that meet `condition` as [start, end), or undefined if the
 * condition has to be evaluated row by row: `<>` is not one range, and
 * comparing values of different types is an error the evaluation reports.
 */
function sortBounds(rows: SortedList<Row>, { op, value, value2 }: SortCondition): [number, number] | undefined {
  const type = Object.keys(value ?? {})[0];
  if (type !== 'S' && type !== 'N' && type !== 'B') return undefined;
  if (op === 'BETWEEN' && Object.keys(value2 ?? {})[0] !== type) return undefined;
  // Rows without a sort value come first and meet no condition. The rest is
  // ordered by type, so the first and the last one tell whether all have it.
  const first = rows.find(r => r.sort !== '');
  if (first === rows.end) return [0, 0];
  const tag = `${type}\0`;
  if (!rows.at(first)!.sort.startsWith(tag) || !rows.last()!.sort.startsWith(tag)) return undefined;

  const bound = orderString(value);
  const from = (sort: string): number => rows.find(r => r.sort >= sort);
  const past = (sort: string): number => rows.find(r => r.sort > sort);
  switch (op) {
    case '=': return [from(bound), past(bound)];
    case '<': return [first, from(bound)];
    case '<=': return [first, past(bound)];
    case '>': return [past(bound), rows.end];
    case '>=': return [from(bound), rows.end];
    case 'BETWEEN': return [from(bound), past(orderString(value2))];
    case 'begins_with':
      if (type === 'N') return [0, 0];
      return [from(bound), rows.find(r => r.sort > bound && !r.sort.startsWith(bound))];
    default: return undefined;
  }
}

/**
 * A string that orders like the value: comparing two of them with `<` gives
 * the result of `compareSortValues`.
 */
export function orderString(value: AttributeValue | undefined): string {
  if (!value) return '';
  if ('S' in value) return `S\0${value.S}`;
  if ('N' in value) return `N\0${orderNumber(value.N)}`;
  if ('B' in value) {
    const bytes = value.B instanceof Uint8Array ? Buffer.from(value.B) : Buffer.from(value.B as unknown as string, 'base64');
    return `B\0${bytes.toString('latin1')}`;
  }
  return `${Object.keys(value)[0]}\0`;
}

function orderNumber(n: string): string {
  // The order must not depend on whether an old log entry is being applied.
  const { negative, intPart, fracPart } = withLegacyNumbers(false, () => splitDecimal(n));
  // More integer digits, or later digits, mean a larger magnitude. The final
  // 0 stands for the zeros that follow the fraction.
  const magnitude = `${String(intPart.length).padStart(6, '0')}${intPart}${fracPart}0`;
  if (!negative) return `1${magnitude}`;
  // Larger magnitude is smaller here, and a prefix of a longer one is larger.
  let inverted = '0';
  for (let i = 0; i < magnitude.length; i++) inverted += String.fromCharCode(0x7f - magnitude.charCodeAt(i));
  return `${inverted}\x7f`;
}
