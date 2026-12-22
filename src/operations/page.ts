import type { Item } from '../types';

const ONE_MB = 1024 * 1024;

/**
 * Take one page: up to `limit` items and 1 MB, but at least one item. Reads at
 * most one row beyond the page. `isCut` says whether the caller has to return
 * a LastEvaluatedKey: the page is full, though it may have ended exactly at
 * the last row, as in DynamoDB.
 */
export function takePage(rows: Iterable<Item>, limit = Infinity): { items: Item[]; isCut: boolean } {
  const items: Item[] = [];
  let bytes = 0;
  for (const item of rows) {
    if (items.length >= limit) return { items, isCut: true };
    bytes += JSON.stringify(item).length;
    if (bytes > ONE_MB) {
      if (items.length === 0) items.push(item);
      return { items, isCut: true };
    }
    items.push(item);
  }
  return { items, isCut: items.length === limit };
}
