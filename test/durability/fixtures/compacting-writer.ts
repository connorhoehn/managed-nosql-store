/**
 * Child process for compaction.test.ts: overwrites ten items in argv[2],
 * counting up from argv[3], and prints each number once its write resolved.
 * The store compacts every 15 writes, so a kill often lands in a compaction.
 */
import { DurableItemStore } from '../../../src/store/DurableItemStore';

async function main(): Promise<void> {
  const [dir, first] = process.argv.slice(2);
  const store = new DurableItemStore(dir, { compactAtRecords: 15 });
  await store.start();
  if (!store.listTables().includes('t')) {
    await store.createTable({ tableName: 't', hashKey: { name: 'pk', type: 'S' } });
  }
  for (let n = Number(first); ; n++) {
    await store.put('t', { pk: { S: `k${n % 10}` }, n: { N: String(n) } });
    process.stdout.write(`${n}\n`);
  }
}

main().catch(err => {
  process.stderr.write(`writer failed: ${err}\n`);
  process.exit(1);
});
