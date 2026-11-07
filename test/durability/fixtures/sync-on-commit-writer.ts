/**
 * Child process for sync-on-commit.test.ts. Opens a DurableItemStore in
 * argv[2] with syncOnCommit as given by argv[3] ('on' | 'off'), then writes
 * items forever, printing "ACK <n>" after each put resolves. The parent
 * SIGKILLs it mid-stream and checks every acknowledged item survived.
 */
import { DurableItemStore } from '../../../src/store/DurableItemStore';

async function main(): Promise<void> {
  const [dataDir, mode] = process.argv.slice(2);
  const store = new DurableItemStore(dataDir, { syncOnCommit: mode !== 'off' });
  await store.start();
  await store.createTable({ tableName: 'Acks', hashKey: { name: 'id', type: 'S' } });
  process.stdout.write('READY\n');
  for (let n = 0; ; n++) {
    await store.put('Acks', { id: { S: `item-${n}` }, n: { N: String(n) } });
    process.stdout.write(`ACK ${n}\n`);
  }
}

main().catch(err => {
  process.stderr.write(`writer failed: ${err}\n`);
  process.exit(1);
});
