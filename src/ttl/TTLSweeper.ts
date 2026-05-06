import { ItemStore } from '../store/ItemStore';
import { Item, TableSchema } from '../types';

export interface TTLSweeperConfig {
  sweepIntervalMs: number; // Default 5 minutes = 300000ms
  onItemExpired?: (tableName: string, item: Item) => void; // Hook for stream events
}

export class TTLSweeper {
  private intervalHandle: NodeJS.Timeout | null = null;
  private running = false;

  constructor(
    private store: ItemStore,
    private config: TTLSweeperConfig
  ) {}

  start(): void {
    if (this.running) return;
    this.running = true;
    this.intervalHandle = setInterval(() => this.sweep(), this.config.sweepIntervalMs);
  }

  stop(): void {
    if (!this.running) return;
    this.running = false;
    if (this.intervalHandle) {
      clearInterval(this.intervalHandle);
      this.intervalHandle = null;
    }
  }

  private sweep(): void {
    const now = Math.floor(Date.now() / 1000); // Unix epoch seconds
    const tableNames = this.store.listTables();

    for (const tableName of tableNames) {
      const schema = this.store.describeTable(tableName);
      if (!schema.ttlAttribute) continue;

      const items = this.store.scan(tableName);
      for (const item of items) {
        const ttlValue = item[schema.ttlAttribute];
        if (!ttlValue || !('N' in ttlValue)) continue;

        const ttl = parseInt(ttlValue.N, 10);
        if (isNaN(ttl)) continue;

        if (ttl < now) {
          // Item expired
          const key = this.store.extractKey(tableName, item);
          this.store.delete(tableName, key);

          // Emit stream event if configured
          if (this.config.onItemExpired) {
            this.config.onItemExpired(tableName, item);
          }
        }
      }
    }
  }

  // Manual sweep for testing
  sweepNow(): void {
    this.sweep();
  }
}
