import fs from 'fs';
import path from 'path';
import { TableSchema } from '../types';

export interface PersistedSchemaState {
  version: number;
  tables: TableSchema[];
  tags: Array<{ tableName: string; tags: Record<string, string> }>;
}

export class SchemaPersistence {
  private readonly dataDir: string;
  private readonly enabled: boolean;
  private readonly filePath: string;
  private readonly tmpPath: string;

  constructor(opts: { dataDir: string; enabled?: boolean }) {
    this.dataDir = opts.dataDir;
    this.enabled = opts.enabled !== false;
    this.filePath = path.join(opts.dataDir, 'schemas.json');
    this.tmpPath = path.join(opts.dataDir, 'schemas.json.tmp');
  }

  /**
   * Ensure the dataDir exists. Idempotent — safe to call multiple times.
   */
  async initialize(): Promise<void> {
    if (!this.enabled) return;
    await fs.promises.mkdir(this.dataDir, { recursive: true });
  }

  /**
   * Atomically write the schema state to disk via write-to-tmp + rename.
   * Uses synchronous fs calls so the write is guaranteed to complete before
   * the caller returns (no event-loop yield between write and rename).
   * No-op when persistence is disabled.
   */
  async save(state: PersistedSchemaState): Promise<void> {
    if (!this.enabled) return;
    const json = JSON.stringify(state);
    fs.writeFileSync(this.tmpPath, json, 'utf8');
    fs.renameSync(this.tmpPath, this.filePath);
  }

  /**
   * Load the persisted schema state from disk. Returns null if the file
   * does not exist (fresh start) or if persistence is disabled.
   * On parse/read error, logs to stderr and returns null — never throws.
   */
  async load(): Promise<PersistedSchemaState | null> {
    if (!this.enabled) return null;
    try {
      const raw = await fs.promises.readFile(this.filePath, 'utf8');
      const parsed = JSON.parse(raw) as PersistedSchemaState;
      if (typeof parsed !== 'object' || parsed === null || typeof parsed.version !== 'number' || !Array.isArray(parsed.tables)) {
        process.stderr.write('[SchemaPersistence] schemas.json has unexpected shape — treating as no-state\n');
        return null;
      }
      return parsed;
    } catch (err: unknown) {
      if (err instanceof Error && (err as NodeJS.ErrnoException).code === 'ENOENT') {
        // Fresh start — not an error.
        return null;
      }
      // Corrupt file or other read error — log and treat as no-state.
      process.stderr.write(
        `[SchemaPersistence] failed to load schemas.json: ${err instanceof Error ? err.message : String(err)} — treating as no-state\n`,
      );
      return null;
    }
  }
}
