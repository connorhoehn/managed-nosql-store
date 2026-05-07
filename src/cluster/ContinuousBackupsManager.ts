/**
 * ContinuousBackupsManager — tracks per-table PITR (Point-In-Time Recovery)
 * enabled/disabled state for the DescribeContinuousBackups and
 * UpdateContinuousBackups API operations.
 *
 * The actual PITR mechanics (WAL append, snapshot restore) are handled by
 * WalManager in src/backup/WalManager.ts. This manager only tracks the
 * user-facing enabled/disabled toggle and computes the restorable time window.
 */

export interface ContinuousBackupsStatus {
  enabled: boolean;
  /** Epoch ms of the earliest restorable point (undefined if PITR disabled). */
  earliestRestorableDateTime?: number;
  /** Epoch ms of the latest restorable point (undefined if PITR disabled). */
  latestRestorableDateTime?: number;
}

export class ContinuousBackupsManager {
  private state: Map<string, { enabled: boolean; enabledAt?: number }> = new Map();
  /** Retention window in ms. Default 35 days (DynamoDB's standard PITR window). */
  private readonly retentionMs: number;

  constructor(options?: { retentionDays?: number }) {
    this.retentionMs = (options?.retentionDays ?? 35) * 24 * 60 * 60 * 1000;
  }

  /**
   * Get the PITR status for a table.
   * Tables not explicitly configured default to disabled.
   */
  getStatus(tableName: string): ContinuousBackupsStatus {
    const entry = this.state.get(tableName);
    if (!entry || !entry.enabled) {
      return { enabled: false };
    }
    const now = Date.now();
    const earliest = Math.max(entry.enabledAt ?? now, now - this.retentionMs);
    return {
      enabled: true,
      earliestRestorableDateTime: earliest,
      latestRestorableDateTime: now,
    };
  }

  /**
   * Enable or disable PITR for a table.
   */
  setEnabled(tableName: string, enabled: boolean): void {
    const existing = this.state.get(tableName);
    if (enabled) {
      this.state.set(tableName, {
        enabled: true,
        enabledAt: existing?.enabledAt ?? Date.now(),
      });
    } else {
      this.state.set(tableName, { enabled: false });
    }
  }

  /**
   * Check if PITR is enabled for a table.
   */
  isEnabled(tableName: string): boolean {
    return this.state.get(tableName)?.enabled ?? false;
  }
}
