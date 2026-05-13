/**
 * Cold-storage env loader + operator surface — unit tests.
 *
 * Covers the env-var contract and the default behaviors operators rely
 * on: cold storage is OFF unless explicitly enabled with a dataDir;
 * disabling overrides a dataDir; defaults match the documented values.
 */
import { describe, it, expect } from 'vitest';
import {
  loadColdStorageConfigFromEnv,
  DEFAULT_COLD_HOT_BUDGET_BYTES,
  DEFAULT_COLD_SWEEP_INTERVAL_MS,
} from '../src/server/glue';

describe('loadColdStorageConfigFromEnv', () => {
  it('disabled by default when no data-dir is set', () => {
    const cfg = loadColdStorageConfigFromEnv({});
    expect(cfg.enabled).toBe(false);
    expect(cfg.dataDir).toBe('');
    expect(cfg.hotBudgetBytes).toBe(DEFAULT_COLD_HOT_BUDGET_BYTES);
    expect(cfg.sweepIntervalMs).toBe(DEFAULT_COLD_SWEEP_INTERVAL_MS);
  });

  it('enabled when COLD_STORAGE_DATA_DIR is set', () => {
    const cfg = loadColdStorageConfigFromEnv({ COLD_STORAGE_DATA_DIR: '/tmp/cold' });
    expect(cfg.enabled).toBe(true);
    expect(cfg.dataDir).toBe('/tmp/cold');
  });

  it('COLD_STORAGE_ENABLED=false overrides a present data-dir', () => {
    const cfg = loadColdStorageConfigFromEnv({
      COLD_STORAGE_DATA_DIR: '/tmp/cold',
      COLD_STORAGE_ENABLED: 'false',
    });
    expect(cfg.enabled).toBe(false);
  });

  it('COLD_STORAGE_ENABLED=0 overrides a present data-dir', () => {
    const cfg = loadColdStorageConfigFromEnv({
      COLD_STORAGE_DATA_DIR: '/tmp/cold',
      COLD_STORAGE_ENABLED: '0',
    });
    expect(cfg.enabled).toBe(false);
  });

  it('COLD_STORAGE_ENABLED=true without a data-dir is still disabled', () => {
    // Documented contract: enabling without a dataDir is a no-op so
    // there's no file path ambiguity at startup.
    const cfg = loadColdStorageConfigFromEnv({ COLD_STORAGE_ENABLED: 'true' });
    expect(cfg.enabled).toBe(false);
  });

  it('parses numeric overrides', () => {
    const cfg = loadColdStorageConfigFromEnv({
      COLD_STORAGE_DATA_DIR: '/tmp/cold',
      COLD_STORAGE_HOT_BUDGET_BYTES: '1024',
      COLD_STORAGE_SWEEP_INTERVAL_MS: '500',
    });
    expect(cfg.hotBudgetBytes).toBe(1024);
    expect(cfg.sweepIntervalMs).toBe(500);
  });

  it('falls back to defaults for unparseable / non-positive numeric values', () => {
    const cfg = loadColdStorageConfigFromEnv({
      COLD_STORAGE_DATA_DIR: '/tmp/cold',
      COLD_STORAGE_HOT_BUDGET_BYTES: 'not-a-number',
      COLD_STORAGE_SWEEP_INTERVAL_MS: '-1',
    });
    expect(cfg.hotBudgetBytes).toBe(DEFAULT_COLD_HOT_BUDGET_BYTES);
    expect(cfg.sweepIntervalMs).toBe(DEFAULT_COLD_SWEEP_INTERVAL_MS);
  });

  it('promotionThreshold defaults to 0 (no promotion)', () => {
    const cfg = loadColdStorageConfigFromEnv({ COLD_STORAGE_DATA_DIR: '/tmp/cold' });
    expect(cfg.promotionThreshold).toBe(0);
  });

  it('parses COLD_STORAGE_PROMOTION_THRESHOLD', () => {
    const cfg = loadColdStorageConfigFromEnv({
      COLD_STORAGE_DATA_DIR: '/tmp/cold',
      COLD_STORAGE_PROMOTION_THRESHOLD: '3',
    });
    expect(cfg.promotionThreshold).toBe(3);
  });

  it('promotion threshold accepts 0 (disabled) but rejects negatives', () => {
    expect(loadColdStorageConfigFromEnv({
      COLD_STORAGE_DATA_DIR: '/tmp/cold',
      COLD_STORAGE_PROMOTION_THRESHOLD: '0',
    }).promotionThreshold).toBe(0);
    expect(loadColdStorageConfigFromEnv({
      COLD_STORAGE_DATA_DIR: '/tmp/cold',
      COLD_STORAGE_PROMOTION_THRESHOLD: '-1',
    }).promotionThreshold).toBe(0);  // falls back to default
  });
});
