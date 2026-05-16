import { defineConfig } from 'vitest/config';

// Bound worker concurrency. Override with VITEST_MAX_WORKERS=N for CI.
const maxWorkers = process.env.VITEST_MAX_WORKERS ?? '25%';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts', 'src/**/*.test.ts'],
    testTimeout: 10000,
    maxWorkers,
    minWorkers: 1,
  },
});
