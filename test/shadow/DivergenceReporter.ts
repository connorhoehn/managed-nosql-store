import { writeFileSync, appendFileSync, mkdirSync } from 'fs';
import { dirname } from 'path';

export interface DivergenceRecord {
  ts: string;
  op: string;
  type: 'response_mismatch' | 'shadow_error' | 'error_mismatch';
  primary: any;
  shadow: any;
  diff: string[];
}

export interface ShadowStats {
  totalOps: number;
  divergenceCount: number;
  shadowErrors: number;
  divergenceRate: number;
  latencyDeltaP95: number;
  divergencesByOp: Record<string, number>;
  mostCommonDiffs: string[];
}

/**
 * Fields that are expected to differ between primary and shadow responses.
 * These are metadata/timing fields injected by the SDK or endpoint.
 */
const IGNORED_KEYS = new Set([
  '$metadata',
  'requestId',
  'extendedRequestId',
  'cfId',
  'attempts',
  'totalRetryDelay',
  'ConsumedCapacity',
]);

export class DivergenceReporter {
  private stats = {
    totalOps: 0,
    divergenceCount: 0,
    shadowErrors: 0,
    latencyDeltas: [] as number[],
    divergencesByOp: {} as Record<string, number>,
    diffFrequency: {} as Record<string, number>,
  };

  constructor(private logPath: string) {
    // Ensure log directory exists
    mkdirSync(dirname(this.logPath), { recursive: true });
  }

  /**
   * Compare a successful primary response with a successful shadow response.
   */
  compare(
    op: string,
    primary: any,
    shadow: any,
    primaryMs: number,
    shadowMs: number,
  ): void {
    this.stats.totalOps++;
    this.stats.latencyDeltas.push(shadowMs - primaryMs);

    const diffs = this.findDifferences(primary, shadow);
    if (diffs.length > 0) {
      this.stats.divergenceCount++;
      this.stats.divergencesByOp[op] = (this.stats.divergencesByOp[op] || 0) + 1;

      for (const d of diffs) {
        this.stats.diffFrequency[d] = (this.stats.diffFrequency[d] || 0) + 1;
      }

      const record: DivergenceRecord = {
        ts: new Date().toISOString(),
        op,
        type: 'response_mismatch',
        primary: this.sanitize(primary),
        shadow: this.sanitize(shadow),
        diff: diffs,
      };
      appendFileSync(this.logPath, JSON.stringify(record) + '\n');
    }
  }

  /**
   * Compare error responses when both primary and shadow errored.
   */
  compareErrors(
    op: string,
    primaryErr: any,
    shadowErr: any,
    primaryMs: number,
    shadowMs: number,
  ): void {
    this.stats.totalOps++;
    this.stats.latencyDeltas.push(shadowMs - primaryMs);

    const primaryCode = primaryErr.name || primaryErr.code || 'UnknownError';
    const shadowCode = shadowErr.name || shadowErr.code || 'UnknownError';

    if (primaryCode !== shadowCode) {
      this.stats.divergenceCount++;
      this.stats.divergencesByOp[op] = (this.stats.divergencesByOp[op] || 0) + 1;

      const record: DivergenceRecord = {
        ts: new Date().toISOString(),
        op,
        type: 'error_mismatch',
        primary: { error: primaryCode, message: primaryErr.message },
        shadow: { error: shadowCode, message: shadowErr.message },
        diff: [`error code: ${primaryCode} !== ${shadowCode}`],
      };
      appendFileSync(this.logPath, JSON.stringify(record) + '\n');
    }
    // Both errored with same code — treated as matching
  }

  /**
   * Log when shadow errors but primary succeeded.
   */
  shadowError(op: string, err: any): void {
    this.stats.totalOps++;
    this.stats.shadowErrors++;
    this.stats.divergenceCount++;
    this.stats.divergencesByOp[op] = (this.stats.divergencesByOp[op] || 0) + 1;

    appendFileSync(
      this.logPath,
      JSON.stringify({
        ts: new Date().toISOString(),
        op,
        type: 'shadow_error',
        error: err.name || 'Error',
        message: err.message,
      }) + '\n',
    );
  }

  getSummary(): ShadowStats {
    const sortedDeltas = [...this.stats.latencyDeltas].sort((a, b) => a - b);
    const p95Index = Math.floor(sortedDeltas.length * 0.95);

    // Top 5 most common diff patterns
    const mostCommonDiffs = Object.entries(this.stats.diffFrequency)
      .sort(([, a], [, b]) => b - a)
      .slice(0, 5)
      .map(([diff, count]) => `${diff} (${count}x)`);

    return {
      totalOps: this.stats.totalOps,
      divergenceCount: this.stats.divergenceCount,
      shadowErrors: this.stats.shadowErrors,
      divergenceRate:
        this.stats.totalOps > 0 ? this.stats.divergenceCount / this.stats.totalOps : 0,
      latencyDeltaP95: sortedDeltas[p95Index] || 0,
      divergencesByOp: this.stats.divergencesByOp,
      mostCommonDiffs,
    };
  }

  writeSummaryReport(reportPath: string): void {
    mkdirSync(dirname(reportPath), { recursive: true });
    const summary = this.getSummary();
    const passRate = summary.divergenceRate < 0.0001;
    const report = `# Shadow Test Summary

Date: ${new Date().toISOString()}
Total operations: ${summary.totalOps}
Divergences: ${summary.divergenceCount} (${(summary.divergenceRate * 100).toFixed(4)}%)
Shadow errors: ${summary.shadowErrors}
P95 latency delta: ${summary.latencyDeltaP95.toFixed(2)}ms

## Divergences by operation
${Object.entries(summary.divergencesByOp)
  .map(([op, count]) => `- ${op}: ${count}`)
  .join('\n') || '(none)'}

## Most common divergence patterns
${summary.mostCommonDiffs.map((d) => `- ${d}`).join('\n') || '(none)'}

## Pass criteria
- Divergence rate < 0.01%: ${passRate ? 'PASS' : 'FAIL'}
- Shadow errors: ${summary.shadowErrors === 0 ? 'PASS' : `WARNING: ${summary.shadowErrors} errors`}
- Overall: ${passRate && summary.shadowErrors === 0 ? 'PASS' : 'FAIL'}
`;
    writeFileSync(reportPath, report);
  }

  /**
   * Deep-compare two objects, skipping known-different metadata fields.
   * Returns a list of human-readable diff descriptions.
   */
  private findDifferences(a: any, b: any, path = ''): string[] {
    const diffs: string[] = [];

    // Skip comparison for ignored top-level keys
    if (path && IGNORED_KEYS.has(path.split('.')[0])) {
      return diffs;
    }

    if (a === b) return diffs;

    if (a === null || a === undefined) {
      if (b !== null && b !== undefined) {
        diffs.push(`${path || 'root'}: primary is ${a}, shadow is ${JSON.stringify(b)}`);
      }
      return diffs;
    }

    if (b === null || b === undefined) {
      diffs.push(`${path || 'root'}: primary is ${JSON.stringify(a)}, shadow is ${b}`);
      return diffs;
    }

    if (typeof a !== typeof b) {
      diffs.push(`${path || 'root'}: type mismatch (${typeof a} vs ${typeof b})`);
      return diffs;
    }

    if (Array.isArray(a) && Array.isArray(b)) {
      if (a.length !== b.length) {
        diffs.push(`${path || 'root'}: array length ${a.length} vs ${b.length}`);
      }
      const maxLen = Math.max(a.length, b.length);
      for (let i = 0; i < maxLen; i++) {
        diffs.push(...this.findDifferences(a[i], b[i], `${path}[${i}]`));
      }
      return diffs;
    }

    if (typeof a === 'object') {
      const keysA = Object.keys(a).filter((k) => !IGNORED_KEYS.has(k));
      const keysB = Object.keys(b).filter((k) => !IGNORED_KEYS.has(k));
      const allKeys = new Set([...keysA, ...keysB]);

      for (const key of allKeys) {
        const childPath = path ? `${path}.${key}` : key;
        if (!(key in a)) {
          diffs.push(`${childPath}: missing in primary`);
        } else if (!(key in b)) {
          diffs.push(`${childPath}: missing in shadow`);
        } else {
          diffs.push(...this.findDifferences(a[key], b[key], childPath));
        }
      }
      return diffs;
    }

    if (a !== b) {
      diffs.push(
        `${path || 'root'}: ${JSON.stringify(a)} !== ${JSON.stringify(b)}`,
      );
    }

    return diffs;
  }

  /**
   * Remove $metadata and other noise from response objects before logging.
   */
  private sanitize(obj: any): any {
    if (obj === null || obj === undefined || typeof obj !== 'object') {
      return obj;
    }
    const result: any = {};
    for (const [key, value] of Object.entries(obj)) {
      if (!IGNORED_KEYS.has(key)) {
        result[key] = value;
      }
    }
    return result;
  }
}
