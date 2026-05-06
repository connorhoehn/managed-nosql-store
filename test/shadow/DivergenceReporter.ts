import { writeFileSync, appendFileSync } from 'fs';

export interface DivergenceRecord {
  ts: string;
  op: string;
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
}

export class DivergenceReporter {
  private divergences: DivergenceRecord[] = [];
  private stats = {
    totalOps: 0,
    divergenceCount: 0,
    shadowErrors: 0,
    latencyDeltas: [] as number[],
    divergencesByOp: {} as Record<string, number>,
  };

  constructor(private logPath: string) {}

  compare(op: string, primary: any, shadow: any, primaryMs: number, shadowMs: number): void {
    this.stats.totalOps++;
    this.stats.latencyDeltas.push(shadowMs - primaryMs);

    const diffs = this.findDifferences(primary, shadow);
    if (diffs.length > 0) {
      this.stats.divergenceCount++;
      this.stats.divergencesByOp[op] = (this.stats.divergencesByOp[op] || 0) + 1;

      const record: DivergenceRecord = {
        ts: new Date().toISOString(),
        op,
        primary,
        shadow,
        diff: diffs,
      };
      this.divergences.push(record);
      appendFileSync(this.logPath, JSON.stringify(record) + '\n');
    }
  }

  shadowError(op: string, err: any): void {
    this.stats.shadowErrors++;
    appendFileSync(
      this.logPath,
      JSON.stringify({ ts: new Date().toISOString(), op, shadowError: err.message }) + '\n'
    );
  }

  getSummary(): ShadowStats {
    const sortedDeltas = this.stats.latencyDeltas.sort((a, b) => a - b);
    const p95Index = Math.floor(sortedDeltas.length * 0.95);
    return {
      totalOps: this.stats.totalOps,
      divergenceCount: this.stats.divergenceCount,
      shadowErrors: this.stats.shadowErrors,
      divergenceRate: this.stats.totalOps > 0 ? this.stats.divergenceCount / this.stats.totalOps : 0,
      latencyDeltaP95: sortedDeltas[p95Index] || 0,
      divergencesByOp: this.stats.divergencesByOp,
    };
  }

  writeSummaryReport(reportPath: string): void {
    const summary = this.getSummary();
    const report = `# Shadow Test Summary

Date: ${new Date().toISOString()}
Total operations: ${summary.totalOps}
Divergences: ${summary.divergenceCount} (${(summary.divergenceRate * 100).toFixed(4)}%)
Shadow errors: ${summary.shadowErrors}
P95 latency delta: ${summary.latencyDeltaP95.toFixed(2)}ms

## Divergences by operation
${Object.entries(summary.divergencesByOp)
  .map(([op, count]) => `- ${op}: ${count}`)
  .join('\n')}

## Pass criteria
- Divergence rate < 0.01%: ${summary.divergenceRate < 0.0001 ? '✅ PASS' : '❌ FAIL'}
- Shadow errors: ${summary.shadowErrors === 0 ? '✅ PASS' : `⚠️  ${summary.shadowErrors} errors`}
`;
    writeFileSync(reportPath, report);
  }

  private findDifferences(a: any, b: any, path = ''): string[] {
    const diffs: string[] = [];

    if (typeof a !== typeof b) {
      diffs.push(`${path || 'root'}: type mismatch (${typeof a} vs ${typeof b})`);
      return diffs;
    }

    if (a === null || b === null) {
      if (a !== b) diffs.push(`${path || 'root'}: ${a} !== ${b}`);
      return diffs;
    }

    if (typeof a === 'object') {
      const keysA = Object.keys(a);
      const keysB = Object.keys(b);
      const allKeys = new Set([...keysA, ...keysB]);

      for (const key of allKeys) {
        if (!(key in a)) {
          diffs.push(`${path}.${key}: missing in primary`);
        } else if (!(key in b)) {
          diffs.push(`${path}.${key}: missing in shadow`);
        } else {
          diffs.push(...this.findDifferences(a[key], b[key], path ? `${path}.${key}` : key));
        }
      }
    } else if (a !== b) {
      diffs.push(`${path || 'root'}: ${JSON.stringify(a)} !== ${JSON.stringify(b)}`);
    }

    return diffs;
  }
}
