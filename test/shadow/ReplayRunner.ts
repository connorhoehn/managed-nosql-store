import http from 'http';
import { CaptureFile, CapturedRequest } from './TrafficCapture';
import { DivergenceReporter } from './DivergenceReporter';

export interface ReplayReport {
  totalOps: number;
  successes: number;
  failures: number;
  divergences: number;
  durationMs: number;
  opsPerSec: number;
}

export interface ReplayRunnerOptions {
  primaryEndpoint: string;
  captureFile: CaptureFile;
  speed: number;
  divergenceReporter: DivergenceReporter;
}

/**
 * Send a DynamoDB-style POST request via Node's built-in http module.
 */
function ddbRequest(
  endpoint: string,
  operation: string,
  body: Record<string, unknown>,
): Promise<{ status: number; body: unknown }> {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const url = new URL(endpoint);
    const options: http.RequestOptions = {
      hostname: url.hostname,
      port: parseInt(url.port),
      path: '/',
      method: 'POST',
      headers: {
        'Content-Type': 'application/x-amz-json-1.0',
        'X-Amz-Target': `DynamoDB_20120810.${operation}`,
        'Content-Length': Buffer.byteLength(payload),
      },
    };

    const req = http.request(options, (res) => {
      let raw = '';
      res.on('data', (d) => {
        raw += d;
      });
      res.on('end', () => {
        let parsed: unknown;
        try {
          parsed = JSON.parse(raw);
        } catch {
          parsed = raw;
        }
        resolve({ status: res.statusCode ?? 0, body: parsed });
      });
    });
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

/**
 * Generic replay engine that replays captured DynamoDB traffic against an endpoint,
 * comparing actual responses against expected responses when available.
 */
export class ReplayRunner {
  private endpoint: string;
  private capture: CaptureFile;
  private speed: number;
  private reporter: DivergenceReporter;

  constructor(options: ReplayRunnerOptions) {
    this.endpoint = options.primaryEndpoint;
    this.capture = options.captureFile;
    this.speed = options.speed;
    this.reporter = options.divergenceReporter;
  }

  /**
   * Replay all requests against the primary endpoint.
   * Speed control:
   *   speed=1 is real-time (respects original timestamp deltas)
   *   speed=0 is max-throughput (no delays between requests)
   *   speed=2 is 2x faster than real-time, etc.
   */
  async run(): Promise<ReplayReport> {
    const requests = this.capture.requests;
    let successes = 0;
    let failures = 0;
    let divergences = 0;

    const startTime = Date.now();

    for (let i = 0; i < requests.length; i++) {
      const req = requests[i];

      // Apply speed-based delay
      if (this.speed > 0 && i > 0) {
        const timeDelta = req.timestamp - requests[i - 1].timestamp;
        if (timeDelta > 0) {
          const delay = timeDelta / this.speed;
          await this.sleep(delay);
        }
      }

      const opStart = Date.now();
      try {
        const actual = await ddbRequest(this.endpoint, req.operation, req.request);
        const opMs = Date.now() - opStart;

        if (actual.status >= 200 && actual.status < 400) {
          successes++;
        } else {
          failures++;
        }

        // Compare against expected response if present
        if (req.expectedResponse) {
          const hasDivergence = this.checkDivergence(req, actual, opMs);
          if (hasDivergence) {
            divergences++;
          }
        }
      } catch (err: any) {
        failures++;
        // Network error — if we expected a response, this is a divergence
        if (req.expectedResponse) {
          divergences++;
          this.reporter.shadowError(req.operation, err);
        }
      }
    }

    const durationMs = Date.now() - startTime;
    const totalOps = requests.length;
    const opsPerSec = durationMs > 0 ? (totalOps / durationMs) * 1000 : 0;

    return {
      totalOps,
      successes,
      failures,
      divergences,
      durationMs,
      opsPerSec,
    };
  }

  /**
   * Compare actual response against the expected response in the capture.
   * Uses DivergenceReporter.compare() to record mismatches.
   * Returns true if a divergence was detected.
   */
  private checkDivergence(
    req: CapturedRequest,
    actual: { status: number; body: unknown },
    actualMs: number,
  ): boolean {
    const expected = req.expectedResponse!;

    // Status code mismatch is always a divergence
    if (actual.status !== expected.status) {
      this.reporter.compare(
        req.operation,
        expected.body,
        actual.body,
        0,
        actualMs,
      );
      return true;
    }

    // Deep-compare response bodies using the reporter
    // We treat expected as "primary" and actual as "shadow" to leverage
    // the existing comparison logic
    const beforeCount = this.reporter.getSummary().divergenceCount;
    this.reporter.compare(
      req.operation,
      expected.body,
      actual.body,
      0,
      actualMs,
    );
    const afterCount = this.reporter.getSummary().divergenceCount;

    return afterCount > beforeCount;
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
}
