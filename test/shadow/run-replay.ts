import { writeFileSync } from 'fs';
import { parseCaptureFile, validateCapture } from './TrafficCapture';
import { ReplayRunner, ReplayReport } from './ReplayRunner';
import { DivergenceReporter } from './DivergenceReporter';

interface CliArgs {
  capture: string;
  endpoint: string;
  speed: number;
  report?: string;
}

function parseArgs(argv: string[]): CliArgs {
  const args: CliArgs = {
    capture: '',
    endpoint: 'http://localhost:8000',
    speed: 0,
  };

  for (let i = 2; i < argv.length; i++) {
    switch (argv[i]) {
      case '--capture':
        args.capture = argv[++i];
        break;
      case '--endpoint':
        args.endpoint = argv[++i];
        break;
      case '--speed':
        args.speed = parseFloat(argv[++i]);
        break;
      case '--report':
        args.report = argv[++i];
        break;
      default:
        console.error(`Unknown argument: ${argv[i]}`);
        process.exit(1);
    }
  }

  if (!args.capture) {
    console.error('Usage: run-replay --capture <path> [--endpoint <url>] [--speed <number>] [--report <path>]');
    process.exit(1);
  }

  return args;
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv);

  console.log(`Replay configuration:`);
  console.log(`  Capture file: ${args.capture}`);
  console.log(`  Endpoint:     ${args.endpoint}`);
  console.log(`  Speed:        ${args.speed === 0 ? 'max-throughput' : `${args.speed}x`}`);
  console.log('');

  // Parse and validate capture file
  const capture = await parseCaptureFile(args.capture);
  const validationErrors = validateCapture(capture);

  if (validationErrors.length > 0) {
    console.error('Capture file validation errors:');
    for (const err of validationErrors) {
      console.error(`  - ${err}`);
    }
    process.exit(1);
  }

  console.log(`Loaded ${capture.requests.length} operations from ${capture.metadata.source}`);
  console.log(`Captured at: ${capture.metadata.capturedAt}`);
  console.log('');

  // Set up reporter and runner
  const logPath = args.report
    ? args.report.replace(/\.json$/, '-divergences.jsonl')
    : '/tmp/replay-divergences.jsonl';

  const reporter = new DivergenceReporter(logPath);
  const runner = new ReplayRunner({
    primaryEndpoint: args.endpoint,
    captureFile: capture,
    speed: args.speed,
    divergenceReporter: reporter,
  });

  // Execute replay
  console.log('Starting replay...');
  const report = await runner.run();

  // Print summary
  console.log('');
  console.log('=== Replay Summary ===');
  console.log(`  Total ops:    ${report.totalOps}`);
  console.log(`  Successes:    ${report.successes}`);
  console.log(`  Failures:     ${report.failures}`);
  console.log(`  Divergences:  ${report.divergences}`);
  console.log(`  Duration:     ${report.durationMs}ms`);
  console.log(`  Throughput:   ${report.opsPerSec.toFixed(1)} ops/sec`);

  const divergenceRate = report.totalOps > 0 ? report.divergences / report.totalOps : 0;
  console.log(`  Divergence rate: ${(divergenceRate * 100).toFixed(2)}%`);
  console.log('');

  // Write full report if requested
  if (args.report) {
    const fullReport = {
      ...report,
      divergenceRate,
      metadata: capture.metadata,
      shadowStats: reporter.getSummary(),
    };
    writeFileSync(args.report, JSON.stringify(fullReport, null, 2));
    console.log(`Full report written to: ${args.report}`);
  }

  // Exit code based on divergence rate
  if (divergenceRate > 0.05) {
    console.log('FAIL: Divergence rate exceeds 5%');
    process.exit(1);
  } else {
    console.log('PASS: Divergence rate within acceptable threshold');
    process.exit(0);
  }
}

main().catch((err) => {
  console.error('Fatal error:', err.message);
  process.exit(1);
});
