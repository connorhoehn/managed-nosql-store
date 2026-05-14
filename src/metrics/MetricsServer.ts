import { PrometheusHttpExporter } from 'distributed-core';
import { StoreMetrics } from './StoreMetrics';

/**
 * HTTP server that exposes Prometheus metrics on /metrics.
 *
 * Wraps distributed-core's `PrometheusHttpExporter`. All metrics flow
 * through the `StoreMetrics` → `MetricsRegistry` → exporter pipeline;
 * there is no secondary in-memory store.
 *
 * Usage:
 *   const srv = new MetricsServer(storeMetrics, 9090);
 *   await srv.start();
 *   // scrape at http://host:9090/metrics
 *   await srv.stop();
 */
export class MetricsServer {
  private exporter: PrometheusHttpExporter;
  private storeMetrics: StoreMetrics;

  constructor(storeMetrics: StoreMetrics, port = 9090) {
    this.storeMetrics = storeMetrics;
    this.exporter = new PrometheusHttpExporter(storeMetrics.getRegistry(), {
      port,
      path: '/metrics',
    });
  }

  async start(): Promise<void> {
    await this.exporter.start();
    console.log(`[Metrics] Prometheus exporter listening on http://localhost:${this.exporter.port}/metrics`);
  }

  async stop(): Promise<void> {
    await this.exporter.stop();
  }

  /** The actual bound port. Populated after `start()` resolves. */
  get port(): number {
    return this.exporter.port;
  }

  getMetrics(): StoreMetrics {
    return this.storeMetrics;
  }
}
