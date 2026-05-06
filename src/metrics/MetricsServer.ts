import http from 'http';
import { PrometheusHttpExporter } from 'distributed-core';
import { StoreMetrics } from './StoreMetrics';

/**
 * HTTP server that exposes Prometheus metrics on /metrics
 */
export class MetricsServer {
  private server: http.Server | null = null;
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
    console.log(`[Metrics] Prometheus exporter listening on http://localhost:${this.exporter['port']}/metrics`);
  }

  async stop(): Promise<void> {
    if (this.server) {
      await new Promise<void>((resolve) => {
        this.server!.close(() => resolve());
      });
      this.server = null;
    }
  }

  getMetrics(): StoreMetrics {
    return this.storeMetrics;
  }
}
