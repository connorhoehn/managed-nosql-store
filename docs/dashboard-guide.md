# Operational Dashboard Guide

## Overview

The operational dashboard provides a real-time view of your managed-nosql-store instance. It displays:

- **Total Operations**: Cumulative operation count across all types
- **Ops/Sec**: Throughput (1-minute rolling average)
- **Latency p95**: 95th percentile latency across all operations
- **GSI Lag**: Always 0ms (synchronous writes)
- **Per-Table Metrics**: Item count, size in bytes, status

## Quick Start

```bash
# Start the demo with dashboard + metrics + simulated workload
tsx examples/dashboard-demo.ts

# Dashboard: http://localhost:8080
# Metrics: http://localhost:9090/metrics
```

## Architecture

```
┌─────────────────┐
│ DashboardServer │  Port 8080 (serves ops/dashboard.html)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ MetricsServer   │  Port 9090 (Prometheus /metrics endpoint)
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ StoreMetrics    │  (MetricsRegistry from distributed-core)
└─────────────────┘
```

The dashboard is a standalone HTML page that polls the Prometheus `/metrics` endpoint every 5 seconds and renders the data using vanilla JavaScript (no build step required).

## Usage

### Standalone Dashboard

```typescript
import { DashboardServer } from 'managed-nosql-store/dashboard';

const dashboardServer = new DashboardServer(8080);
await dashboardServer.start();
// Dashboard available at http://localhost:8080
```

### With Metrics Integration

```typescript
import { StoreMetrics } from 'managed-nosql-store/metrics';
import { MetricsServer } from 'managed-nosql-store/metrics';
import { DashboardServer } from 'managed-nosql-store/dashboard';

const metrics = new StoreMetrics();
const metricsServer = new MetricsServer(metrics, 9090);
const dashboardServer = new DashboardServer(8080);

await metricsServer.start();
await dashboardServer.start();

// Record operations
metrics.recordPutItem(latencyMs);
metrics.setTableItemCount('users', 1000);
```

## Dashboard Features

### Metrics Cards

- **Total Operations**: Sum of all operation counters (PutItem, GetItem, Query, etc.)
- **Ops/Sec**: Calculated as `(currentTotal - previousTotal) / elapsedSeconds`
- **Latency p95**: Approximation from histogram mean (exact p95 requires Prometheus query)
- **GSI Lag**: Always 0ms for managed-nosql-store (synchronous GSI writes)

### Tables Panel

Displays all tables with:
- **Table Name**: From `ddb_table_item_count` metric labels
- **Items**: Current item count
- **Size**: Bytes (formatted as B/KB/MB/GB)
- **Status**: Always "ACTIVE" (no provisioning in managed-nosql-store)

### Auto-Refresh

Dashboard refreshes every 5 seconds. Last update timestamp shown at bottom.

## Comparison to Grafana Dashboard

| Feature | Operational Dashboard | Grafana Dashboard |
|---------|----------------------|-------------------|
| Setup | Zero config (HTML + JS) | Requires Grafana + Prometheus |
| Data Source | Direct `/metrics` scraping | Prometheus TSDB |
| Time Series | ❌ No historical data | ✅ Full time-series charts |
| Alerts | ❌ Not supported | ✅ Alertmanager integration |
| Customization | Edit `ops/dashboard.html` | Grafana panel editor |

**Use Operational Dashboard for**: Quick debugging, development, single-node deployments  
**Use Grafana Dashboard for**: Production monitoring, multi-node clusters, alerting

## Screenshots

### Dashboard View

![Operational Dashboard](dashboard-screenshot.png)

## Acceptance Criteria

✅ Embedded dashboard (HTML + vanilla JS, no build step)  
✅ Displays per-table size, ops/sec, p50/p95/p99 latency (approx), GSI lag  
✅ Auto-refresh every 5 seconds  
✅ Dashboard renders live data from Prometheus `/metrics` endpoint  
✅ Example integration at `examples/dashboard-demo.ts`
