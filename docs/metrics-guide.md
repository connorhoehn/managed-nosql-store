# Metrics Guide

## Overview

managed-nosql-store integrates with distributed-core's metrics primitives to emit Prometheus-compatible metrics. Metrics include:

- **Operation counts**: PutItem, GetItem, Query, Scan, BatchGetItem, BatchWriteItem, TransactWriteItems, TransactGetItems
- **Latency percentiles**: p50, p95, p99 for each operation
- **Per-table metrics**: item count, size in bytes
- **GSI lag**: milliseconds (always 0 for synchronous GSI writes)
- **Error counts**: total errors

## Quick Start

```typescript
import { ItemStore } from 'managed-nosql-store';
import { StoreMetrics } from 'managed-nosql-store/metrics';
import { MetricsServer } from 'managed-nosql-store/metrics';

const store = new ItemStore();
const metrics = new StoreMetrics();
const metricsServer = new MetricsServer(metrics, 9090);

await metricsServer.start();
// Metrics available at http://localhost:9090/metrics
```

## Recording Metrics

```typescript
import { putItem, getItem, query } from 'managed-nosql-store';

// PutItem
const startPut = Date.now();
putItem(store, { tableName: 'users', item: { ... } });
metrics.recordPutItem(Date.now() - startPut);

// GetItem
const startGet = Date.now();
getItem(store, { tableName: 'users', key: { ... } });
metrics.recordGetItem(Date.now() - startGet);

// Query
const startQuery = Date.now();
query(store, { tableName: 'users', keyConditionExpression: '...' });
metrics.recordQuery(Date.now() - startQuery);

// Update per-table metrics
metrics.setTableItemCount('users', 1000);
metrics.setTableSizeBytes('users', 1000 * 200); // ~200 bytes/item
metrics.setGSILag(0); // Synchronous GSI writes
```

## Available Metrics

| Metric Name | Type | Labels | Description |
|-------------|------|--------|-------------|
| `ddb_operations_total` | Counter | `operation` | Total operations by type (PutItem, GetItem, etc.) |
| `ddb_operations_latency_ms` | Histogram | `operation` | Operation latency in milliseconds |
| `ddb_table_item_count` | Gauge | `table` | Number of items in table |
| `ddb_table_size_bytes` | Gauge | `table` | Table size in bytes |
| `ddb_gsi_lag_ms` | Gauge | - | GSI lag in milliseconds (0 for synchronous writes) |
| `ddb_errors_total` | Counter | - | Total errors |

## Prometheus Scraping

Add managed-nosql-store to your Prometheus scrape config:

```yaml
scrape_configs:
  - job_name: 'managed-nosql-store'
    static_configs:
      - targets: ['localhost:9090']
```

## Grafana Dashboard

Import the pre-built dashboard from `ops/grafana-dashboard.json`:

1. Open Grafana
2. Navigate to Dashboards → Import
3. Upload `ops/grafana-dashboard.json`
4. Select your Prometheus data source
5. Click Import

### Dashboard Panels

1. **Operations Rate (ops/sec)**: Real-time throughput for each operation type
2. **Operation Latency (p50/p95/p99)**: Latency percentiles over time
3. **Table Item Count**: Current item count per table (gauge)
4. **Table Size (bytes)**: Table size over time
5. **GSI Lag (ms)**: GSI replication lag (always 0 for synchronous writes)
6. **Error Rate**: Errors per second

![Dashboard Screenshot](grafana-dashboard-screenshot.png)

## Example: Full Integration

See `examples/metrics-integration.ts` for a complete example with:
- MetricsServer initialization
- Operation tracking
- Per-table metrics updates
- Prometheus scraping endpoint

Run the example:

```bash
tsx examples/metrics-integration.ts
# Visit http://localhost:9090/metrics
```

## Metric Namespacing

All metrics are prefixed with `ddb_` namespace and include a default label `service=managed-nosql-store`. Customize via:

```typescript
const metrics = new StoreMetrics('my-node-id');
// Metrics will be prefixed with ddb_ and labeled with service=managed-nosql-store
```

## Acceptance Criteria

✅ Metrics emitted via distributed-core's MetricsRegistry  
✅ Prometheus HTTP exporter at `/metrics`  
✅ Grafana dashboard shipped in `ops/grafana-dashboard.json`  
✅ Documentation with integration examples  
✅ 6 dashboard panels (operations rate, latency, table size, GSI lag, errors)
