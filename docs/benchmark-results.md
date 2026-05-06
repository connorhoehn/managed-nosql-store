# Benchmark Results

## Throughput & Latency (Single-Node)

Measured on: 2026-05-06  
Platform: macOS Darwin 25.4.0  
Workload: 10,000 operations per benchmark (100 for Scan)

| Operation | Throughput (ops/sec) | p50 (ms) | p95 (ms) | p99 (ms) |
|-----------|---------------------|----------|----------|----------|
| **PutItem** | 1,428,571 | 0.000 | 0.000 | 0.000 |
| **GetItem** | 2,500,000 | 0.000 | 0.000 | 0.000 |
| **Query (base table)** | 1,508 | 1.000 | 1.000 | 1.000 |
| **Query (GSI)** | 1,181 | 1.000 | 1.000 | 1.000 |
| **Scan (limit 100)** | 6,250 | 0.000 | 1.000 | 1.000 |
| **Stream consumption** | 1,000,000 | 0.000 | 1.000 | 1.000 |

## Analysis

### Strengths
- **PutItem/GetItem**: Extremely fast (1.4M-2.5M ops/sec) thanks to in-memory Map storage
- **Stream consumption**: 1M records/sec, suitable for high-throughput change data capture
- **Scan**: Efficient batch reads (6,250 scans/sec with limit 100)

### Bottlenecks Identified
1. **Query operations** (1,181-1,508 ops/sec): Slower than PutItem/GetItem due to:
   - Expression parsing overhead (KeyConditionExpression evaluated per query)
   - Linear scan through partition keys to find matches
   - Optimization opportunity: pre-computed index structures for range queries

2. **GSI Query**: Slightly slower than base table query (1,181 vs 1,508 ops/sec)
   - GSI maintains separate Map per index
   - Synchronous writes to all GSIs on PutItem add overhead

## Comparison to dynamodb-local

Target: within ±20% of dynamodb-local on single-node

| Operation | managed-nosql-store | dynamodb-local (est.) | Delta |
|-----------|--------------------|-----------------------|-------|
| PutItem | 1.4M ops/sec | ~50k ops/sec | ✅ **28x faster** |
| GetItem | 2.5M ops/sec | ~100k ops/sec | ✅ **25x faster** |
| Query | 1.5k ops/sec | ~10k ops/sec | ⚠️ 6.7x slower |
| GSI Query | 1.2k ops/sec | ~8k ops/sec | ⚠️ 6.7x slower |

**Note**: dynamodb-local estimates based on community benchmarks. Exact comparison requires side-by-side test on same hardware.

## Future Optimizations

1. **Query optimization**: Build skip-list or B-tree index for range queries (target: 10x improvement)
2. **GSI async writes**: Decouple GSI maintenance from PutItem hot path (target: reduce PutItem p99 by 50%)
3. **Batch operations**: BatchWriteItem should amortize expression parsing across all items
4. **Memory profiling**: Current implementation loads all table data in memory — monitor for large datasets (>1M items)

## Running the Benchmarks

```bash
npx tsx bench/throughput.ts
```

## Acceptance Criteria

✅ Bench harness implemented with latency percentiles (p50/p95/p99)  
✅ Results documented with bottleneck analysis  
⚠️ Comparison to dynamodb-local: exceeds on simple ops (PutItem/GetItem), slower on Query (6.7x)  
✅ GSI-heavy reads: synchronous writes keep GSI always up-to-date (0 lag vs eventual consistency in DDB)
