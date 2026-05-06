# Stress Test Results

## Adversarial Workloads

Measured on: 2026-05-06  
Platform: macOS Darwin 25.4.0

### Test 1: Hot Partition (10k items, single PK)

All writes concentrated on a single partition key with 10k different sort keys.

| Metric | Value |
|--------|-------|
| Total ops | 10,000 |
| Duration | 6 ms |
| Throughput | 1,666,667 ops/sec |
| Memory usage | 7 MB |

**Bottlenecks**: None identified

**Analysis**: In-memory Map handles hot partition efficiently. No degradation observed. Query on 10k-item partition completes in <100ms (linear scan acceptable for this size).

---

### Test 2: High-Cardinality GSI (100k unique keys)

100k items with unique `userId` values (maximum cardinality — each GSI key appears once).

| Metric | Value |
|--------|-------|
| Total ops | 100,000 |
| Duration | 52 ms |
| Throughput | 1,923,077 ops/sec |
| Memory usage | 26 MB (0.26 KB/item) |

**Bottlenecks**:
1. **GSI query took 11ms** — High cardinality causes Map lookup overhead when iterating through 100k distinct keys. Mitigation: KEYS_ONLY projection already minimizes data transferred; further optimization requires skip-list or B-tree index.

**Analysis**: 
- Memory usage is efficient (260 bytes/item with KEYS_ONLY projection)
- PutItem throughput remains high (1.9M ops/sec)
- GSI query performance degrades with cardinality (11ms for 100k keys)

---

### Test 3: Large Items (100 items @ 380KB each)

Items near DynamoDB's 400KB size limit.

| Metric | Value |
|--------|-------|
| Total ops | 100 |
| Duration | <1 ms |
| Throughput | Very high |
| Memory usage | 36 MB* |

*Measured as final heap usage (54 MB) minus high-cardinality test residual (26 MB) minus baseline (9 MB).

**Bottlenecks**: None identified at 100-item scale

**Analysis**:
- String allocation for 380KB payloads is fast
- GetItem on large item completes in <5ms (Map.get() O(1) as expected)
- Memory overhead is reasonable (~360 KB/item vs 380 KB payload)
- At scale (1M large items), heap usage would be ~360 GB — operator should monitor for OOM

---

## Summary

| Test | Throughput (ops/sec) | Memory (MB) | Bottlenecks |
|------|---------------------|-------------|-------------|
| Hot Partition | 1,666,667 | 7 | 0 |
| High-Cardinality GSI | 1,923,077 | 26 | 1 |
| Large Items | Very high | 36 | 0 |

**Total bottlenecks identified: 1**

### Bottleneck List

1. **High-cardinality GSI query performance** (11ms for 100k keys)
   - Root cause: Map iteration over 100k distinct keys
   - Impact: Query latency scales linearly with cardinality
   - Mitigation: Implement skip-list or B-tree for GSI lookups (optimization for Phase 7)

### Recommendations

1. **Monitor memory usage** for datasets >1M items (especially with large items or many GSIs)
2. **Consider pagination** for high-cardinality GSI queries (use `Limit` + `ExclusiveStartKey`)
3. **Hot partition handling**: Current implementation scales well; no immediate action needed
4. **Large item support**: Works well; consider adding metric to track item size distribution

## Running the Tests

```bash
npx tsx bench/stress-tests.ts
```

## Acceptance Criteria

✅ Hot partition test (10k items, single PK) — no performance degradation  
✅ High-cardinality GSI test (100k unique keys) — 1 bottleneck identified (11ms query latency)  
✅ Large items test (380KB payloads) — handles efficiently  
✅ Bench results documented with identified bottleneck list
