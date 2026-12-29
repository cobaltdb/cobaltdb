# Benchmarks

## Running Benchmarks

```bash
# Run the bounded regression gate used for releases
./scripts/benchmark-gate.sh

# Compare against a saved baseline if benchstat is installed
BASELINE=artifacts/benchmarks/bench-main.txt ./scripts/benchmark-gate.sh

# Run full benchmark suite (safe, bounded memory)
go test ./test/ -run=^$ -bench=BenchmarkFullSuite -benchtime=500ms -benchmem

# Run specific benchmark groups
go test ./test/ -run=^$ -bench="BenchmarkFullSuite/Select" -benchtime=500ms -benchmem
go test ./test/ -run=^$ -bench="BenchmarkFullSuite/Join" -benchtime=500ms -benchmem

# Run BTree benchmarks (pkg/btree's tests use the in-memory tree unless
# COBALTDB_PAGED_TREES=1; the engine uses paged trees by default)
go test ./pkg/btree/ -bench=. -benchtime=1s -benchmem

# Run storage benchmarks
go test ./pkg/storage/ -bench=. -benchtime=1s -benchmem

# Run parser benchmarks
go test ./pkg/query/ -bench=. -benchtime=1s -benchmem
```

## Regression Gate

`scripts/benchmark-gate.sh` is the canonical bounded benchmark entrypoint for
release qualification. It runs a representative subset across SQL execution,
parser, B-tree, storage, WAL, concurrent writer paths, and write latency under
background readers.

Default settings:

- `BENCHTIME=500ms`
- `COUNT=5`
- output: `artifacts/benchmarks/bench-<timestamp>.txt`

Recommended release flow:

```bash
# 1. Capture or reuse the baseline from the target branch.
git checkout main
./scripts/benchmark-gate.sh artifacts/benchmarks
cp artifacts/benchmarks/bench-*.txt artifacts/benchmarks/bench-main.txt

# 2. Run the candidate and compare.
git checkout -
BASELINE=artifacts/benchmarks/bench-main.txt ./scripts/benchmark-gate.sh artifacts/benchmarks
```

Gate policy:

- Investigate any statistically significant `benchstat` regression above 10%
  in `ns/op` or `B/op`.
- Treat regressions above 20% in core paths as release blockers unless a
  deliberate tradeoff is documented.
- Track `BenchmarkWriteLatencyUnderReaders` `p95_ms` and `p99_ms` whenever
  catalog locking or transaction scheduling changes.
- Do not compare runs across different machines, CPU governors, Go versions, or
  `GOMAXPROCS` values.
- Keep `CacheSize` values as page counts. `1024` means 1024 pages, not bytes
  (the engine's default is 32768 pages, 128 MiB).

## Results

### Current Snapshot (2026-12-29, v0.20.1)

Measured with `GOMAXPROCS=4 ./scripts/benchmark-gate.sh` (`BENCHTIME=500ms`,
`COUNT=5`, representative 5th-run sample shown) on `linux/amd64`, Go `1.26.10`,
AMD Ryzen 7 PRO 6850H. Run with `BASELINE=...` and `benchstat` for release
gating.

#### Storage & Buffer Pool (`pkg/storage`)

| Benchmark | ns/op | B/op | allocs/op |
|---|---|---|---|
| `BufferPoolGetPage` | 22.47 ns | 0 | 0 |
| `BufferPoolNewPage` | 725.0 ns | 4,296 | 5 |
| `WALAppend` (fsync) | 9.59 ms | 0 | 0 |
| `WALAppendBatch` | 2.09 µs | 640 | 10 |

#### B-Tree (`pkg/btree`)

| Benchmark | ns/op | B/op | allocs/op |
|---|---|---|---|
| `Put` / `BTreePut` | 599.0 / 887.7 ns | 331 / 391 | 1 / 5 |
| `Get` / `BTreeGet` | 83.0 / 183.3 ns | 15 / 39 | 1 / 2 |
| `Scan` / `BTreeScan` | 216.7 / 78.3 µs | 65,412 / 92,630 | 1,003 / 15 |

#### Lexer & Parser (`pkg/query`)

| Benchmark | ns/op | B/op | allocs/op |
|---|---|---|---|
| `LexerTokenize` | 983.2 ns | 56 | 7 |
| `ParseInsert` | 3.18 µs | 2,928 | 16 |
| `ParseSelect` | 6.19 µs | 3,128 | 29 |
| `ParseComplexSelect` | 25.96 µs | 16,368 | 105 |

#### SQL Engine (`pkg/engine`, in-memory unless noted)

| Benchmark | Latency / Throughput | B/op | allocs/op |
|---|---|---|---|
| `ExecInsert` | 26.31 µs/op | 3,678 | 66 |
| `ExecSelect` | 1.28 ms/op | 515,096 | 2,136 |
| `ExecSelectIndexed` | 25.64 µs/op | 8,539 | 117 |
| `TransactionCommit` | 42.06 µs/op | 5,176 | 84 |
| `PreparedStatement` | 49.83 µs/op | 5,836 | 108 |
| `WriteLatencyUnderReaders` (0 readers) | 41,041 writes/s (p95 0.036 ms, p99 0.056 ms) | 3,439 | 66 |
| `WriteLatencyUnderReaders` (4 readers) | 5,778 writes/s (p95 0.884 ms, p99 2.354 ms) | 49,868 | 533 |
| `WriteLatencyUnderReaders` (16 readers) | 2,237 writes/s (p95 1.453 ms, p99 3.613 ms) | 333,922 | 3,438 |
| `WriteLatencyUnderOrderedReaders` (4 readers) | 7,284 writes/s (p95 0.492 ms, p99 0.974 ms) | 92,939 | 1,110 |
| `WriteLatencyUnderOrderedReaders` (16 readers) | 2,526 writes/s (p95 1.855 ms, p99 4.458 ms) | 147,679 | 1,770 |
| `ConcurrentWriters` (disk, 1 / 2 / 4 / 8 workers) | 88,744 / 128,868 / 152,939 / 138,731 ops/s | — | — |

> **Historical (March-April 2026).** These figures were measured before tables and indexes became disk-paged B+trees, before row locks and before WAL group commit; the B-tree rows are for the in-memory tree implementation. Re-run `scripts/benchmark-gate.sh` for current numbers.

### B-Tree Core Operations

| Operation | Latency | Throughput | Allocs/op |
|-----------|---------|------------|-----------|
| **PUT** | 641 ns | **1.56M ops/sec** | 4 |
| **PUT (Sequential)** | 694 ns | **1.44M ops/sec** | 5 |
| **GET (Point Lookup)** | 64 ns | **15.7M ops/sec** | 1 |
| **UPDATE** | 153 ns | **6.5M ops/sec** | 4 |
| **DELETE** | 197 ns | **5.1M ops/sec** | 4 |
| **SCAN (1K range)** | 270 µs | 3.7K ops/sec | 2044 |

### SQL Engine Performance (10K rows)

| Operation | Latency | Allocs/op | Detail |
|-----------|---------|-----------|--------|
| **INSERT** | 2.0 µs | 17 | Single row with SQL parsing |
| **INSERT Batch (100)** | 4.1 ms | 1837 | In transaction |
| **Point Lookup** | 2.1 µs | 27 | WHERE id = ? (indexed) |
| **Full Scan (1K)** | 598 µs | 12,808 | Custom fast decoder |
| **Full Scan (10K)** | 8.8 ms | 129,888 | Custom fast decoder |
| **WHERE (10K)** | 10.3 ms | 124,787 | Expression evaluation |
| **ORDER BY (10K)** | 7.6 ms | 129,894 | Sort + scan |
| **LIMIT 100 OFFSET 1K** | 3.7 ms | 31,985 | Early termination |
| **SUM/AVG (10K)** | 3.9–4.4 ms | 20,128 | Byte-level fast path |
| **COUNT(*) (10K)** | 3.4 ms | 20,125 | Skip row decode |
| **GROUP BY (10K)** | 8.9 ms | 130,241 | Full decode + grouping |
| **HAVING (10K)** | 9.4 ms | 150,055 | GROUP BY + filter |
| **Inner JOIN (1K)** | 700 µs | 11,782 | Hash join |
| **Inner JOIN (10K)** | 9.6 ms | 137,102 | Hash join |
| **Left JOIN (10K)** | 8.8 ms | 141,102 | Hash join |
| **3-Way JOIN (1K×3)** | 1.7 ms | 29,580 | Hash join |
| **Window RowNumber (10K)** | 10.0 ms | 139,671 | OVER (ORDER BY) |
| **Simple CTE** | 584 µs | 9,804 | View-based resolution |
| **Recursive CTE** | 3.6 µs | 32 | 1000 nodes |
| **UPDATE (single)** | 2.2 µs | 24 | WHERE id = ? |
| **UPDATE (bulk 10K)** | 9.2 ms | 105,240 | WHERE condition |
| **DELETE (single)** | 4.0 µs | 54 | WHERE id = ? |
| **DELETE (bulk 1K)** | 998 µs | 12,651 | WHERE condition |
| **Transaction** | 347 µs | 49 | Single statement |
| **Rollback** | 167 µs | 1,805 | 100 statements |
| **Concurrent Read (×20)** | 669 ns | 20 | Parallel goroutines |
| **Concurrent Write (×10)** | 2.7 µs | 14 | Parallel goroutines |
| **Index vs No Index** | 458 µs vs 8.7 ms | — | **19× faster** |

### Parser & Storage

| Component | Operation | Latency | Throughput |
|-----------|-----------|---------|------------|
| **SQL Parser** | Parse SELECT | 826 ns | **1.2M ops/sec** |
| **SQL Parser** | Parse INSERT | 1.0 µs | 960K ops/sec |
| **SQL Parser** | Parse Complex | 4.7 µs | 214K ops/sec |
| **Lexer** | Tokenize | 499 ns | **2.0M ops/sec** |
| **Buffer Pool** | Get Page (hit) | 27 ns | **36.5M ops/sec** |
| **Buffer Pool** | New Page | 678 ns | 1.5M ops/sec |
| **Memory Backend** | Write 4KB | 112 ns | 8.9M ops/sec |
| **Memory Backend** | Read 4KB | 34 ns | 29.4M ops/sec |
| **WAL** | Append | 192 µs | 5.2K ops/sec |
| **VersionedRow Decode** | Fast decoder | 204 ns | **4.9M ops/sec** |
| **VersionedRow Decode** | json.Unmarshal | 1,051 ns | 951K ops/sec |

### Key Optimizations

| Optimization | Before | After | Speedup |
|-------------|--------|-------|---------|
| Custom VersionedRow decoder | 1,051 ns | 204 ns | **5.2×** |
| SUM/AVG byte-level fast path | 14 ms | 3.9 ms | **3.6×** |
| LIMIT/OFFSET early termination | 17 ms | 3.7 ms | **4.6×** |
| Hash join key (strconv vs fmt) | 12 ms | 9.6 ms | **1.3×** |
| MemoryBackend capacity reuse | 64 MB/op | 12 B/op | **5,300,000×** |

## Test Environment

- **CPU:** AMD Ryzen 9 9950X3D (16-Core)
- **Go:** 1.26
- **OS:** Windows 11
- **Mode:** In-memory (no disk I/O)

## Test Coverage (verified 2026-04-30)

| Package | Coverage | Package | Coverage |
|---------|----------|---------|----------|
| `pkg/pool` | 98.0% | `pkg/auth` | 96.8% |
| `pkg/fdw` | 96.7% | `pkg/metrics` | 96.4% |
| `pkg/advisor` | 95.8% | `pkg/wire` | 94.7% |
| `pkg/protocol` | 94.2% | `pkg/logger` | 94.3% |
| `pkg/optimizer` | 93.8% | `pkg/txn` | 93.4% |
| `pkg/security` | 93.2% | `pkg/btree` | 92.7% |
| `pkg/backup` | 92.0% | `pkg/replication` | 92.2% |
| `pkg/wasm` | 91.5% | `pkg/query` | 91.4% |
| `pkg/server` | 91.4% | `pkg/parallel` | 91.2% |
| `pkg/engine` | 90.9% | `pkg/catalog` | 90.4% |
| `pkg/cache` | 90.9% | `pkg/audit` | 90.3% |
| `pkg/storage` | 90.9% |  |  |

> **24/24 `pkg` packages above 90% coverage.** 7,100+ test functions across 600+ test files.

## Notes

- In-memory benchmarks show best-case performance
- Disk persistence adds ~20-40% overhead
- Index lookup is used automatically for WHERE clause optimizations
- Hash join is used for equality JOIN conditions
- CacheSize is in **pages** (not bytes): 1024 = 4MB, 2048 = 8MB; the default 32768 = 128 MiB
