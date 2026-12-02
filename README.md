# 🔷 CobaltDB

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.25+-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go Version">
  <img src="https://img.shields.io/badge/Release-v0.6.0_%2B_unreleased-blue?style=for-the-badge" alt="Version">
  <img src="https://img.shields.io/badge/MySQL-8.4_compatible-4479A1?style=for-the-badge&logo=mysql&logoColor=white" alt="MySQL 8.4 compatible">
  <img src="https://img.shields.io/badge/License-MIT-green?style=for-the-badge" alt="License">
  <img src="https://img.shields.io/badge/CGO-Free-ff6b6b?style=for-the-badge" alt="Zero CGO">
  <img src="https://img.shields.io/badge/Production-Candidate-yellow?style=for-the-badge" alt="Production Candidate">
  <a href="https://goreportcard.com/report/github.com/cobaltdb/cobaltdb"><img src="https://goreportcard.com/badge/github.com/cobaltdb/cobaltdb?style=for-the-badge" alt="Go Report Card"></a>
  <a href="https://bestpractices.coreinfrastructure.org/projects/"><img src="https://img.shields.io/badge/Security-Reviewed-2ea44f?style=for-the-badge" alt="Security Reviewed"></a>
</p>

<p align="center">
  <b>⚡ The Modern SQL Database Engine — Embedded or Standalone Server</b><br>
  <i>MySQL 8.4 Protocol &amp; SQL · Disk-Paged Storage · ACID · Row Locks · JSON · Encryption · Replication · Pure Go</i>
</p>

---

## 🚀 Two Modes, One Database

CobaltDB runs in two modes — use it as an **embedded library** inside your Go application, or deploy it as a **standalone database server** that any MySQL client can connect to.

```
┌─────────────────────────────────────────────────────────┐
│                     CobaltDB                            │
│                                                         │
│  ┌─────────────┐           ┌───────────────────────┐    │
│  │ Embedded    │           │ Standalone Server     │    │
│  │ (Go Library)│           │ (MySQL Protocol)      │    │
│  │             │           │                       │    │
│  │ db.Query()  │           │ mysql -h host -P 4200 │    │
│  │ db.Exec()   │           │ Any MySQL client/ORM  │    │
│  └─────────────┘           └───────────────────────┘    │
└─────────────────────────────────────────────────────────┘
```

### Comparison

| Feature | CobaltDB | PostgreSQL | MySQL | SQLite |
|---------|----------|------------|-------|--------|
| **Deployment** | Embedded + Server | Server only | Server only | Embedded only |
| **Protocol** | MySQL wire protocol | PostgreSQL | MySQL | C API |
| **Language** | Pure Go (Zero CGO) | C | C/C++ | C |
| **Query Language** | SQL + JSON | SQL + JSON | SQL + JSON | SQL |
| **Encryption at Rest** | ✅ AES-256-GCM | Plugin | Plugin | ❌ |
| **WAL Encryption** | ✅ Built-in | ❌ | ❌ | ❌ |
| **TLS** | ✅ TLS 1.2+ | ✅ | ✅ | ❌ |
| **Replication** | ✅ Master-Slave | ✅ | ✅ | ❌ |
| **Row Locks** | ✅ InnoDB-style waits + deadlock detection | ✅ | ✅ | ❌ (database lock) |
| **Row-Level Security** | ✅ Policy-based | ✅ | ❌ | ❌ |
| **Audit Logging** | ✅ Encrypted | Plugin | Plugin | ❌ |
| **Vector Search** | ✅ HNSW | pgvector | ❌ | ❌ |
| **Temporal Queries** | ✅ AS OF | ✅ | ❌ | ❌ |
| **Zero Dependencies** | ✅ | ❌ | ❌ | ✅ |
| **Cross-Compile** | ✅ Any OS/Arch | ❌ | ❌ | CGO needed |
| **Single Binary** | ✅ | ❌ | ❌ | Library |

---

## 📦 Installation

```bash
go get github.com/cobaltdb/cobaltdb
```

**Requirements:** Go 1.25+ (`toolchain go1.26.5`) · Zero CGO runtime dependency

### Verification and Security Checks

Run core checks locally:

```bash
make verify
```

Run full security/concurrency gate (requires CGO toolchain and `gcc` for race detector):

```bash
make verify-security
```

If tool commands are missing locally, install:

```bash
go install golang.org/x/vuln/cmd/govulncheck@latest
go install github.com/securego/gosec/v2/cmd/gosec@latest
go install github.com/golangci/golangci-lint/cmd/golangci-lint@latest
```

---

## ⚡ Quick Start

### 1. Server Mode — Connect with MySQL-Compatible Clients

```bash
# Start CobaltDB server
./cobaltdb-server -mysql-addr 127.0.0.1:3307 -admin-pass "StrongPass123!" -data ./data

# Connect with standard MySQL client
mysql -h 127.0.0.1 -P 3307 -u admin -p
```

```sql
mysql> CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT);
mysql> INSERT INTO users VALUES (1, 'Alice', 'alice@example.com');
mysql> SELECT * FROM users;
+----+-------+-------------------+
| id | name  | email             |
+----+-------+-------------------+
|  1 | Alice | alice@example.com |
+----+-------+-------------------+
```

> The server reports itself as MySQL `8.4.6-CobaltDB` and follows MySQL 8.4's
> SQL semantics (see [MySQL 8.4 Compatibility](#-mysql-84-compatibility)).
> Start it with `-multi-database` to keep each `CREATE DATABASE` / `USE`
> database separate, as applications that create their own schema expect.

**Server features:** MySQL protocol (`caching_sha2_password` and `mysql_native_password`, TLS with an auto-generated certificate, prepared statements and cursors, multi-statements, `LOAD DATA LOCAL`, `KILL`, `SHOW PROCESSLIST`), accounts with Argon2id hashes and table-level grants, connection pooling, rate limiting, circuit breaker, health checks, encrypted tamper-evident audit logging, and master-slave replication.

**Production note:** CobaltDB is a production-oriented single-node database candidate. Use TLS for non-loopback wire access, keep the MySQL listener private or disabled, and do not treat replication as automatic HA/failover infrastructure. Replication plaintext is now limited to syntactic loopback endpoints for local development; non-loopback replication requires authenticated TLS, with optional mutual TLS and `SSLServerName` certificate-name override on replicas.

### 2. Embedded Mode — Use as a Go Library

```go
import "github.com/cobaltdb/cobaltdb/pkg/engine"

db, _ := engine.Open(":memory:", &engine.Options{InMemory: true})
defer db.Close()

ctx := context.Background()
db.Exec(ctx, `CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT UNIQUE,
    metadata JSON
)`)

db.Exec(ctx, "INSERT INTO users VALUES (?, ?, ?, ?)",
    1, "Alice", "alice@example.com", `{"role": "admin"}`)

rows, _ := db.Query(ctx, `SELECT name, JSON_EXTRACT(metadata, '$.role') FROM users`)
```

> Zero CGO, zero dependencies. Import and use — no external server needed.

### CLI Mode

```bash
# Interactive shell
./cobaltdb-cli -path ./mydb.db

# Execute SQL directly
./cobaltdb-cli -memory "SELECT * FROM users"

# Server mode uses the MySQL protocol
mysql -h 127.0.0.1 -P 3307 -u admin -p
```

### Docker Mode

```bash
# Start with Docker Compose (includes Prometheus + Grafana monitoring)
export COBALTDB_ADMIN_PASSWORD='change-this-before-production'
export GRAFANA_ADMIN_PASSWORD='change-this-too'
docker compose up -d

# Or run standalone
docker build -t cobaltdb .
docker run -d \
  -p 4200:4200 \
  -p 3307:3307 \
  -p 8420:8420 \
  -e COBALTDB_ADMIN_PASSWORD='change-this-before-production' \
  -e COBALTDB_ALLOW_CLEARTEXT_AUTH=true \
  -v cobaltdb_data:/data/cobaltdb \
  cobaltdb

# Connect to containerized database
mysql -h 127.0.0.1 -P 3307 -u admin -p
```

See [DOCKER.md](DOCKER.md) for detailed Docker setup instructions.

---

## 🌍 Multi-Language SDKs

CobaltDB speaks a tested subset of the MySQL wire protocol. Use standard MySQL
drivers for validated workflows, and run the compatibility checks for each
production driver or ORM.

### Go (Embedded)
```go
import (
    "database/sql"
    _ "github.com/cobaltdb/cobaltdb/sdk/go"  // register driver
)

db, _ := sql.Open("cobaltdb", "file://./data/mydb.cb?cache=1024")
db.Exec("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
db.Exec("INSERT INTO users VALUES (?, ?)", 1, "Alice")
```

### Go (Network Client)
```go
import "database/sql"
import _ "github.com/go-sql-driver/mysql"

db, _ := sql.Open("mysql", "admin@tcp(127.0.0.1:3307)/")
rows, _ := db.Query("SELECT * FROM users")
```

### Python
```python
import cobaltdb  # sdk/python

conn = cobaltdb.connect(host='127.0.0.1', port=3307, user='admin')
cursor = conn.execute("SELECT * FROM users")
for row in cursor.fetchall():
    print(row)
```

### Node.js
```javascript
const cobaltdb = require('./sdk/js');

const conn = await cobaltdb.connect({ host: '127.0.0.1', port: 3307 });
const [rows] = await conn.execute('SELECT * FROM users');
console.log(rows);
```

### Java
```java
import com.cobaltdb.sdk.CobaltDB;

Connection conn = CobaltDB.connect("127.0.0.1", 3307, "admin", "");
ResultSet rs = conn.createStatement().executeQuery("SELECT * FROM users");
```

### MySQL CLI
```bash
mysql -h 127.0.0.1 -P 3307 -u admin -e "SELECT * FROM users"
```

See [docs/MYSQL_COMPATIBILITY.md](docs/MYSQL_COMPATIBILITY.md) before relying on
a specific ORM or advanced MySQL protocol feature in production.

---

## 🐬 MySQL 8.4 Compatibility

The goal is that a MySQL 8.4 client, ORM or application works unchanged.
Results, types, warnings and error codes are compared side by side with a
real MySQL 8.4 server, and differences are fixed in the engine rather than
documented away.

**SQL semantics followed:** `sql_mode` (strict by default, `NO_ZERO_DATE`,
`NO_BACKSLASH_ESCAPES`, `ANSI_QUOTES`, `PIPES_AS_CONCAT`, ...), collations
(`utf8mb4_bin`, `*_general_ci`, `*_unicode_ci`, `utf8mb4_0900_ai_ci`,
Turkish), exact DECIMAL arithmetic, MySQL's number/string comparison and
conversion rules, JSON in MySQL's canonical form, date and time functions on
MySQL's calendar, warnings (`SHOW WARNINGS`) and MySQL error codes and
messages (1062, 1452, 1213, 1205, 1292, 3819, ...).

**Statements:** stored procedures and functions (variables, cursors,
handlers, `SIGNAL`, `GET DIAGNOSTICS`), triggers, events, views (updatable,
`WITH CHECK OPTION`), recursive CTEs, window functions with frames,
`JSON_TABLE`, `LATERAL`, generated columns, functional and invisible
indexes, `CHECK` constraints, foreign keys with InnoDB's rules, partitioning,
`ALTER TABLE` with MySQL's action order, `INSERT ... ON DUPLICATE KEY
UPDATE`, `REPLACE`, multi-table `UPDATE`/`DELETE`, `LOAD DATA`, `SELECT ...
INTO OUTFILE`, XA transactions, `LOCK TABLES`, `FLUSH TABLES WITH READ LOCK`,
named locks, temporary tables, `PREPARE`/`EXECUTE`, `information_schema` and
the `SHOW` family, with `SHOW CREATE TABLE` printed in MySQL 8's form.

**Tested during development against:** the `mysql` 8.4 client and
`mysqldump --single-transaction --routines --triggers --events` (a dump of
CobaltDB restored into both MySQL and a fresh CobaltDB); go-sql-driver, mysql2 + Sequelize,
Prisma, TypeORM, Django, SQLAlchemy, Laravel, Rails ActiveRecord, Doctrine,
Hibernate, Connector/J and EF Core (Pomelo); sysbench OLTP; and full
installs of WordPress, Drupal, Joomla, MediaWiki, Nextcloud, Gitea,
Mattermost, Redmine, Ghost, Keycloak, PrestaShop, Moodle, Matomo, Grafana,
Zabbix, Directus, Mautic, BookStack, Snipe-IT and Vaultwarden, whose tables
and data were compared with the same install on MySQL.

**Known differences:**

- Isolation is read committed with lost-update prevention; there is no
  repeatable read, except for transactions started `WITH CONSISTENT
  SNAPSHOT`, whose reads see one snapshot. `SERIALIZABLE` is refused.
- `INTEGER` is 64-bit (SQLite's meaning); declared `INT` columns keep
  MySQL's ranges.
- `FULLTEXT` indexes are not used to speed matching: `MATCH ... AGAINST`
  follows InnoDB's rules but reads every row.
- `ONLY_FULL_GROUP_BY` is reported, not enforced.
- Replication uses CobaltDB's own protocol, not MySQL binlogs or GTIDs.
- Spatial support covers MySQL's internal format, relations and
  measurements; buffers and set operations of lines and polygons are not
  implemented.

See [docs/MYSQL_COMPATIBILITY.md](docs/MYSQL_COMPATIBILITY.md) for the
protocol details.

---

## 💾 Storage and Memory

Data lives on disk; memory holds a page cache plus each statement's working
set.

- **Paged B+trees.** Every table and index is a B+tree of 4 KiB pages, each
  page sealed with a CRC-32C. The buffer pool caches pages (`-cache`, 32768
  pages = 128 MiB by default). Opening a database reads the catalog, not the
  data: a 1M-row database opens in 0.24 s at 82 MB RSS. Databases written by
  older versions are converted on open.
- **Durability.** A write-ahead log with group commit (commits do not hold
  locks while they wait for the fsync), a rollback journal against torn page
  writes, fuzzy checkpoints every 5 minutes or 256 MiB of WAL, and a
  persistent free list.
- **Bounded statement memory.** Large statements spill to scratch files next
  to the database instead of growing the heap: a transaction's writes past
  64 MiB, `ORDER BY` sorts, `GROUP BY` groups and derived `UNION`s past
  32 MiB each. Large results stream to the client while the statement runs,
  and `LOAD DATA` streams its input.
- **Memory limit.** `-memory-limit 2G` (or the container's cgroup limit,
  automatically) makes the garbage collector work harder near the limit, and
  an idle server returns memory a large statement left behind.

Peak RSS of the server for a few statements over a 1M-row table:

| Statement | Before | Now |
|-----------|--------|-----|
| `SELECT *` sent to a client | 881 MB | 83 MB |
| `mysqldump` of the table | 835 MB | 83 MB |
| Unindexed scan with `WHERE` | 738 MB | 82 MB |
| Join of 1M rows with a 1000-row table | 703 MB | 86 MB |
| `ORDER BY c` over every row (external sort) | 755 MB | 198 MB |
| `SELECT COUNT(*) FROM (... UNION ...) u` | 900 MB | 210 MB |
| `LOAD DATA LOCAL` of 3M rows (589 MB file) | ~4 GB for 1M rows | 458 MB |

The "Before" column is the in-memory storage engine this project used until
November 2026; the numbers come from [CHANGELOG.md](CHANGELOG.md).

---

## 🔥 Performance Benchmarks

### Server (MySQL protocol, sysbench)

Measured on Linux with the database on NVMe, through the MySQL protocol:

| Workload | Result |
|----------|--------|
| `oltp_read_only`, 4 × 250,000 rows, 8 threads, paged storage | 642 transactions/s |
| `oltp_read_write`, 4 × 20,000 rows, 16 threads | 1,199 transactions/s (p95 18 ms) |
| `oltp_update_index`, 4 × 20,000 rows, 16 threads | 1,203 transactions/s (p95 17 ms) |
| `LOAD DATA LOCAL`, 3M rows (589 MB), paged storage | 458 MB peak RSS |

The write workloads were measured in November 2026 on the in-memory
storage engine; paged storage keeps memory bounded at some cost per
operation. Results vary between runs on the same machine, so compare builds
back to back.

### Micro-benchmarks (historical)

The tables below were measured in May 2026 on the in-memory B-tree (AMD
Ryzen 9 9950X3D · Go 1.26 · Windows 11), before paged storage became the
default. They show the relative cost of operations, not current absolute
numbers.

### Core Operations (B-Tree Level)

| Operation | Latency | Throughput |
|-----------|---------|------------|
| **PUT** | ~641 ns | **1.56M ops/sec** |
| **PUT (Sequential)** | ~694 ns | **1.44M ops/sec** |
| **GET (Point Lookup)** | ~64 ns | **15.7M ops/sec** |
| **UPDATE** | ~153 ns | **6.5M ops/sec** |
| **DELETE** | ~197 ns | **5.1M ops/sec** |
| **SCAN (1K range)** | ~270 µs | **3.7K ops/sec** |

### SQL Engine Performance (10K rows)

| Operation | Latency | Detail |
|-----------|---------|--------|
| **INSERT** | ~2.0 µs | Single row with SQL parsing |
| **Point Lookup** | ~2.1 µs | WHERE id = ? (indexed) |
| **Full Scan (1K)** | ~598 µs | Custom fast decoder, no reflection |
| **Full Scan (10K)** | ~8.8 ms | 130K allocs (42% less than json.Unmarshal) |
| **SUM/AVG** | ~5.0 ms | Byte-level fast path, no JSON decode |
| **COUNT(*)** | ~4.4 ms | Fast path, skip row decode |
| **LIMIT 100 OFFSET 1K** | ~3.7 ms | Early termination |
| **WHERE (10K)** | ~10.3 ms | Custom decoder + expression eval |
| **Index vs No Index** | 458 µs vs 8.7 ms | **19x faster with index** |
| **Inner JOIN (1K)** | ~724 µs | Hash join |
| **3-Way JOIN (1K×3)** | ~2.0 ms | Hash join |
| **Recursive CTE** | ~3.6 µs | 1000 nodes |
| **Simple CTE** | ~584 µs | View-based resolution |
| **Concurrent Read (×20)** | ~669 ns | Parallel goroutines |
| **Transaction** | ~347 µs | Single statement |
| **Rollback** | ~167 µs | 100 statements |
| **Window (RowNumber)** | ~10.0 ms | OVER (ORDER BY) on 10K rows |
| **DELETE (bulk)** | ~998 µs | WHERE age < 50 on 1K rows |
| **UPDATE (bulk)** | ~9.2 ms | WHERE age < 50 on 10K rows |

### Parser & Storage Performance

| Component | Operation | Latency | Throughput |
|-----------|-----------|---------|------------|
| **SQL Parser** | Parse SELECT | ~826 ns | **1.2M ops/sec** |
| **SQL Parser** | Parse INSERT | ~1.0 µs | **960K ops/sec** |
| **SQL Parser** | Parse Complex Query | ~4.7 µs | **214K ops/sec** |
| **Lexer** | Tokenize | ~499 ns | **2.0M ops/sec** |
| **Buffer Pool** | Get Page | ~27 ns | **36.5M ops/sec** |
| **Buffer Pool** | Memory Read | ~34 ns | **29.4M ops/sec** |
| **WAL** | Append | ~192 µs | **5.2K ops/sec** |

> 💡 **In-memory benchmarks.** Paged trees read and write through the buffer pool, so tree-level operations are slower than these figures.

---

## 🔐 Security Features

CobaltDB provides enterprise-grade security features:

### Encryption at Rest

```go
key := make([]byte, 32) // keep it outside the database, e.g. in a key file
if _, err := rand.Read(key); err != nil { // crypto/rand
    log.Fatal(err)
}

opts := engine.DefaultOptions()
opts.Security.EncryptionKey = key
db, err := engine.Open("encrypted.db", opts)
```

The server takes the key from a file: `encryption_key_file` in the
`[storage]` section of its config file.

- **AES-256-GCM** authenticated encryption
- **Argon2id** for secure key derivation
- Transparent encryption/decryption

### TLS Support

```bash
# Your own certificate (MySQL clients must then use TLS)
./cobaltdb-server -tls -tls-cert server.crt -tls-key server.key ...

# A generated self-signed certificate
./cobaltdb-server -tls -tls-gen-cert ...
```

- **TLS 1.2/1.3** on the native and the MySQL protocol (`CLIENT_SSL` upgrade)
- Without `-tls`, the MySQL listener still offers optional TLS with a
  self-signed certificate kept in the data directory (`-mysql-auto-tls`,
  like MySQL's auto_generate_certs)
- `caching_sha2_password` full authentication over TLS or RSA

### Audit Logging

```go
opts := engine.DefaultOptions()
opts.Security.AuditConfig = &audit.Config{
    Enabled:   true,
    LogFile:   "audit.log",
    LogFormat: "json", // or "text"
}
db, err := engine.Open("audited.db", opts)
```

- JSON and text format support
- Query, DDL, and authentication events
- Automatic log rotation (100MB default)
- Hash-chained entries with offline verification via `audit.VerifyLogFile`

### Row-Level Security (RLS)

```go
opts := engine.DefaultOptions()
opts.Security.EnableRLS = true
db, err := engine.Open("secure.db", opts)

// Then create policies in SQL:
//   CREATE POLICY tenant_isolation ON users USING (tenant_id = ...);
```

Start from `engine.DefaultOptions()` rather than an empty `engine.Options{}`:
the scheduler, automatic checkpoints and autovacuum are off in a zero value.

---

## 🏭 Production Features

CobaltDB includes enterprise-grade production features for resilience, observability, and high availability:

### Circuit Breaker

```go
import "github.com/cobaltdb/cobaltdb/pkg/engine"

config := &engine.CircuitBreakerConfig{
    MaxFailures:         5,
    MinSuccesses:        3,
    ResetTimeout:        30 * time.Second,
    MaxConcurrency:      100,
    HalfOpenMaxRequests: 1,
}

cb := engine.NewCircuitBreaker(config)

if err := cb.Allow(); err != nil {
    return err // Circuit open
}
defer cb.Release()

err := doOperation()
if err != nil {
    cb.ReportFailure()
} else {
    cb.ReportSuccess()
}
```

- Three states: Closed, Open, Half-Open
- Automatic recovery with configurable timeout
- Concurrency control and rate limiting in half-open state

### Retry Logic

```go
config := &engine.RetryConfig{
    MaxAttempts:  3,
    InitialDelay: 100 * time.Millisecond,
    MaxDelay:     30 * time.Second,
    Multiplier:   2.0,
    Jitter:       0.1, // 10% randomization
}

err := engine.Retry(ctx, config, func() error {
    _, err := db.Exec(ctx, "UPDATE counters SET n = n + 1 WHERE id = 1")
    return err
})
```

- Exponential backoff with jitter
- Context cancellation stops retrying; canceled and timed-out contexts are
  never retried
- `RetryableErrors` / `NonRetryableErrors` select which errors to retry

### Rate Limiter

```go
import "github.com/cobaltdb/cobaltdb/pkg/server"

config := &server.RateLimiterConfig{
    RPS:             1000,
    Burst:           100,
    PerClient:       true,
    CleanupInterval: 5 * time.Minute,
    MaxClients:      10000,
}

rl := server.NewRateLimiter(config)
defer rl.Stop()

if !rl.Allow("client-id") {
    return errors.New("rate limit exceeded")
}
```

- Token bucket algorithm
- Global and per-client rate limiting

### SQL Injection Protection

```go
config := &server.SQLProtectionConfig{
    Enabled:             true,
    BlockOnDetection:    true,
    MaxQueryLength:      10000,
    MaxORConditions:     10,
    MaxUNIONCount:       5,
    SuspiciousThreshold: 3,
}

sp := server.NewSQLProtector(config)

result := sp.CheckSQL(sql)
if !result.Allowed {
    return errors.New("SQL injection detected")
}
```

- 15 SQL injection pattern detection
- UNION-based, time-based blind, conditional blind, OOB exfil detection
- Whitelist support for trusted queries

### Health Checks & Monitoring

```bash
# Liveness probe (Kubernetes)
curl http://localhost:8420/health

# Readiness probe (Kubernetes)
curl http://localhost:8420/ready

# Detailed health status
curl http://localhost:8420/healthz

# Prometheus metrics
curl http://localhost:8420/metrics/prometheus

# The endpoints below require authentication
# Circuit breaker statistics
curl http://localhost:8420/circuit-breakers

# Rate limiter statistics
curl http://localhost:8420/rate-limits

# System statistics
curl http://localhost:8420/stats
```

### Production Server

```go
config := &server.ProductionConfig{
    Lifecycle: &server.LifecycleConfig{
        ShutdownTimeout: 30 * time.Second,
        DrainTimeout:    10 * time.Second,
    },
    EnableCircuitBreaker: true,
    CircuitBreaker:       engine.DefaultCircuitBreakerConfig(),
    EnableRetry:          true,
    Retry:                engine.DefaultRetryConfig(),
    EnableRateLimiter:    true,
    EnableSQLProtection:  true,
    EnableHealthServer:   true,
    HealthAddr:           "127.0.0.1:8420",
}

ps := server.NewProductionServer(db, config)
if err := ps.Start(); err != nil {
    log.Fatal(err)
}

ps.Wait() // Wait for shutdown signal
```

- Graceful shutdown with configurable timeouts
- Signal handling for SIGTERM/SIGINT
- Component lifecycle management

---

## 📁 Project Structure

```
cobaltdb/
├── 📂 cmd/                     # Command-line tools
│   ├── cobaltdb-server/        # Production server
│   ├── cobaltdb-cli/           # Interactive CLI
│   ├── cobaltdb-migrate/       # Migration tool
│   ├── cobaltdb-bench/         # Benchmark tool
│   └── demo*/                  # Demo applications
│
├── 📂 pkg/                     # Core packages
│   ├── engine/                 # Public embedded API, sessions, statement dispatch
│   ├── catalog/                # SQL execution layer
│   │   ├── catalog_core.go     # Core types & helpers
│   │   ├── catalog_insert.go   # INSERT operations
│   │   ├── catalog_update.go   # UPDATE operations
│   │   ├── catalog_delete.go   # DELETE operations
│   │   ├── catalog_select.go   # SELECT & JOIN
│   │   ├── catalog_aggregate.go # GROUP BY & aggregates
│   │   ├── catalog_window.go   # Window functions
│   │   ├── catalog_cte.go      # CTE operations
│   │   ├── catalog_ddl.go      # DDL operations
│   │   ├── catalog_txn.go      # Transactions
│   │   ├── catalog_eval.go     # Expression evaluation
│   │   ├── catalog_index.go    # Index operations
│   │   ├── catalog_rls.go      # Row-Level Security
│   │   └── ...
│   ├── query/                  # SQL parser & optimizer
│   ├── btree/                  # Paged B+Tree storage engine
│   ├── storage/                # Buffer pool, WAL, rollback journal, scratch files
│   ├── server/                 # Network server (TLS, auth)
│   ├── security/               # RLS & security
│   ├── audit/                  # Audit logging
│   ├── auth/                   # Authentication
│   ├── protocol/               # MySQL protocol
│   ├── metrics/                # Metrics collection
│   └── txn/                    # Transaction manager
│
├── 📂 integration/             # Cross-package and MySQL-protocol tests
├── 📂 test/                    # Benchmarks and large end-to-end suites
├── 📂 docs/                    # Documentation
├── 📂 scripts/                 # Utility scripts
│
└── 📂 sdk/                     # Multi-language SDKs
    ├── go/                     # Go SDK (database/sql driver)
    ├── python/                 # Python SDK (mysql-connector wrapper)
    ├── js/                     # Node.js SDK (mysql2 wrapper)
    └── java/                   # Java SDK (JDBC wrapper)
```

### Module Organization

| Package | Purpose | Lines of Go (non-test) |
|---------|---------|---------------|
| `pkg/catalog` | SQL execution | ~98,000 |
| `pkg/engine` | Embedded API, sessions, MySQL session semantics | ~30,500 |
| `pkg/query` | SQL parser, AST, expression evaluation | ~26,800 |
| `pkg/protocol` | MySQL wire protocol server | ~7,200 |
| `pkg/storage` | Buffer pool, WAL, journal | ~6,100 |
| `pkg/btree` | Paged B+Tree | ~5,700 |
| `pkg/server` | Native protocol & production features | ~4,400 |
| `pkg/txn` | Transaction manager | ~2,100 |

---

## ✨ Feature Highlights

### 🗄️ SQL Support

```sql
-- DDL: Schema Definition
CREATE TABLE products (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    price REAL CHECK (price > 0),
    category TEXT,
    tags JSON,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_category ON products(category);
CREATE VIEW expensive_products AS 
    SELECT * FROM products WHERE price > 100;

-- DML: Data Manipulation
INSERT INTO products (name, price, category, tags) 
VALUES ('MacBook Pro', 1999.99, 'Electronics', '["laptop", "apple"]');

-- Complex SELECT with JOINs, Aggregates, Window Functions
SELECT 
    p.category,
    COUNT(*) as total,
    AVG(p.price) as avg_price,
    MAX(p.price) as max_price,
    ROW_NUMBER() OVER (PARTITION BY p.category ORDER BY p.price DESC) as rank
FROM products p
LEFT JOIN orders o ON p.id = o.product_id
WHERE p.price BETWEEN 100 AND 500
GROUP BY p.category
HAVING COUNT(*) > 5
ORDER BY avg_price DESC
LIMIT 10;
```

### 📊 Advanced Features

**Window Functions**
```sql
SELECT 
    name,
    salary,
    AVG(salary) OVER (PARTITION BY dept) as dept_avg,
    RANK() OVER (ORDER BY salary DESC) as salary_rank,
    LAG(salary) OVER (ORDER BY salary) as prev_salary
FROM employees;
```

**JSON Operations**
```sql
-- Extract nested values
SELECT JSON_EXTRACT(metadata, '$.user.address.city') FROM users;

-- Modify JSON
UPDATE users SET metadata = JSON_SET(metadata, '$.last_login', '2026-03-02');

-- Array operations
SELECT * FROM products WHERE JSON_ARRAY_LENGTH(tags) > 2;
```

**Transactions (ACID)**
```sql
BEGIN;
    UPDATE accounts SET balance = balance - 100 WHERE id = 1;
    UPDATE accounts SET balance = balance + 100 WHERE id = 2;
    -- Atomic transfer
COMMIT;
-- Or ROLLBACK on error
```

**Triggers & Procedures**
```sql
-- Audit logging trigger
CREATE TRIGGER audit_log 
AFTER INSERT ON users
BEGIN
    INSERT INTO audit (table_name, action, record_id, created_at)
    VALUES ('users', 'INSERT', NEW.id, CURRENT_TIMESTAMP);
END;

-- Stored procedure
CREATE PROCEDURE transfer_funds(from_id INT, to_id INT, amount REAL)
BEGIN
    UPDATE accounts SET balance = balance - amount WHERE id = from_id;
    UPDATE accounts SET balance = balance + amount WHERE id = to_id;
END;

CALL transfer_funds(1, 2, 100.00);
```

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      CLIENT LAYER                           │
│   MySQL protocol  ·  Native wire protocol  ·  Go API · CLI  │
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                    SQL QUERY ENGINE                         │
│  Parser → Index selection → Executor (streams, spills)      │
└─────────────────────────────┬───────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                    TRANSACTIONS                             │
│  Read Committed · Row Locks · Deadlocks · Snapshot Reads    │
└─────────────────────────────┬───────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                   STORAGE ENGINE                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────┐  │
│  │ Paged B+Tree │  │ Index Trees  │  │  Buffer Pool     │  │
│  │  (Row Store) │  │ (Secondary)  │  │  (LRU Cache)     │  │
│  └──────────────┘  └──────────────┘  └──────────────────┘  │
│  ┌────────────────────────────────────────────────────────┐ │
│  │  WAL · Rollback Journal · Free List · Scratch Files    │ │
│  └────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                      I/O LAYER                              │
│              Disk Backend  ·  Memory Backend                │
└─────────────────────────────────────────────────────────────┘
```

### Key Components

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Storage** | Paged B+Tree (4 KiB pages, CRC-32C) | Tables and indexes on disk, range scans, ordered iteration |
| **Buffer Pool** | LRU, batched eviction | Page cache (128 MiB by default); bounds storage memory |
| **WAL** | Write-ahead log, group commit | Durability and crash recovery; replayed idempotently |
| **Journal** | Rollback journal | Protects pages against torn writes between checkpoints |
| **Transactions** | Row locks + commit-time validation | Read committed with lost-update prevention; InnoDB-style lock waits, deadlock detection (1213) and lock wait timeout (1205); `WITH CONSISTENT SNAPSHOT` reads; large transactions spill to disk; Serializable is refused |
| **Executor** | Streaming and spilling operators | Results stream to clients; sorts, groups and unions spill to scratch files |
| **JSON** | Native parser | MySQL-canonical JSON documents without external deps |

---

## 📋 SQL Reference

### Data Types

MySQL 8.4's types, with their sizes, ranges and conversions enforced on
write (strict or non-strict per `sql_mode`):

| Family | Types |
|--------|-------|
| Integer | `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT` (`UNSIGNED`, `ZEROFILL`), `BOOLEAN`, `BIT(n)` |
| Exact / approximate | `DECIMAL(p,s)` (exact past 15 digits), `FLOAT`, `DOUBLE`, `REAL` |
| String | `CHAR`, `VARCHAR`, `TINYTEXT` … `LONGTEXT`, `ENUM`, `SET`, with per-column character sets and collations |
| Binary | `BINARY`, `VARBINARY`, `TINYBLOB` … `LONGBLOB` |
| Temporal | `DATE`, `TIME(fsp)`, `DATETIME(fsp)`, `TIMESTAMP(fsp)`, `YEAR` |
| Document | `JSON` (stored in MySQL's canonical form) |
| Spatial | `GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTI*`, `GEOMETRYCOLLECTION` (SRIDs) |
| Vector | `VECTOR(n)` with HNSW indexes (CobaltDB extension) |

`INTEGER` is 64-bit, as in SQLite.

### SQL Functions

MySQL 8.4's builtins: string, numeric (exact DECIMAL, correctly rounded
transcendental functions), date and time (`DATE_FORMAT`, `STR_TO_DATE`,
`TIMESTAMPDIFF`, time zones), JSON (`JSON_TABLE`, `JSON_SCHEMA_VALID`,
`->`/`->>`, multi-valued indexes), regular expressions with ICU's rules,
spatial `ST_*` functions, aggregates (`GROUP_CONCAT`, `JSON_ARRAYAGG`,
`STD`, `BIT_*`), window functions (ranking, `LAG`/`LEAD`, `NTILE`,
`NTH_VALUE`, frames with `ROWS`/`RANGE`), named locks, `UUID_*`, `INET_*`
and the session functions ORMs call (`LAST_INSERT_ID`, `ROW_COUNT`,
`FOUND_ROWS`, `DATABASE()`). Calls are checked for MySQL's argument counts.

### Supported Statements

```sql
-- DDL
CREATE / ALTER / DROP  DATABASE | TABLE | INDEX | VIEW | TRIGGER | PROCEDURE | FUNCTION | EVENT
CREATE TABLE ... LIKE | AS SELECT          CREATE TEMPORARY TABLE
ALTER TABLE ... ADD/DROP/MODIFY/CHANGE/RENAME COLUMN, ADD/DROP INDEX/KEY/CONSTRAINT,
                PRIMARY KEY, FOREIGN KEY, CHECK, PARTITION BY, CONVERT TO CHARACTER SET
RENAME TABLE   TRUNCATE TABLE   CREATE FULLTEXT / SPATIAL INDEX

-- DML
SELECT ... [JOIN | LATERAL | JSON_TABLE] [WHERE] [GROUP BY ... WITH ROLLUP] [HAVING]
           [WINDOW] [ORDER BY] [LIMIT] [FOR UPDATE | FOR SHARE [NOWAIT | SKIP LOCKED]]
WITH [RECURSIVE] ...   UNION | INTERSECT | EXCEPT   TABLE t   VALUES ROW(...)
INSERT [IGNORE] ... VALUES | SET | SELECT [ON DUPLICATE KEY UPDATE]
REPLACE ...   UPDATE / DELETE (multi-table, ORDER BY, LIMIT)
LOAD DATA [LOCAL] INFILE   SELECT ... INTO OUTFILE | DUMPFILE | @var

-- Transactions and sessions
START TRANSACTION [WITH CONSISTENT SNAPSHOT] | BEGIN | COMMIT | ROLLBACK
SAVEPOINT | ROLLBACK TO | RELEASE SAVEPOINT     XA START | END | PREPARE | COMMIT | ROLLBACK
LOCK TABLES | UNLOCK TABLES | FLUSH TABLES WITH READ LOCK
SET [SESSION | GLOBAL] ...   PREPARE | EXECUTE | DEALLOCATE PREPARE   CALL   DO

-- Administration
SHOW TABLES | COLUMNS | INDEX | CREATE ... | VARIABLES | STATUS | WARNINGS | PROCESSLIST | GRANTS
EXPLAIN [FORMAT=JSON | TREE] | EXPLAIN ANALYZE
ANALYZE | OPTIMIZE | CHECK | CHECKSUM | REPAIR TABLE      KILL [QUERY]
CREATE / ALTER / DROP USER   GRANT / REVOKE
```

---

## 🔧 Development

```bash
# Clone the repository
git clone https://github.com/cobaltdb/cobaltdb.git
cd cobaltdb

# Core gate: build, vet and every test
make verify

# Run tests (bound parallelism on small machines)
go test -p 2 ./...

# Run tests with coverage
go test -coverprofile=coverage.out ./...
go tool cover -func=coverage.out

# Run benchmarks
go test -bench=. -benchtime=2s ./test/...

# Build server and CLI into bin/
make build
```

### Tests

About 8,250 test functions in some 1,750 test files: unit tests under
`pkg/`, cross-package and MySQL-protocol tests under `integration/`, and
benchmarks and large end-to-end suites under `test/`. New engine paths are
checked against the paths they replace (streamed against held results,
spilled against in-memory ones, index against full scans), and crash
recovery is checked by comparing a crash with a clean reopen per scenario.

`make test-coverage` writes a coverage profile, and the coverage gate
(`scripts/coverage-gate.go`, run in CI) fails a package whose number of
covered statements drops below its recorded floor.

---

## 📚 Documentation

| Document | Description |
|----------|-------------|
| **[DOCUMENTATION.md](DOCUMENTATION.md)** | **Comprehensive reference — architecture, every package, security, production, SDKs, deployment, SQL reference** |
| [CHANGELOG.md](CHANGELOG.md) | Version history, all changes (the Unreleased section lists every behavior change since v0.6.0) |
| [docs/MYSQL_COMPATIBILITY.md](docs/MYSQL_COMPATIBILITY.md) | MySQL protocol and SQL compatibility |
| [docs/PAGED_STORAGE_PLAN.md](docs/PAGED_STORAGE_PLAN.md) | Design of the disk-paged storage engine |
| [FEATURES.md](FEATURES.md) | **Feature status - what works 100% vs partially** |
| [docs/PRODUCTION.md](docs/PRODUCTION.md) | **Production features guide (Circuit Breaker, Retry, Rate Limiting)** |
| [docs/ARCHITECTURE_FULL.md](docs/ARCHITECTURE_FULL.md) | System design & components |
| [docs/API.md](docs/API.md) | Go SDK documentation |
| [docs/SQL.md](docs/SQL.md) | Complete SQL syntax |
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | Performance benchmarks |
| [docs/GETTING_STARTED.md](docs/GETTING_STARTED.md) | Getting started guide |

---

## 🛣️ Roadmap

### ✅ Completed Features (v0.1.51)

- [x] **SQL Support** - SELECT, INSERT, UPDATE, DELETE with JOINs, GROUP BY, ORDER BY, LIMIT
- [x] **Window Functions** - ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD, FIRST_VALUE, LAST_VALUE
- [x] **JSON Support** - Native JSON type with JSON_EXTRACT, JSON_SET, JSON_REMOVE, JSON_ARRAY_LENGTH
- [x] **Indexes** - CREATE INDEX, DROP INDEX with B+Tree implementation
- [x] **Views** - CREATE VIEW, DROP VIEW support
- [x] **Triggers** - CREATE TRIGGER with BEFORE/AFTER, INSERT/UPDATE/DELETE events
- [x] **Stored Procedures** - CREATE PROCEDURE, CALL support
- [x] **Transactions** - BEGIN, COMMIT, ROLLBACK with ACID compliance
- [x] **User Management** - Authentication with permissions and sessions
- [x] **Constraints** - PRIMARY KEY, FOREIGN KEY, UNIQUE, CHECK, NOT NULL
- [x] **MySQL Protocol** - Wire-compatible MySQL protocol support

### ✅ Completed Features (v0.2.0)

- [x] **Full-Text Search** - MATCH ... AGAINST syntax with inverted indexes
- [x] **Materialized Views** - CREATE MATERIALIZED VIEW, REFRESH, and DROP support
- [x] **Common Table Expressions** - WITH clause support for recursive and non-recursive CTEs
- [x] **VACUUM** - Database compaction and storage reclamation
- [x] **ANALYZE** - Table statistics collection for query optimization

### ✅ Production Hardening (v0.2.11)

- [x] **Panic Recovery** - Server survives any query panic
- [x] **Resource Leak Fixes** - All iterators properly closed
- [x] **Race Condition Fixes** - Statement cache thread-safety
- [x] **Transaction Fixes** - Connection leak plugged
- [x] **Data Corruption Fix** - Free list loading corrected

### ✅ Enterprise Production Features (v0.2.20)

- [x] **Circuit Breaker** - Three-state breaker with automatic recovery
- [x] **Retry Logic** - Exponential backoff with 4 policies
- [x] **Rate Limiter** - Token bucket with adaptive limiting
- [x] **SQL Injection Protection** - 10+ pattern detection
- [x] **Distributed Tracing** - Request ID tracking
- [x] **Graceful Shutdown** - Signal handling with drain timeout
- [x] **Health Checks** - Kubernetes-compatible probes

### ✅ v0.2.22 - WASM & Advanced Features (2026-03-17)

- [x] **WASM Compilation** - Compile SQL queries to WebAssembly bytecode
- [x] **Query Plan Cache** - LRU cache for parsed query plans with statistics
- [x] **Vector Support** - VECTOR data type with HNSW index for similarity search
- [x] **Temporal Queries** - AS OF SYSTEM TIME for time-travel queries

### ✅ v0.3.0 - Security Hardening & Stability (2026-03-20)

- [x] **WAL Encryption** - AEAD encryption for write-ahead log with header authentication
- [x] **Audit Log Encryption** - AES-256-GCM encrypted, hash-chained, and offline-verifiable audit log entries
- [x] **RLS Hardening** - Fixed bypass in UPDATE...FROM and DELETE...USING
- [x] **Auth Hardening** - Password policy, brute force rate limiting, random default password
- [x] **SQL Injection Protection** - 15 detection patterns (conditional blind, OOB exfil, etc.)
- [x] **Concurrency Fixes** - Panic recovery, double-close protection, lifecycle tracking
- [x] **7,100+ Test Functions** - all `pkg` packages passing; 86.3% current `pkg/...` coverage

### ✅ v0.3.1 - Production Readiness Milestone (2026-03-31)

- [x] **Deadlock Detection** - Done later (see Unreleased): row-lock waits form a wait-for graph in the catalog, and a cycle fails with 1213. The older detector in `pkg/txn` is still not wired in
- [x] **Transaction Timeout** - Configurable per-transaction and lock wait timeouts
- [x] **Transaction Metrics** - Real-time monitoring of active, committed, aborted transactions
- [x] **Chaos Engineering** - Comprehensive stress tests for production readiness
- [x] **Lock Management** - Fine-grained lock tracking with automatic release
- [x] **Production hardening baseline**
- [x] **Graceful Shutdown** - Signal handling with drain timeout
- [x] **Health Checks** - Kubernetes-compatible probes

### ✅ v0.4.0-0.6.0 - Performance & Security (2026-05)

- [x] **85x JOIN Performance** - Hash join implementation, 103ms → 1.3ms
- [x] **8 Security Fixes** - Password logging, crypto/rand, SQL injection, TLS hardening
- [x] **MVCC Multi-Writer** - Concurrent transaction support with adaptive commit locking
- [x] **Catalog Optimizations** - Reduced lock contention, batch operations, faster scans
- [x] **WAL Improvements** - 64KB→1MB buffer, leader-based group commit, reduced allocations
- [x] **BTree Optimizations** - LRU improvements, parallel flush, incremental checkpoint
- [x] **Go 1.24+ Compatibility** - t.Context() updates, sync.Pool optimizations
- [x] **7,100+ Test Functions** - `pkg/...` coverage currently measures 86.3% overall

### ✅ Unreleased - SQL Compatibility & Wire-Protocol Hardening (2026-06)

- [x] **Broad SQL surface** - window frames & `PERCENT_RANK`/`CUME_DIST`, window
  functions in expressions/derived tables, `STDDEV`/`VARIANCE`, `ON CONFLICT`
  upserts, `CREATE TABLE AS SELECT`, `TRUNCATE`, composite `UNIQUE`, qualified
  star (`table.*`), `EXTRACT`/`POSITION`, bitwise & `<=>` operators
- [x] **JOIN column-resolution fixes** - unqualified joined columns, CTE-to-CTE,
  derived-to-derived, and window-over-derived no longer drop columns
- [x] **Numeric precision** - integer literals & negation preserve full `int64` (>2^53)
- [x] **Function library** - math/trig/date/string/JSON/session functions expanded
- [x] **ORM/driver compatibility** - `START TRANSACTION` (`db.Begin()`), `@@variables`,
  `VERSION()`/`DATABASE()`, `SHOW INDEX`, prepared statements & transactions verified
  end-to-end over a real `go-sql-driver` connection
- [x] **Wire-protocol hardening** - correct error packets & sequence numbers,
  zero-column results no longer crash clients
- [x] **Security** - Go toolchain 1.26.4 patches three stdlib CVEs; `govulncheck`,
  `gosec`, and `staticcheck` all clean

### ✅ Unreleased - MySQL 8.4 Fidelity & Disk-Paged Storage (2026-10 → 2026-12)

- [x] **Disk-paged storage** - tables and indexes are B+trees of 4 KiB pages
  with page checksums, a bounded buffer pool, a persistent free list and a
  tree registry; older databases convert on open; opening reads no table data
- [x] **Bounded statement memory** - results stream to MySQL clients (text
  and binary protocol); transactions, sorts, GROUP BY groups and derived
  UNIONs spill to scratch files; joins, GROUP BY, DISTINCT, derived tables
  and LOAD DATA read in batches
- [x] **Row locks** - InnoDB-style waits for explicit transactions and
  autocommit statements, deadlock detection (1213), lock wait timeout
  (1205), `FOR UPDATE` / `FOR SHARE` / `NOWAIT` / `SKIP LOCKED`, lock
  escalation, `WITH CONSISTENT SNAPSHOT`, XA transactions, `LOCK TABLES`
- [x] **MySQL 8.4 semantics** - sql_mode, collations, DECIMAL, JSON,
  temporal types, warnings, error codes and messages, information_schema,
  `SHOW CREATE` in MySQL 8 form, stored programs, events, partitioning,
  generated columns, functional and invisible indexes
- [x] **Protocol** - `caching_sha2_password`, auto TLS, multi-statements,
  CALL result sets, `LOAD DATA LOCAL`, `COM_CHANGE_USER`, `KILL`, multi-database
  mode, statement streaming
- [x] **Durability** - rollback journal against torn pages, fuzzy
  checkpoints, group commit without lock holds over fsync, crash-recovery
  differential tests
- [x] **Application testing** - ORM suites, mysqldump round trips, sysbench
  and some twenty real applications compared table by table with MySQL 8.4

### 📋 Planned Features

- [ ] **Full-text index acceleration** - maintain the inverted index on writes and use it for `MATCH`
- [ ] **Remaining memory hogs** - hash join build sides and GROUP BY results returning every group are still held in memory
- [ ] **Distributed mode** - Sharding, consensus, and automatic failover
- [ ] **Cloud-native operations** - Kubernetes operator and managed backups
- [ ] **Production certification** - Crash-recovery evidence, stricter release gates, and package-level coverage targets

---

## 💪 Why CobaltDB?

1. **🚀 Pure Go** - Zero CGO, single binary, cross-compile to any OS/architecture
2. **📱 Embedded + Server** - Use as Go library OR deploy as standalone MySQL-compatible server
3. **🔒 Security First** - AES-256-GCM encryption (data + WAL + audit), TLS 1.2+, RLS, Argon2id auth
4. **🔄 ACID** - Read committed isolation with row locks and lost-update prevention, WAL + journal durability
5. **🗂️ SQL + JSON + Vector** - Relational queries, JSONPath, HNSW similarity search
6. **🐬 MySQL 8.4 Drop-In** - ORMs, mysqldump and real applications work unchanged
7. **💾 Disk-First** - Data on disk, bounded memory, large statements spill instead of growing the heap
8. **🏭 Production-Oriented Core** - 8,000+ test functions, crash-recovery differential tests, coverage gate, circuit breaker, rate limiter and health checks

---

## 📄 License

MIT License - see [LICENSE](LICENSE) file.

---

<p align="center">
  <b>Built with ❤️ by Ersin KOÇ</b><br>
  <a href="https://github.com/cobaltdb/cobaltdb">GitHub</a> · 
  <a href="https://pkg.go.dev/github.com/cobaltdb/cobaltdb">Go Reference</a> · 
  <a href="https://goreportcard.com/report/github.com/cobaltdb/cobaltdb">Report Card</a>
</p>
