# CobaltDB

<p align="center">
  <img src="https://img.shields.io/badge/release-v0.21.3-blue?style=flat-square" alt="Release v0.21.3">
  <img src="https://img.shields.io/badge/Go-1.26+-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.26+">
  <img src="https://img.shields.io/badge/MySQL-8.4_compatible-4479A1?style=flat-square&logo=mysql&logoColor=white" alt="MySQL 8.4 compatible">
  <img src="https://img.shields.io/badge/CGO-free-555?style=flat-square" alt="CGO-free">
  <img src="https://img.shields.io/badge/license-MIT-green?style=flat-square" alt="MIT license">
  <a href="https://goreportcard.com/report/github.com/cobaltdb/cobaltdb"><img src="https://goreportcard.com/badge/github.com/cobaltdb/cobaltdb?style=flat-square" alt="Go Report Card"></a>
</p>

CobaltDB is a SQL database written in pure Go. It runs as a **standalone
server that speaks the MySQL 8.4 protocol and SQL dialect**, so MySQL
clients, ORMs and applications connect to it unchanged, or as an **embedded
library** inside a Go program. Data lives on disk in paged B+trees; memory
holds a bounded page cache and each statement's working set.

```
            MySQL clients, ORMs, mysqldump          Go programs
                         │                               │
                 ┌───────▼────────┐              ┌───────▼────────┐
                 │ cobaltdb-server│              │  pkg/engine    │
                 │ (MySQL 8.4 wire│              │  (embedded)    │
                 │  protocol)     │              │                │
                 └───────┬────────┘              └───────┬────────┘
                         └──────────────┬────────────────┘
                              one engine, one file format
```

**Highlights**

- MySQL 8.4 semantics: `sql_mode`, collations, exact `DECIMAL`, JSON,
  temporal types, warnings, error codes and messages, `information_schema`,
  stored procedures, triggers, events, partitioning, XA.
- ACID transactions with InnoDB-style row locks, deadlock detection (1213),
  lock wait timeouts (1205), `FOR UPDATE` / `FOR SHARE` / `NOWAIT` /
  `SKIP LOCKED` and `WITH CONSISTENT SNAPSHOT`.
- Disk-paged storage with a write-ahead log, group commit, a rollback journal
  against torn pages, page checksums and fuzzy checkpoints.
- Bounded memory: results stream to clients, and large transactions, sorts,
  groups and unions spill to scratch files.
- Security: TLS, `caching_sha2_password`, Argon2id accounts with table-level
  grants, AES-256-GCM encryption at rest (data and WAL), encrypted
  hash-chained audit log, row-level security.
- Master-slave replication (row-based), hot backups, Prometheus metrics,
  health endpoints.
- A single static binary, cross-compiled for Linux, macOS and Windows.

> **Status:** v0.21.3 is a production candidate for single-node use. It is
> not a clustered database: replication has no automatic failover. See
> [Known differences from MySQL](#known-differences-from-mysql) and
> [Limitations](#limitations).

## Contents

- [Install](#install)
- [Quick start](#quick-start)
- [MySQL compatibility](#mysql-compatibility)
- [Storage and memory](#storage-and-memory)
- [Transactions](#transactions)
- [Security](#security)
- [Operations](#operations)
- [Performance](#performance)
- [Embedded use (Go)](#embedded-use-go)
- [Building and testing](#building-and-testing)
- [Documentation](#documentation)
- [Limitations](#limitations)
- [License](#license)

## Install

**Release binaries.** Each [GitHub release](https://github.com/cobaltdb/cobaltdb/releases)
carries `cobaltdb-server`, `cobaltdb-cli` and `cobaltdb-migrate` for
linux/amd64, linux/arm64, darwin/amd64, darwin/arm64 and windows/amd64, with
`checksums.txt`.

**From source** (Go 1.26 or newer):

```bash
git clone https://github.com/cobaltdb/cobaltdb.git
cd cobaltdb
make build            # bin/cobaltdb-server and bin/cobaltdb-cli
```

**Docker:**

```bash
docker build -t cobaltdb .
docker run -d --name cobaltdb \
  -p 127.0.0.1:3307:3307 -p 127.0.0.1:8420:8420 \
  -e COBALTDB_ADMIN_PASSWORD='Change-Me-1' \
  -e COBALTDB_ALLOW_CLEARTEXT_AUTH=true \
  -v cobaltdb_data:/data/cobaltdb \
  cobaltdb
```

Inside the container the server listens on all interfaces, and it refuses to
authenticate there without TLS unless told otherwise; the example allows it
and publishes the ports on the host's loopback only. For other hosts, enable
TLS as [DOCKER.md](DOCKER.md) describes.

`docker compose up -d` starts the server with Prometheus and Grafana; see
[DOCKER.md](DOCKER.md).

**As a Go module:**

```bash
go get github.com/cobaltdb/cobaltdb
```

## Quick start

Start the server and connect with the MySQL client:

```bash
bin/cobaltdb-server -data ./data -admin-pass 'Change-Me-1' -multi-database
mysql -h 127.0.0.1 -P 3307 -u admin -p
```

```sql
mysql> CREATE DATABASE shop;
mysql> USE shop;
mysql> CREATE TABLE users (
    ->   id    BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    ->   name  VARCHAR(100) NOT NULL,
    ->   email VARCHAR(255) UNIQUE,
    ->   prefs JSON
    -> );
mysql> INSERT INTO users (name, email, prefs)
    -> VALUES ('Alice', 'alice@example.com', '{"theme": "dark"}');
mysql> SELECT name, prefs->>'$.theme' AS theme FROM users;
+-------+-------+
| name  | theme |
+-------+-------+
| Alice | dark  |
+-------+-------+
```

Any MySQL driver works the same way, for example Go's go-sql-driver:

```go
db, err := sql.Open("mysql", "admin:Change-Me-1@tcp(127.0.0.1:3307)/shop?parseTime=true")
```

Useful server flags:

| Flag | Default | Meaning |
|------|---------|---------|
| `-data` | `./data` | Data directory |
| `-mysql-addr` | `127.0.0.1:3307` | MySQL protocol listener |
| `-multi-database` | off | Keep each `CREATE DATABASE` separate (most applications expect this) |
| `-admin-user` / `-admin-pass` | `admin` / generated | Initial administrator |
| `-cache` | `32768` | Buffer pool in 4 KiB pages (128 MiB) |
| `-memory-limit` | cgroup limit | Soft memory limit, e.g. `2G` |
| `-tls`, `-tls-cert`, `-tls-key`, `-tls-gen-cert` | off | Require TLS; without `-tls` the MySQL listener offers TLS with a generated certificate |
| `-sql-mode`, `-default-collation` | MySQL 8.4's | Server defaults for sessions and new tables |
| `-health-addr` | `127.0.0.1:8420` | Health and metrics endpoints |
| `-config` | none | Configuration file ([config/cobaltdb.conf](config/cobaltdb.conf)) |

`cobaltdb-server -help` lists every flag. Most also have a `COBALTDB_*`
environment variable.

The CLI opens a database file directly (not while a server holds it):

```bash
bin/cobaltdb-cli -path ./app.db          # interactive shell
bin/cobaltdb-cli -memory "SELECT 1 + 1"  # one statement
```

## MySQL compatibility

The aim is that a MySQL 8.4 client, ORM or application works without
changes. Results, column types, warnings and error codes are compared side by
side with a real MySQL 8.4 server, and differences are fixed in the engine.
The server reports its version as `8.4.6-CobaltDB`.

**SQL.** `sql_mode` (strict by default, `NO_ZERO_DATE`, `ANSI_QUOTES`,
`PIPES_AS_CONCAT`, `NO_BACKSLASH_ESCAPES`, ...); collations (`utf8mb4_bin`,
`*_general_ci`, `*_unicode_ci`, `utf8mb4_0900_ai_ci`, Turkish); exact
`DECIMAL`; MySQL's number and string conversion rules; JSON in MySQL's
canonical form with `JSON_TABLE`, `->`/`->>` and multi-valued indexes; date
and time functions on MySQL's calendar and time zones; regular expressions
with ICU's rules; spatial types and `ST_*` functions; window functions with
`ROWS`/`RANGE` frames; recursive CTEs; `LATERAL`; `WITH ROLLUP`.

**Schema objects.** Views (updatable, `WITH CHECK OPTION`), stored procedures
and functions (cursors, handlers, `SIGNAL`, `GET DIAGNOSTICS`), triggers,
events, generated columns, functional and invisible indexes, `CHECK`
constraints, foreign keys with InnoDB's rules, partitioning, temporary
tables. `ALTER TABLE` runs its actions in MySQL's order, and `SHOW CREATE
TABLE` prints MySQL 8's text.

**Statements.** `INSERT ... ON DUPLICATE KEY UPDATE`, `REPLACE`, multi-table
`UPDATE`/`DELETE`, `LOAD DATA [LOCAL]`, `SELECT ... INTO OUTFILE`,
`PREPARE`/`EXECUTE`, `LOCK TABLES`, `FLUSH TABLES WITH READ LOCK`, named
locks (`GET_LOCK`), XA transactions, `EXPLAIN` (traditional, `FORMAT=JSON`,
`TREE`, `ANALYZE`), the `SHOW` family, `CHECK`/`OPTIMIZE`/`ANALYZE TABLE`,
`CREATE USER`/`GRANT`/`REVOKE`.

**Protocol.** `caching_sha2_password` and `mysql_native_password`, TLS,
prepared statements with cursors, multi-statements, multiple result sets
from `CALL`, `LOAD DATA LOCAL`, `COM_CHANGE_USER`, `KILL`, `SHOW
PROCESSLIST`, streamed result sets.

**Tested against.** The `mysql` 8.4 client; `mysqldump --single-transaction
--routines --triggers --events` (dumps restored into MySQL and into a fresh
CobaltDB); go-sql-driver, mysql2 and Sequelize, Prisma, TypeORM, Django,
SQLAlchemy, Laravel, Rails, Doctrine, Hibernate, Connector/J and EF Core
(Pomelo); sysbench OLTP; and installs of WordPress, Drupal, Joomla,
MediaWiki, Nextcloud, Gitea, Mattermost, Redmine, Ghost, Keycloak,
PrestaShop, Moodle, Matomo, Grafana, Zabbix, Directus, Mautic, BookStack,
Snipe-IT and Vaultwarden, whose tables and data were compared with the same
install on MySQL.

### Known differences from MySQL

- **Schemas:** Single shared database namespace by default; pass
  `-multi-database` for isolated per-database namespaces under
  `<data>/databases/<name>`.
- **Full-text postings:** `MATCH ... AGAINST` follows InnoDB's rules and uses
  bounded in-memory inverted postings (not persisted across restarts); beyond
  that limit it falls back to scanning rows.
- **Replication:** Native replication uses CobaltDB's own protocol. Outbound
  MySQL v4 ROW-format binlog + GTID streaming is available via `-binlog-dir`
  (`COM_BINLOG_DUMP_GTID`, `SHOW BINARY LOG STATUS`, `FLUSH BINARY LOGS`), and
  inbound GTID-based replication is supported via `CHANGE REPLICATION SOURCE TO`
  / `START REPLICA` / `STOP REPLICA` / `SHOW REPLICA STATUS` as well as
  `cobaltdb-cli binlog-apply` and `binlog-sync` (polling-based; no automatic
  failover or multi-source channels).
- **Spatial:** Cartesian `ST_Union`, `ST_Intersection`, `ST_Difference`,
  `ST_SymDifference` and `ST_Buffer` are supported; geographic SRS operations
  are refused.
- **Legacy client accommodations:** `mysql_native_password` remains `ACTIVE`
  (alongside the `caching_sha2_password` default) and `@@have_ssl` /
  `@@default_authentication_plugin` remain readable for older connectors.

[docs/MYSQL_COMPATIBILITY.md](docs/MYSQL_COMPATIBILITY.md) has the details.

## Storage and memory

- **Paged B+trees.** Every table and index is a B+tree of 4 KiB pages, each
  sealed with a CRC-32C. The buffer pool caches pages (`-cache`, 128 MiB by
  default). Opening a database reads the catalog, not the data: a 1M-row
  database opens in 0.24 s at 82 MB RSS. Databases written by older versions
  are converted on open.
- **Durability.** Write-ahead log with group commit (commits do not hold
  locks while they wait for the fsync), a rollback journal against torn page
  writes, fuzzy checkpoints every 5 minutes or 256 MiB of WAL, a persistent
  free list, and crash recovery tested by comparing each crash scenario with
  a clean reopen.
- **Bounded statement memory.** A transaction's writes past 64 MiB, and
  `ORDER BY` sorts, `GROUP BY` groups and derived `UNION`s past 32 MiB each,
  go to scratch files next to the database. Results stream to the client
  while the statement runs; joins, `GROUP BY` and `LOAD DATA` read in
  batches.
- **Memory limit.** `-memory-limit` (or the container's cgroup limit,
  detected automatically) makes the garbage collector work harder near the
  limit, and an idle server returns memory a large statement left behind.

Peak RSS of the server for statements over a 1M-row table, before and after
the move to paged storage:

| Statement | In-memory trees | Paged storage |
|-----------|-----------------|---------------|
| `SELECT *` sent to a client | 881 MB | 83 MB |
| `mysqldump` of the table | 835 MB | 83 MB |
| Unindexed scan with `WHERE` | 738 MB | 82 MB |
| Join with a 1000-row table | 703 MB | 86 MB |
| `ORDER BY` over every row (external sort) | 755 MB | 198 MB |
| `COUNT(*)` over a derived `UNION` | 900 MB | 210 MB |
| `LOAD DATA LOCAL` of 3M rows (589 MB file) | ~4 GB for 1M rows | 458 MB |

## Transactions

- Writes inside a transaction take row locks; a second writer of a row waits
  for the first transaction, as in InnoDB. Waits that would close a cycle
  fail with a deadlock (1213) and roll the victim back; other waits time out
  after `innodb_lock_wait_timeout` (1205).
- `SELECT ... FOR UPDATE` / `FOR SHARE` lock the rows behind the result,
  including joins and subqueries; `NOWAIT` and `SKIP LOCKED` work on tables
  with a primary key.
- Each statement sees every commit whole. `START TRANSACTION WITH CONSISTENT
  SNAPSHOT` reads one snapshot for the whole transaction, which is what
  `mysqldump --single-transaction` relies on.
- Savepoints, XA transactions, `LOCK TABLES` and MySQL's implicit commits
  behave as in MySQL sessions.

## Security

- **Transport.** TLS 1.2/1.3 on the MySQL and the native protocol. With
  `-tls`, clients must use TLS; without it the MySQL listener still offers TLS
  with a self-signed certificate kept in the data directory.
- **Accounts.** `CREATE USER`, `GRANT`/`REVOKE` with global and table-level
  privileges, Argon2id password hashes, `caching_sha2_password`, lockout per
  user and client address after repeated failures.
- **Encryption at rest.** AES-256-GCM for data pages and the WAL
  (`encryption_key_file` in the server's `[storage]` configuration, or
  `Options.Security.EncryptionKey` when embedded).
- **Audit log.** Encrypted, hash-chained entries for logins, DDL and
  queries, verifiable offline (`audit.VerifyLogFile`).
- **Row-level security.** `CREATE POLICY` filters rows per user.
- **File access.** `LOAD DATA` and `SELECT ... INTO OUTFILE` are confined to
  the directories given with `-fdw-allowed-dir`, like MySQL's
  `secure_file_priv`.

## Operations

- **Health and metrics** on `-health-addr`: `/health` (liveness), `/ready`
  (readiness), `/healthz` (all 503 once the write-ahead log failed, e.g. on
  a full disk; `/healthz` warns while checkpoints fail),
  `/metrics/prometheus`; `/stats`,
  `/transaction-metrics`, `/circuit-breakers` and `/rate-limits` need the
  admin token.
- **Status variables.** `SHOW STATUS` and `information_schema.GLOBAL_STATUS`
  report MySQL's counters, including `Innodb_row_lock_*` and
  `Innodb_deadlocks`, for existing MySQL dashboards.
- **Backups.** `mysqldump` works; the server also takes scheduled hot
  backups (`-backup-dir`, `-backup-interval`, `-backup-keep`).
- **Replication.** `-replication-role master|slave` with async, sync or
  full-sync modes, TLS and a shared token. Row-based on disk databases;
  replicas are read-only and resume from their last applied position.
- **Shutdown.** SIGTERM drains connections up to `-drain-timeout` before
  closing.

See [docs/PRODUCTION.md](docs/PRODUCTION.md) and
[docs/OPERATIONS_RUNBOOK.md](docs/OPERATIONS_RUNBOOK.md).

## Performance

sysbench through the MySQL protocol, on Linux with the database on NVMe:

| Workload | Result |
|----------|--------|
| `oltp_read_only`, 4 × 250,000 rows, 8 threads | 642 transactions/s |
| `oltp_read_write`, 4 × 20,000 rows, 16 threads | 1,199 transactions/s (p95 18 ms) |
| `oltp_update_index`, 4 × 20,000 rows, 16 threads | 1,203 transactions/s (p95 17 ms) |

The write workloads were measured on the in-memory storage engine that
preceded paged storage; paged storage keeps memory bounded at some cost per
operation. Results vary between runs, so compare builds back to back.
[docs/BENCHMARKS.md](docs/BENCHMARKS.md) has more, including older
micro-benchmarks.

## Embedded use (Go)

```go
import (
    "context"
    "log"

    "github.com/cobaltdb/cobaltdb/pkg/engine"
)

func main() {
    ctx := context.Background()

    // nil options = engine.DefaultOptions(); ":memory:" for a database in memory.
    db, err := engine.Open("app.db", nil)
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    if _, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS users (
        id INT AUTO_INCREMENT PRIMARY KEY,
        name VARCHAR(100) NOT NULL)`); err != nil {
        log.Fatal(err)
    }
    if _, err := db.Exec(ctx, "INSERT INTO users (name) VALUES (?)", "Alice"); err != nil {
        log.Fatal(err)
    }

    rows, err := db.Query(ctx, "SELECT id, name FROM users")
    if err != nil {
        log.Fatal(err)
    }
    defer rows.Close()
    for rows.Next() {
        var id int64
        var name string
        if err := rows.Scan(&id, &name); err != nil {
            log.Fatal(err)
        }
        log.Println(id, name)
    }
}
```

To change settings, start from `engine.DefaultOptions()`: a zero
`engine.Options{}` leaves the job scheduler, automatic checkpoints and
autovacuum off.

```go
opts := engine.DefaultOptions()
opts.CoreStorage.CacheSize = 65536        // 256 MiB buffer pool
opts.Security.EncryptionKey = key         // 32 bytes, kept outside the database
db, err := engine.Open("app.db", opts)
```

There is also a `database/sql` driver for embedded databases:

```go
import (
    "database/sql"
    _ "github.com/cobaltdb/cobaltdb/sdk/go"
)

db, err := sql.Open("cobaltdb", "file://./app.db")
```

Python, Node.js and Java wrappers around the standard MySQL drivers are in
[sdk/](sdk/). [docs/API.md](docs/API.md) documents the Go API.

## Building and testing

```bash
make build            # server and CLI into bin/
make verify           # build, vet and the whole test suite
make verify-security  # plus the race detector, govulncheck, gosec and lint (needs CGO)
make release          # cross-compiled binaries and checksums in dist/
```

On smaller machines, bound the test run: `go test -p 2 ./...`.

There are about 8,250 test functions: unit tests under `pkg/`, cross-package
and MySQL-protocol tests under `integration/`, and benchmarks and large
end-to-end suites under `test/`. New engine paths are checked against the
paths they replace (streamed against held results, spilled against
in-memory, index against full scan), and a coverage gate in CI fails a
package whose covered statements drop below their recorded floor.

Layout:

| Path | Contents |
|------|----------|
| `cmd/cobaltdb-server` | The server |
| `cmd/cobaltdb-cli` | Interactive shell |
| `cmd/cobaltdb-migrate` | Schema migration tool |
| `pkg/engine` | Embedded API, sessions, MySQL session semantics |
| `pkg/catalog` | SQL execution |
| `pkg/query` | Parser, AST and expression evaluation |
| `pkg/protocol` | MySQL wire protocol |
| `pkg/btree`, `pkg/storage` | Paged B+trees, buffer pool, WAL, journal, scratch files |
| `pkg/server`, `pkg/auth`, `pkg/audit`, `pkg/replication`, `pkg/backup` | Server features |
| `integration/`, `test/` | Integration tests and benchmarks |
| `sdk/` | Go, Python, Node.js and Java client libraries |

## Documentation

| Document | Contents |
|----------|----------|
| [CHANGELOG.md](CHANGELOG.md) | Every change, release by release |
| [docs/GETTING_STARTED.md](docs/GETTING_STARTED.md) | First steps |
| [docs/MYSQL_COMPATIBILITY.md](docs/MYSQL_COMPATIBILITY.md) | MySQL protocol and SQL compatibility |
| [docs/SQL.md](docs/SQL.md) | SQL reference |
| [docs/API.md](docs/API.md) | Go API |
| [docs/PRODUCTION.md](docs/PRODUCTION.md) | Running in production |
| [docs/OPERATIONS_RUNBOOK.md](docs/OPERATIONS_RUNBOOK.md) | Operations runbook |
| [docs/HA_FAILOVER.md](docs/HA_FAILOVER.md) | Replication and manual failover |
| [DOCKER.md](DOCKER.md) | Docker and Compose |
| [docs/ARCHITECTURE_FULL.md](docs/ARCHITECTURE_FULL.md) | Architecture |
| [docs/PAGED_STORAGE_PLAN.md](docs/PAGED_STORAGE_PLAN.md) | Design of the paged storage engine |
| [DOCUMENTATION.md](DOCUMENTATION.md) | Long-form reference |
| [FEATURES.md](FEATURES.md) | Feature status |

## Limitations

- Single node: no sharding, consensus or automatic failover.
- Full-text inverted postings are maintained in memory (bounded, not
  persisted across restarts); beyond that limit `MATCH` falls back to
  scanning rows.
- `INNER`/`LEFT` joins past 64 MiB and `GROUP BY` states past 32 MiB spill
  to scratch files; `RIGHT`/`FULL` joins, joined derived tables/CTEs/views,
  and final `GROUP BY` result sets without `LIMIT` are still held in memory.
- Encryption keys support offline rotation via `cobaltdb-cli rekey`;
  online/in-place rotation is not yet supported.

## License

MIT. See [LICENSE](LICENSE).
