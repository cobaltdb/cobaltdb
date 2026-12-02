# CobaltDB Documentation

## Overview

CobaltDB is a pure-Go SQL database engine with SQL and JSON query support, persistent storage, in-memory mode, and transaction support. It runs embedded in a Go program or as a standalone server that speaks the MySQL 8.4 wire protocol.

## Features

- **SQL Support**: Full SQL parser with SELECT, INSERT, UPDATE, DELETE, DDL, CTEs, window functions, and JOINs
- **JSON & Full-Text Search**: Native JSON columns and text search capabilities
- **Vector Search**: HNSW-based vector similarity search
- **Persistent Storage**: Disk-paged B+trees (4 KiB pages behind a buffer pool, so tables need not fit in RAM) with WAL durability, a rollback journal against torn writes, and optional page-level compression (zlib, LZ4, zstd)
- **In-Memory Mode**: RAM-only databases for testing and caching
- **Transactions**: ACID transactions at read committed isolation, InnoDB-style row locks with deadlock detection, `SELECT ... FOR UPDATE` / `FOR SHARE`, savepoints, XA, and `WITH CONSISTENT SNAPSHOT`
- **Placeholder Support**: Prepared statement placeholders (?)
- **Encryption at Rest**: AES-256-GCM transparent page encryption
- **Row-Level Security**: Policy-based access control
- **Replication**: Master-slave row-based replication (async, sync, full_sync modes) with authenticated TLS/mTLS for non-loopback deployments; no automatic failover
- **Backup & Restore**: Full, incremental, and differential backups
- **Query Optimization**: Cost-based optimizer with join reordering and index recommendations
- **Parallel Execution**: Multi-core parallel query processing
- **Foreign Data Wrappers**: Query external data sources via SQL
- **WebAssembly Runtime**: Experimental SQL-to-WASM prototype, built only with the `wasm_experimental` tag
- **Zero CGO**: Pure Go implementation

## Operations

- [Operations Runbook](OPERATIONS_RUNBOOK.md): release gates, backup drills,
  recovery drills, monitoring checks, and incident playbooks.
- [MySQL Compatibility](MYSQL_COMPATIBILITY.md): verified MySQL wire-protocol
  behavior, prepared statement support, and unsupported protocol areas.
- [HA And Failover](HA_FAILOVER.md): replication guarantees, failure drills,
  and current non-HA boundaries.
- [Vector Persistence](VECTOR_PERSISTENCE.md): HNSW persistence guarantees,
  reopen drills, and remaining vector certification work.
- [FDW Limits](FDW_LIMITS.md): CSV FDW materialization limits and release
  drills for external data scans.
- [Procedure And Trigger Semantics](PROCEDURE_TRIGGER_SEMANTICS.md): certified
  procedure argument handling, trigger timing, and OLD/NEW behavior.
- [Benchmarks](BENCHMARKS.md): bounded benchmark regression gate and historical
  performance notes.

## Installation

```bash
go get github.com/cobaltdb/cobaltdb
```

## Quick Start

```go
package main

import (
    "context"
    "log"
    "github.com/cobaltdb/cobaltdb/pkg/engine"
)

func main() {
    // Open database (":memory:" or a file path; nil = engine.DefaultOptions())
    db, err := engine.Open(":memory:", nil)
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    ctx := context.Background()

    // Create table
    db.Exec(ctx, `
        CREATE TABLE users (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            email TEXT
        )
    `)

    // Insert data with placeholders
    db.Exec(ctx, "INSERT INTO users (name, email) VALUES (?, ?)", "Ersin", "ersin@cobaltdb.dev")

    // Query with WHERE clause
    rows, _ := db.Query(ctx, "SELECT name, email FROM users WHERE name = ?", "Ersin")
    defer rows.Close()

    for rows.Next() {
        var name, email string
        rows.Scan(&name, &email)
        log.Printf("User: %s <%s>", name, email)
    }
}
```

## CLI Usage

### Installation

```bash
go install github.com/cobaltdb/cobaltdb/cmd/cobaltdb-cli@latest
```

### Quick Commands

```bash
# In-memory database
cobaltdb-cli -memory "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)"

# Disk database
cobaltdb-cli -path ./mydb.db "SELECT * FROM users"

# Interactive mode (default when no SQL given)
cobaltdb-cli -memory
```

### Subcommands

```bash
# Backups
cobaltdb-cli -path ./mydb.db backup create [full|incremental|differential]
cobaltdb-cli -path ./mydb.db backup list
cobaltdb-cli -path ./mydb.db backup restore <id>
cobaltdb-cli -path ./mydb.db backup delete <id>

# Maintenance
cobaltdb-cli -path ./mydb.db vacuum
cobaltdb-cli -path ./mydb.db analyze

# Import / Export
cobaltdb-cli -path ./mydb.db import <file.csv> <table>
cobaltdb-cli -path ./mydb.db export <table> <file.csv> [--format csv|json]

# Dump / Restore
cobaltdb-cli -path ./mydb.db dump [file.sql]
cobaltdb-cli -path ./mydb.db restore <file.sql>

# Observability
cobaltdb-cli -path ./mydb.db metrics
cobaltdb-cli -path ./mydb.db status
```

### Interactive Mode

Launch without SQL arguments to enter the interactive shell:

```bash
cobaltdb-cli -path ./mydb.db
```

**Interactive features:**
- **Line editing** with arrow keys and persistent history (`~/.cobaltdb_history`)
- **Tab completion** for SQL keywords, meta-commands, and table names
- **Multi-line SQL** support (statements end with `;`)

**Meta-commands:**

| Command | Description |
|---|---|
| `.tables` | List all tables |
| `.schema [table]` | Show CREATE TABLE statement(s) |
| `.mode table\|csv\|json\|line` | Switch query output format |
| `.timer on\|off` | Toggle query execution timing |
| `.headers on\|off` | Toggle header row for table/csv output |
| `.dump [file.sql]` | Export database as SQL dump |
| `.restore <file.sql>` | Restore database from SQL dump |
| `.import <csv> <table>` | Import CSV into table |
| `.export <table> <csv>` | Export table to CSV |
| `.backup create ...` | Create backup |
| `.backup list` | List backups |
| `.metrics` | Show database metrics |
| `.status` | Show database status |
| `.vacuum` | Run VACUUM |
| `.analyze` | Run ANALYZE |
| `.help` | Show help |
| `.quit`, `.exit` | Exit CLI |

## Architecture

```
┌─────────────────────────────────────┐
│         Engine (pkg/engine)          │
│  - Database open/close              │
│  - Query execution                  │
│  - Transaction management           │
└──────────────┬──────────────────────┘
               │
┌──────────────▼──────────────────────┐
│       Catalog (pkg/catalog)          │
│  - Schema management                 │
│  - Table operations                  │
│  - Data persistence (disk)           │
└──────────────┬──────────────────────┘
               │
┌──────────────▼──────────────────────┐
│        Query (pkg/query)             │
│  - Lexer & Parser                   │
│  - AST nodes                        │
│  - Expression evaluation            │
└──────────────┬──────────────────────┘
               │
┌──────────────▼──────────────────────┐
│     Storage (pkg/storage)            │
│  - Buffer Pool                      │
│  - Page management                  │
│  - Disk I/O                         │
└──────────────┬──────────────────────┘
               │
┌──────────────▼──────────────────────┐
│        BTree (pkg/btree)            │
│  - Paged B+Tree (4 KiB node pages)  │
│  - Tables and indexes               │
└─────────────────────────────────────┘
```

## Data Types

- **INTEGER**: 64-bit signed integer
- **TEXT**: UTF-8 string
- **REAL**: 64-bit floating point
- **BOOLEAN**: MySQL's TINYINT(1); TRUE and FALSE are stored as 1 and 0
- **JSON**: JSON text
- MySQL's types (VARCHAR, DECIMAL, DATETIME, ENUM, ...) are accepted too; see [SQL.md](SQL.md)

## License

MIT License - see [LICENSE](../LICENSE) file.
