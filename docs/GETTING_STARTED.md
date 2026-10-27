# Getting Started with CobaltDB

Welcome to CobaltDB! This guide will help you get up and running quickly.

## Table of Contents

1. [Installation](#installation)
2. [Quick Start](#quick-start)
3. [Using the CLI](#using-the-cli)
4. [Go SDK](#go-sdk)
5. [Docker Setup](#docker-setup)
6. [Configuration](#configuration)
7. [Monitoring](#monitoring)
8. [Backup & Restore](#backup--restore)
9. [Next Steps](#next-steps)

---

## Installation

### Option 1: Download Pre-built Binaries

Download the latest release from the releases page:

```bash
# Linux/macOS
curl -L https://github.com/cobaltdb/cobaltdb/releases/latest/download/cobaltdb-linux-amd64.tar.gz | tar xz

# Windows
# Download cobaltdb-windows-amd64.zip and extract
```

### Option 2: Build from Source

```bash
git clone https://github.com/cobaltdb/cobaltdb.git
cd cobaltdb
go build -o cobaltdb-server ./cmd/cobaltdb-server
go build -o cobaltdb-cli ./cmd/cobaltdb-cli
```

### Option 3: Docker

```bash
docker pull cobaltdb/cobaltdb:latest
```

---

## Quick Start

### 1. Start the Server

```bash
# Create data directory
mkdir -p ./data

# Start server
cobaltdb-server -data ./data -admin-pass "StrongPass123!"
```

The wire protocol starts on port `4200`; the MySQL-compatible protocol starts on port `3307` by default.

### 2. Connect to the Server

```bash
# Use any MySQL-compatible client
mysql -h 127.0.0.1 -P 3307 -u admin -p
```

### 3. Run Your First Query

```sql
-- Create a table
CREATE TABLE users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    email TEXT UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Insert data
INSERT INTO users (name, email) VALUES
    ('Alice', 'alice@example.com'),
    ('Bob', 'bob@example.com');

-- Query data
SELECT * FROM users;

-- Update
UPDATE users SET name = 'Alice Smith' WHERE id = 1;

-- Delete
DELETE FROM users WHERE id = 2;
```

---

## Using the CLI

### Local Database Options

```bash
# Open a local database file interactively
cobaltdb-cli -path ./mydb.db

# Run a single SQL statement against a local database file
cobaltdb-cli -path ./mydb.db "SELECT * FROM users"

# Use an ephemeral in-memory database
cobaltdb-cli -memory "CREATE TABLE demo (id INTEGER)"
```

### Interactive Commands

```sql
-- Show all tables
.tables

-- Show table schema
.schema users

-- Show query plan
EXPLAIN SELECT * FROM users WHERE id = 1;

-- Enable timing
.timer on

-- Exit
.quit
```

---

## Go SDK

### Installation

```bash
go get github.com/cobaltdb/cobaltdb/sdk/go
```

### Basic Usage

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/cobaltdb/cobaltdb/sdk/go"
)

func main() {
    // Open connection
    cfg := &cobaltdb.Config{
        Host:     "localhost",
        Port:     4200,
        Database: "myapp",
    }

    db, err := cobaltdb.Open(cfg)
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    // Execute query
    ctx := context.Background()
    result, err := db.Exec(ctx, `
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            email TEXT
        )
    `)
    if err != nil {
        log.Fatal(err)
    }

    // Insert data
    result, err = db.Exec(ctx,
        "INSERT INTO users (name, email) VALUES (?, ?)",
        "Alice", "alice@example.com",
    )
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Inserted row with ID: %d\n", result.LastInsertID)

    // Query data
    rows, err := db.Query(ctx, "SELECT id, name, email FROM users")
    if err != nil {
        log.Fatal(err)
    }
    defer rows.Close()

    for rows.Next() {
        var id int
        var name, email string
        if err := rows.Scan(&id, &name, &email); err != nil {
            log.Fatal(err)
        }
        fmt.Printf("User: %d, %s, %s\n", id, name, email)
    }
}
```

### Using with database/sql

```go
import (
    "database/sql"
    _ "github.com/cobaltdb/cobaltdb/sdk/go"
)

func main() {
    // The cobaltdb driver runs the database in-process: the DSN names the
    // data file. To talk to a running server, use a MySQL driver instead.
    db, err := sql.Open("cobaltdb", "./data/mydb.cb")
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    // Use standard database/sql API
    rows, err := db.Query("SELECT * FROM users")
    // ...
}
```

---

## Docker Setup

### Quick Start with Docker

```bash
# Run single container
docker run -d \
    --name cobaltdb \
    -p 4200:4200 \
    -p 8420:8420 \
    -v $(pwd)/data:/data/cobaltdb \
    -e COBALTDB_ADMIN_PASSWORD='change-this-before-production' \
    -e COBALTDB_ALLOW_CLEARTEXT_AUTH=true \
    cobaltdb/cobaltdb:latest
```

### Full Stack with Docker Compose

```bash
# Clone repository
git clone https://github.com/cobaltdb/cobaltdb.git
cd cobaltdb

# Set required credentials
export COBALTDB_ADMIN_PASSWORD='change-this-before-production'
export GRAFANA_ADMIN_PASSWORD='change-this-too'

# Start all services
docker compose up -d

# View logs
docker compose logs -f cobaltdb

# Stop all
docker compose down
```

### Services Included

- **cobaltdb**: Database server (port 4200)
- **prometheus**: Metrics collection (port 9090)
- **grafana**: Visualization (port 3000)
- **backup**: Optional filesystem snapshot helper (`docker compose --profile backup up -d backup`)

---

## Configuration

### Environment Variables

The server supports these production-oriented environment overrides:

```bash
export COBALTDB_ADDR=:4200
export COBALTDB_MYSQL_ADDR=:3307
export COBALTDB_HEALTH_ADDR=:8420
export COBALTDB_STORAGE_DATA_DIR=/data/cobaltdb
export COBALTDB_SECURITY_AUTH_ENABLED=true
export COBALTDB_REMOTE_METRICS_ENABLED=true
export COBALTDB_ADMIN_PASSWORD='change-this-before-production'
export COBALTDB_ALLOW_CLEARTEXT_AUTH=true
```

Most local options are also available as server flags, for example `-data`, `-addr`, `-mysql-addr`, `-health-addr`, `-cache`, `-auth`, `-allow-cleartext-auth`, and TLS flags. The sample `config/cobaltdb.conf` lists every supported config-file setting; load it with `-config config/cobaltdb.conf`. Unknown or invalid settings stop startup.

Replication note: loopback replication can still run without TLS for local development, but any non-loopback replication `listen_addr` or `master_addr` now fails closed unless TLS is configured. When the slave certificate name differs from `master_addr`, set `SSLServerName`/`ssl_server_name` to the expected certificate identity.

---

## Monitoring

### Metrics Endpoints

- **Prometheus**: `http://localhost:8420/metrics/prometheus`
- **JSON**: `http://localhost:8420/metrics/json`
- **Health**: `http://localhost:8420/health`
- **Ready**: `http://localhost:8420/ready`

### Key Metrics

| Metric | Description |
|--------|-------------|
| `cobaltdb_queries_total` | Total queries executed |
| `cobaltdb_query_duration_seconds` | Query latency histogram |
| `cobaltdb_connections_active` | Active connections |
| `cobaltdb_cache_hits_total` | Cache hit count |
| `cobaltdb_transactions_total` | Transaction count |

### Grafana Dashboard

Access Grafana at `http://localhost:3000` with username `admin` and `$GRAFANA_ADMIN_PASSWORD`.

Pre-built dashboards:
- **Overview**: Key metrics and health
- **Performance**: Query performance and latency
- **Resources**: Memory and cache usage

---

## Backup & Restore

### Automated Backups

The Docker backup helper is opt-in and creates filesystem-level snapshots. Use it for controlled snapshot workflows, and use the CobaltDB backup APIs/CLI when you need online-consistent database backups.

```bash
# Start the optional filesystem snapshot helper
docker compose --profile backup up -d backup

# Run a manual filesystem snapshot
docker compose exec backup run-backup.sh
```

Configure the Docker snapshot helper with `BACKUP_INTERVAL_HOURS` and `BACKUP_RETENTION_DAYS` in `docker-compose.yml` or your deployment environment.

### Manual Backup

```bash
# Using CLI
cobaltdb-cli -path ./data/cobalt.cb backup create full

# List backups
cobaltdb-cli -path ./data/cobalt.cb backup list
```

### Restore

```bash
# Stop server
docker compose stop cobaltdb

# Restore a SQL dump into a local database file
cobaltdb-cli -path ./data/cobalt.cb restore /backups/mydb-20240101.sql

# Start server
cobaltdb-server -data ./data -admin-pass "StrongPass123!"
```

### Point-in-Time Recovery

Point-in-time recovery is handled by the storage/backup APIs. The current CLI exposes full backup create/list/restore/delete commands and SQL dump restore.

---

## Next Steps

### Learn More

- [API Reference](docs/API_REFERENCE.md)
- [SDK Guides](docs/SDK_GUIDES.md)
- [Performance Tuning](docs/PERFORMANCE_TUNING.md)
- [Security Guide](docs/SECURITY.md)
- [Operations Guide](docs/OPERATIONS.md)

### Examples

- [Basic CRUD](examples/basic_crud)
- [Transactions](examples/transactions)
- [Connection Pooling](examples/connection_pool)
- [Monitoring](examples/monitoring)

### Support

- GitHub Issues: https://github.com/cobaltdb/cobaltdb/issues
- Documentation: https://docs.cobaltdb.io
- Community: https://discord.gg/cobaltdb

---

## Quick Reference

### Common Commands

```bash
# Start server
cobaltdb-server -data ./data -admin-pass "StrongPass123!"

# Open local CLI
cobaltdb-cli -path ./data/cobalt.cb

# Restore SQL file
cobaltdb-cli -path ./data/cobalt.cb restore script.sql

# Check status
cobaltdb-cli -path ./data/cobalt.cb status

# Get stats
cobaltdb-cli -path ./data/cobalt.cb metrics

# Create backup
cobaltdb-cli -path ./data/cobalt.cb backup create full
```

### Connection Strings

The Go SDK (`sql.Open("cobaltdb", dsn)`) opens the database in-process; its
DSN names the data file:

```
./data/mydb.cb                    # a path
file:./data/mydb.cb?cache=2048    # cache = buffer pool size in pages
database=./data/mydb.cb query_timeout=30s
:memory:
```

Host, port, user, password and TLS settings are rejected
(`ErrRemoteNotSupported`). To connect to a running server, use any MySQL
driver, e.g. `user:pass@tcp(host:3307)/db?tls=true` with
`github.com/go-sql-driver/mysql`.

---

**Welcome to CobaltDB! 🚀**
