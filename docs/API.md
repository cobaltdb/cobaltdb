# API Reference

## Engine Package

### Opening a Database

```go
import "github.com/cobaltdb/cobaltdb/pkg/engine"

// In-memory database (nil options = engine.DefaultOptions())
db, err := engine.Open(":memory:", nil)

// Disk database: start from the defaults and change what you need
opts := engine.DefaultOptions()
opts.CoreStorage.CacheSize = 65536    // Buffer pool size in 4 KiB pages (65536 = 256 MiB)
opts.Security.StrictSQLParsing = true // Reject trailing tokens after parsed SQL
db, err := engine.Open("./mydb.db", opts)
```

Build `Options` from `engine.DefaultOptions()` rather than a struct literal:
the boolean switches (job scheduler, auto-checkpoint, auto-vacuum) are only on
in the defaults, so a literal `&engine.Options{...}` runs without automatic
checkpoints.

### Options

```go
type Options struct {
    CoreStorage    // InMemory, CacheSize (4 KiB pages; 0 = default 32768 = 128 MiB), WALEnabled, SyncMode
    ConnectionPool // MaxConnections, QueryTimeout, MaxTransactionWriteBytes, MaxIntermediateRows
    Security       // EncryptionKey, AuditConfig, EnableRLS, StrictSQLParsing (default: false), FDWAllowedDirs
    // ... plus replication, backup, maintenance, scheduler and parallel query
    // settings; see pkg/engine/database_config.go
}
```

The flat fields of the same names (`Options.CacheSize`, `Options.StrictSQLParsing`,
...) are deprecated; they are copied into the nested ones while those are
unset or hold their `DefaultOptions()` value. Prefer the nested fields.

Tables and indexes are disk-paged B+trees, so `CacheSize` bounds the memory
their pages take. Large transactions, sorts, groups and derived UNIONs spill
to scratch files next to the database.

`StrictSQLParsing` is recommended for production deployments that do not depend
on legacy permissive parser behavior. It preserves compatibility by remaining
disabled by default.

### Database Methods

#### Exec

Execute a SQL statement that doesn't return rows.

```go
result, err := db.Exec(ctx, "INSERT INTO users (name) VALUES (?)", "John")
// result.RowsAffected - number of affected rows
// result.LastInsertID - last insert ID if applicable
```

#### Query

Execute a SQL query and return rows.

```go
rows, err := db.Query(ctx, "SELECT name, email FROM users WHERE age > ?", 18)
defer rows.Close()

// Columns returns column names
columns := rows.Columns()

// Next advances to next row
for rows.Next() {
    var name, email string
    rows.Scan(&name, &email)
}
```

#### QueryRow

Execute a query and return a single row.

```go
row := db.QueryRow(ctx, "SELECT name FROM users WHERE id = ?", 1)
var name string
row.Scan(&name)
```

#### Begin

Start a new transaction.

```go
tx, err := db.Begin(ctx)
// use tx.Exec() or tx.Query()
// tx.Commit() or tx.Rollback()
```

### Transaction Methods

```go
tx, _ := db.Begin(ctx)

tx.Exec(ctx, "INSERT INTO users (name) VALUES (?)", "John")
tx.Commit() // or tx.Rollback()
```

## Server Package

### Starting a Server

```go
import (
    "github.com/cobaltdb/cobaltdb/pkg/engine"
    "github.com/cobaltdb/cobaltdb/pkg/server"
)

// Open database
db, _ := engine.Open(":memory:", nil)

// Create server
ps := server.NewProductionServer(db, server.DefaultProductionConfig())
cfg := server.DefaultConfig() // Address 127.0.0.1:4200, auth on, random admin password
srv, _ := server.New(ps, cfg)

// Start listening (nil = no TLS)
err := srv.Listen(cfg.Address, nil)
```

### Connecting via Wire Protocol

The server uses a simple binary protocol:

1. Send message length (4 bytes, little-endian)
2. Send message type (1 byte)
3. Send MessagePack-encoded payload

#### Message Types

| Type | Value | Description |
|------|-------|-------------|
| MsgQuery | 0x01 | SQL query |
| MsgResult | 0x10 | Query result |
| MsgOK | 0x11 | Execution success |
| MsgError | 0x12 | Error response |
| MsgPing | 0x20 | Ping |
| MsgPong | 0x21 | Pong |

#### Query Message

```go
type QueryMessage struct {
    SQL    string        `msgpack:"sql"`
    Params []interface{} `msgpack:"params,omitempty"`
}
```

#### Result Message

```go
type ResultMessage struct {
    Columns []string         `msgpack:"cols"`
    Types   []string         `msgpack:"types"`
    Rows    [][]interface{}  `msgpack:"rows"`
    Count   int64            `msgpack:"count"`
}
```

## Catalog Package (Low-Level)

### Creating a Catalog

```go
import (
    "github.com/cobaltdb/cobaltdb/pkg/catalog"
    "github.com/cobaltdb/cobaltdb/pkg/storage"
)

backend := storage.NewMemory()
pool := storage.NewBufferPool(1024, backend)
cat := catalog.New(nil, pool, nil) // catalog tree, buffer pool, WAL
```

### Creating a Table

```go
stmt := &query.CreateTableStmt{
    Table: "users",
    Columns: []*query.ColumnDef{
        {Name: "id", Type: query.TokenInteger, PrimaryKey: true},
        {Name: "name", Type: query.TokenText, NotNull: true},
    },
}
cat.CreateTable(stmt)
```

## Query Package

### Parsing SQL

```go
import "github.com/cobaltdb/cobaltdb/pkg/query"

stmt, err := query.Parse("SELECT * FROM users WHERE age > ?")
```

### Expression Evaluation

```go
import "github.com/cobaltdb/cobaltdb/pkg/catalog"

// Evaluate an expression
value, err := catalog.EvalExpression(expr, []interface{}{args...})
```

## Storage Package

### Buffer Pool

```go
backend, err := storage.OpenDisk("./data/cobalt.cb") // takes an exclusive file lock
pool := storage.NewBufferPool(32768, backend)        // 32768 pages = 128 MiB
```

### Memory Backend

```go
backend := storage.NewMemory()
```
