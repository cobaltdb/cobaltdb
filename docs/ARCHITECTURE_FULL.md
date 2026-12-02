# Architecture

## Overview

CobaltDB is a lightweight, embeddable SQL database engine written in pure Go. It follows a layered architecture with clear separation of concerns.

## Layer Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        Application                          │
│  (CLI, Server, Embedded usage)                            │
└─────────────────────────────┬───────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                     Engine (pkg/engine)                      │
│  - Database open/close                                     │
│  - Query execution                                         │
│  - Transaction management                                   │
│  - Result handling                                         │
└─────────────────────────────┬───────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                   Catalog (pkg/catalog)                     │
│  - Schema management (tables, indexes)                     │
│  - Data operations (CRUD)                                   │
│  - WHERE clause evaluation                                 │
│  - Disk persistence                                        │
└─────────────────────────────┬───────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                   Query (pkg/query)                          │
│  - Lexer (tokenization)                                    │
│  - Parser (AST generation)                                 │
│  - Expression evaluation                                   │
└─────────────────────────────┬───────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                  Storage (pkg/storage)                       │
│  - Buffer Pool (page caching)                              │
│  - Page Management                                         │
│  - Disk I/O                                                │
│  - WAL (Write-Ahead Log) and rollback journal              │
└─────────────────────────────┬───────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────┐
│                    BTree (pkg/btree)                         │
│  - B+Tree implementation                                    │
│  - Disk-paged trees of 4 KiB pages                         │
└─────────────────────────────────────────────────────────────┘
```

## Core Components

### Engine

The engine is the main entry point for database operations:

- `Open()` - Opens or creates a database
- `Exec()` - Executes DDL/DML statements
- `Query()` - Executes SELECT queries
- `Begin()` - Starts transactions

### Catalog

The catalog manages the database schema and data:

- **Table Management**: CREATE TABLE, DROP TABLE
- **Index Management**: CREATE INDEX
- **Data Operations**: INSERT, UPDATE, DELETE, SELECT
- **Persistence**: Save/load schema and data to disk

### Query

The query package handles SQL parsing:

- **Lexer**: Tokenizes SQL strings
- **Parser**: Builds AST from tokens
- **Expression Evaluator**: Evaluates WHERE clauses

### Storage

The storage layer handles data persistence:

- **Buffer Pool**: LRU cache for pages
- **Page Management**: Fixed-size pages
- **Backends**: Memory or disk-based

### BTree

B+Tree implementation for tables and indexes:

- Disk-paged B+trees of 4 KiB node pages (the default); only the pages
  in the buffer pool are held in memory
- Ordered key-value storage
- Efficient range queries

## Data Flow

### Write Path

```
User Query → Engine.Exec() → Query.Parse()
    → Catalog.Update/Insert/Delete
    → BTree.Put()
    → Buffer Pool
    → Disk (if persistent)
```

### Read Path

```
User Query → Engine.Query() → Query.Parse()
    → Catalog.Select()
    → BTree.Scan()
    → Buffer Pool
    → Return rows
```

## Transaction Support

CobaltDB supports ACID transactions:

- **Atomicity**: All operations in a transaction succeed or fail together
- **Consistency**: Database constraints are maintained
- **Isolation**: Read committed with no lost updates; explicit transactions take row locks (see Concurrency Model)
- **Durability**: Committed data is persisted (for disk databases)

## Persistence Model

### In-Memory Mode

- All data stored in memory (`:memory:`)
- Fast but ephemeral
- Lost on restart

### Disk Mode

- One data file of 4 KiB pages holding the catalog tree and every
  table and index tree, plus a WAL (`<db>.wal`) and a rollback journal
  (`<db>-journal`)
- Committed writes are durable through the WAL; checkpoints write the
  changed pages to the data file
- Survives restart and crashes (WAL replay on open)

## Performance Characteristics

- **B-Tree GET**: 15.7M ops/sec (64 ns)
- **B-Tree PUT**: 1.56M ops/sec (641 ns)
- **SQL INSERT**: 500K ops/sec (2.0 µs)
- **Full Scan (1K rows)**: 598 µs (custom fast decoder)
- **Hash JOIN (1K)**: 700 µs
- **Index lookup**: 19× faster than full scan

See [BENCHMARKS.md](BENCHMARKS.md) for detailed results.
- Index usage in query execution
- Query optimizer
- JOIN support
# CobaltDB Technical Architecture

## Overview

CobaltDB is a layered database architecture implementing ACID transactions (read committed with row locks), WAL durability, and SQL query processing in pure Go.

## Layer Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│ Layer 6: Network & Protocol                                      │
│ - MySQL wire protocol compatibility                             │
│ - Custom binary protocol                                        │
│ - TCP server with connection pooling                            │
└─────────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────────┐
│ Layer 5: Engine API                                              │
│ - Database lifecycle (Open, Close)                              │
│ - Query execution (Exec, Query)                                 │
│ - Transaction management                                        │
│ - Connection pooling                                            │
│ - Metrics collection                                            │
└─────────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────────┐
│ Layer 4: Catalog & Schema Management                             │
│ - Table definitions (CREATE, ALTER, DROP)                       │
│ - Index management                                              │
│ - Views, Triggers, Procedures                                   │
│ - Foreign key constraints                                       │
│ - Statistics (ANALYZE)                                          │
└─────────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────────┐
│ Layer 3: Query Processing                                        │
│ - Lexer & Parser (SQL → AST)                                    │
│ - Query planner (basic optimization)                            │
│ - Expression evaluator                                          │
│ - JOIN execution (nested loop, hash join)                       │
│ - Aggregation (GROUP BY, HAVING)                                │
│ - Window functions                                              │
└─────────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────────┐
│ Layer 2: Transaction & Concurrency                               │
│ - Transaction manager (write-conflict validation)               │
│ - Row locks, deadlock detection, lock wait timeouts             │
│ - WAL (Write-Ahead Log)                                         │
│ - Checkpointing                                                 │
└─────────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────────────────────────────────────────┐
│ Layer 1: Storage Engine                                          │
│ - B+Tree indexes                                                │
│ - Buffer pool (LRU cache)                                       │
│ - Page manager (allocation/deallocation)                        │
│ - Disk backend (file/memory)                                    │
└─────────────────────────────────────────────────────────────────┘
```

## Component Details

### 1. Storage Layer (pkg/storage)

#### Buffer Pool
```go
type BufferPool struct {
    capacity   int                    // max pages in cache
    pages      map[uint32]*CachedPage // pageID -> cached page
    lru        *list.List             // LRU eviction list
    mu         sync.RWMutex
    backend    Backend
    wal        *WAL
    nextPageID uint32
}
```

- **Page Size**: 4096 bytes
- **Pin Count**: Atomic operations for thread-safe pinning
- **Eviction**: LRU with dirty page flushing

#### Page Manager
- **Free List**: Linked list of free pages on disk
- **Allocation**: Reuses free pages before allocating new
- **Metadata**: Stores root page ID, page count in meta page

#### WAL (Write-Ahead Log)
```go
type WAL struct {
    file       *os.File
    mu         sync.Mutex
    buffer     []WALRecord
    checkpointLSN uint64
}
```

- **Record Format**: `[LSN:8][TxnID:8][Type:1][PageID:4][Offset:2][Length:2][Data:N][CRC:4]` (records past 64 KiB use a long-length header)
- **Durability**: Sync on commit (configurable: full, normal = group commit, off)
- **Recovery**: Replays committed transactions; uncommitted ones are discarded

### 2. B+Tree (pkg/btree)

#### Paged BTree (default)
- **Storage**: Tables and indexes are B+trees of 4 KiB node pages on disk
  (`pkg/btree/paged_*.go`); memory use is bounded by the buffer pool
- **Header page**: one per tree, naming the current root node
- **Node pages**: leaf and internal pages with a CRC-32C trailer; large
  values go to overflow pages
- **Legacy trees**: older in-memory trees (a hash-sharded map serialized
  on flush) are converted in place on open; `COBALTDB_PAGED_TREES=0`
  opts out of paged trees

### 3. Transaction Manager (pkg/txn)

#### Transaction State
```go
type Transaction struct {
    ID        uint64
    State     TxnState
    Isolation IsolationLevel
    ReadSet   map[string]uint64  // key → version read
    WriteSet  map[string][]byte  // key → new value
    mu        sync.Mutex
}
```

- **Isolation**: Read committed (reads see the latest committed data);
  `START TRANSACTION WITH CONSISTENT SNAPSHOT` gives a transaction's
  plain SELECTs one snapshot. The `SnapshotIsolation` option name
  overclaims the read side
- **Conflict Detection**: Row locks for explicit transactions plus
  commit-time read-set validation (no lost updates)
- **Versioning**: Monotonic transaction IDs

#### Lock Hierarchy
```
Catalog.mu (RWMutex)
  ├── tableTrees[table] → BTree.mu (RWMutex)
  │                         └── BufferPool.mu (RWMutex)
  └── indexTrees[index] → BTree.mu
```

**Rule**: Always acquire locks top-down, never upgrade RLock→Lock

### 4. Query Processing (pkg/query)

#### Lexer
- **Token Types**: 50+ SQL keywords, operators, literals
- **Buffered Reading**: Efficient multi-character lookahead
- **Position Tracking**: For error reporting

#### Parser
```
SQL → Tokens → AST (Abstract Syntax Tree)

Statement Types:
- SelectStmt: WITH, SELECT, FROM, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT
- InsertStmt: INSERT INTO, VALUES, ON CONFLICT
- UpdateStmt: UPDATE, SET, WHERE
- DeleteStmt: DELETE, WHERE
- CreateTableStmt: Columns, Constraints, Foreign Keys
- CreateIndexStmt: Index name, table, columns
```

#### Expression Evaluator
```go
type Expression interface {
    Type() ExprType
    String() string
}

// Supported Expressions:
// - LiteralExpr: numbers, strings, booleans, NULL
// - IdentifierExpr: column names
// - BinaryExpr: +, -, *, /, =, !=, <, >, AND, OR
// - UnaryExpr: NOT, -
// - FunctionCallExpr: COUNT, SUM, JSON_EXTRACT, etc.
// - CaseExpr: CASE WHEN...THEN...ELSE...END
// - WindowExpr: ROW_NUMBER(), RANK(), etc.
```

### 5. Catalog (pkg/catalog)

#### Schema Storage
```go
type Catalog struct {
    mu                sync.RWMutex
    tree              *btree.BTree        // Schema storage
    tables            map[string]*TableDef
    indexes           map[string]*IndexDef
    indexTrees        map[string]*btree.BTree
    tableTrees        map[string]*btree.BTree
    views             map[string]*query.SelectStmt
    triggers          map[string]*query.CreateTriggerStmt
    procedures        map[string]*query.CreateProcedureStmt
    materializedViews map[string]*MaterializedViewDef
    stats             map[string]*StatsTableStats
    undoLog           []undoEntry         // Transaction rollback
    savepoints        []savepointEntry    // Savepoint stack
}
```

#### Undo Log
For transaction rollback:
```go
type undoEntry struct {
    action       undoAction  // INSERT, UPDATE, DELETE, DDL
    tableName    string
    key          []byte
    oldValue     []byte
    indexChanges []indexUndoEntry
    // DDL specific fields...
}
```

### 6. Engine (pkg/engine)

#### Connection Management
```go
type DB struct {
    connSem         chan struct{}  // Connection limit semaphore
    activeConns     atomic.Int64   // Active connection count
    shutdownCh      chan struct{}  // Shutdown signal
    shutdownOnce    sync.Once      // Ensure single shutdown
}
```

#### Prepared Statement Cache
```go
type cachedStmt struct {
    stmt      query.Statement
    lastUsed  int64
    useCount  uint64
}

// LRU eviction when cache > 1000 statements
```

#### Panic Recovery
All public API methods have panic recovery:
```go
func (db *DB) Exec(...) (result Result, err error) {
    defer func() {
        if r := recover(); r != nil {
            err = fmt.Errorf("panic in Exec: %v\n%s", r, debug.Stack())
            // Log panic...
        }
    }()
    // ...
}
```

## Data Flow

### INSERT Flow
```
1. Engine.Exec()
   ↓
2. Parse SQL (or use cached statement)
   ↓
3. catalog.Insert()
   ↓
4. Acquire Catalog.mu.RLock() (plus row locks in an explicit transaction)
   ↓
5. Validate constraints (NOT NULL, UNIQUE, CHECK)
   ↓
6. Check foreign key constraints
   ↓
7. Buffer the row and its index updates in the transaction
   (a disk database runs autocommit statements as implicit transactions)
   ↓
8. At COMMIT: validate, write WAL records, apply to table and index BTrees
   ↓
9. Release row locks
   ↓
10. Release lock
   ↓
11. Return result
```

### SELECT Flow
```
1. Engine.Query()
   ↓
2. Parse SQL
   ↓
3. catalog.ExecuteCTE() / selectLocked()
   ↓
4. Acquire Catalog.mu.RLock()
   ↓
5. Build execution plan
   ↓
6. Scan table (index or full scan)
   ↓
7. Filter rows (WHERE)
   ↓
8. Apply JOINs
   ↓
9. Aggregate (GROUP BY)
   ↓
10. Window functions
   ↓
11. Sort (ORDER BY)
   ↓
12. Limit/Offset
   ↓
13. Release lock
   ↓
14. Return Rows iterator
```

### Transaction Flow
```
1. BEGIN
   - catalog.BeginTransaction(txnID)
   - transaction state bound to the session

2. INSERT/UPDATE/DELETE
   - Take row locks (wait, or fail with 1213 deadlock / 1205 timeout)
   - Buffer writes (spilled to a scratch file past 64 MiB); DDL records
     undo entries

3. COMMIT
   - Validate reads and UNIQUE values under commit locks
   - Write WAL records, apply buffered writes to the trees
   - Release row locks

4. ROLLBACK
   - Drop buffered writes, replay DDL undo entries in reverse
   - Release row locks
```

## Performance Characteristics

### Time Complexity

| Operation | Average | Worst Case |
|-----------|---------|------------|
| Point Lookup (indexed) | O(log n) | O(log n) |
| Point Lookup (no index) | O(n) | O(n) |
| Range Scan | O(log n + m) | O(log n + m) |
| Insert | O(log n) | O(log n) |
| Delete | O(log n) | O(log n) |
| Full Table Scan | O(n) | O(n) |
| JOIN (nested loop) | O(n × m) | O(n × m) |
| Aggregate | O(n) | O(n) |
| Sort | O(n log n) | O(n log n) |

*n = rows in table, m = rows in result*

### Space Complexity

| Structure | Overhead |
|-----------|----------|
| Row storage | ~20 bytes + JSON encoding |
| B+Tree index | ~8 bytes per entry |
| WAL | Append-only, truncated on checkpoint |
| Buffer pool | Configurable (default: 32768 pages = 128 MiB) |

## Concurrency Model

### Locking Strategy
```
Reads:  Catalog.mu.RLock(), released during the table scan
DML:    Catalog.mu.RLock() plus row locks and commit-lock shards
DDL:    Catalog.mu.Lock()
```

### Concurrent Writers
- Several write transactions run at once; writes of an explicit
  transaction take row locks (InnoDB-style waits) held until COMMIT or
  ROLLBACK
- A wait that closes a cycle fails with a deadlock error (MySQL 1213) and
  the victim's transaction is rolled back; waits end after 50 s by
  default (1205, or the session's innodb_lock_wait_timeout)
- `SELECT ... FOR UPDATE` / `FOR SHARE` (with `SKIP LOCKED` / `NOWAIT`)
  take row locks
- Readers do not block writers; each SELECT sees every commit whole
- DDL takes the catalog lock exclusively and blocks DML

### Thread Safety
All components are thread-safe:
- BufferPool: RWMutex for cache, atomic for pin counts
- BTree: Mutex for structure, atomic for LRU
- Catalog: RWMutex for schema
- Transaction: Mutex for state

## Error Handling

### Error Categories
1. **Parse Errors**: Invalid SQL syntax
2. **Constraint Errors**: NOT NULL, UNIQUE, CHECK violations
3. **Foreign Key Errors**: Referential integrity violations
4. **Lock Errors**: Deadlock, timeout
5. **Storage Errors**: Disk full, I/O errors
6. **Internal Errors**: Panic recovery

### Recovery Strategies
- **Parse Error**: Return error, no state change
- **Constraint Error**: Rollback current statement only
- **FK Error**: Reject operation, no changes
- **Lock Error**: Retry or timeout
- **Storage Error**: Attempt rollback, may fail
- **Panic**: Recover, return error, database stays up

## Testing Strategy

### Test Coverage
- **Unit Tests**: Individual component testing
- **Integration Tests**: Cross-component workflows
- **E2E Tests**: Full SQL execution
- **Concurrency Tests**: Race detection
- **Benchmarks**: Performance regression

### Test Files
- 100+ test files across 21 packages
- 4500+ integration tests (v1-v84)
- E-commerce test suite (16 scenarios)

### Production Validation
```bash
# Run all tests
go test ./... -count=1 -timeout 300s

# Run benchmarks
go test -bench=. -benchtime=1s ./...

# Check for race conditions (requires CGO)
go test -race ./...
```

---

**Last Updated**: 2026-03-07
**Architecture Version**: v0.2.10
