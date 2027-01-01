# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview
CobaltDB is a production-oriented pure-Go SQL database engine (zero CGO at runtime). It ships in two shapes from the same codebase:
- **Embedded library** — `github.com/cobaltdb/cobaltdb/pkg/engine` opened via `engine.Open(path, *engine.Options)` for in-process use (`:memory:` or disk-backed).
- **Standalone server** — `cmd/cobaltdb-server` speaks the MySQL wire protocol (default port 4200/3307) so any MySQL client or ORM works unchanged.

Supports standard SQL plus JSON, full-text search, window functions, CTEs, row-level security, temporal `AS OF` queries, HNSW vector search, replication, and AES-256-GCM encryption at rest.

**Note:** `AGENTS.md` was deleted as part of a cleanup pass (the root-level copy was a stale duplicate of this guide). Prefer editing `CLAUDE.md` for agent-facing instructions.

## Build & Verify

Use the Makefile — it pins the right flags. Outputs go to `bin/`.

```bash
make build              # builds bin/cobaltdb-server and bin/cobaltdb-cli
make verify             # go build + go vet + go test ./... (core gate)
make verify-security    # verify + race + vuln + gosec + lint (needs CGO for -race)
make race               # CGO_ENABLED=1 go test -race ./...
make lint               # golangci-lint runs globally across all packages (6 linters)
make test-coverage      # writes coverage.out + coverage.html
make release            # cross-compiles server+CLI for linux/darwin/windows × amd64/arm64 into dist/
```

The `lint` and `gosec` targets run golangci-lint and gosec globally across all packages — there is no per-package security restriction. The `SECURITY_PKGS` note in older docs is stale.

Runtime: `make run-server` / `make run-cli` use `go run`. Binaries already built at repo root (`cobaltdb-server`, `cobaltdb-cli`) are artifacts from prior builds, not canonical — always rebuild via `make build` into `bin/`.

## Architecture

### Core Packages
- `pkg/catalog` - SQL execution engine (SELECT, INSERT, UPDATE, DELETE, DDL)
- `pkg/query` - SQL parser, AST definitions, and query optimizer
- `pkg/btree` - B-tree storage engine (in-memory and disk-based)
- `pkg/storage` - Storage layer (buffer pool, WAL, encryption)
- `pkg/engine` - Database orchestration (the public embedded entrypoint); `circuit_breaker.go` and `retry.go` are wired into the MySQL wire protocol query path via `pkg/server` (see `refactor.md`)
- `pkg/txn` - Transaction manager, lock manager, MVCC, deadlock detection
- `pkg/server` - MySQL protocol server implementation
- `pkg/protocol` / `pkg/wire` - MySQL wire protocol codec primitives
- `pkg/security` - Row-level security (RLS) policies
- `pkg/auth` - Authentication and authorization (Argon2id)
- `pkg/audit` - Audit logging (encrypted)
- `pkg/logger` - Structured logging used across packages
- `pkg/metrics` - Metrics collection, monitoring, slow query logging, AlertManager
- `pkg/optimizer` - Cost-based query optimizer with join reordering and index selection
- `pkg/cache` - Query result cache with TTL support
- `pkg/replication` - Master-slave replication (async, sync, full_sync modes)
- `pkg/backup` - Backup and restore with compression support

### Key Components

#### Catalog
The Catalog is the central execution engine. It manages tables, indexes, and executes queries.

**File Organization:**
- `catalog_core.go` - Catalog struct, `selectLocked` dispatch, `scanTableRows`, table utilities
- `catalog_select.go` - JOIN execution, outer-query projection, view aggregate processing
- `catalog_select_helpers.go` - Column resolution, CTE handling, post-processing
- `catalog_eval.go` - Expression evaluation (`evaluateExpression`, `evaluateWhere`, `evaluateLike`, `evaluateIn`, `evaluateBetween`, function dispatch)
- `catalog_eval_json.go` - JSON function evaluation (paths are checked
  against MySQL's grammar first, `mysqlJSONPath` in `json_path_syntax.go`,
  which follows json_path.cc for MySQL's 3143 positions and drops the
  whitespace it allows); MySQL's
  `JSON_CONTAINS`, `JSON_SEARCH`, `MEMBER OF` (parsed as `MEMBER_OF`),
  `JSON_INSERT`/`REPLACE`/`ARRAY_*`/`MERGE_*`/`JSON_REMOVE` and friends live in
  `catalog_eval_json_mysql.go` (documents decoded with exact integers,
  `jsonIntegersExact`; the merges keep DOUBLE members, `jsonDocNumbers`). Paths (`ParseJSONPath`, `json_utils.go`)
  must start with `$`; index segments are `[3]`, `[last]`, `[last-N]` and
  ranges `[M to N]`: resolve them with `jsonArrayIndex`/`jsonArrayRange`
  against the array's length (a scalar counts as a one-element array),
  never with strconv. Paths that must name one value refuse wildcards and
  ranges (`errJSONPathWildcard`, 3149). Wildcards and ranges skip what
  the rest of the path does not reach and flatten nested matches
  (`appendJSONMatches`, `JSONPath.multiMatch`).
- `catalog_eval_string.go` - String function evaluation (UPPER, LOWER, TRIM, SUBSTR, etc.)
- `catalog_eval_mysql_compat.go` - MySQL builtins commonly emitted by ORMs and MySQL
  clients (CHAR_LENGTH, MD5/SHA1/SHA2, RAND, UUID, DATE_FORMAT, CURDATE, UNIX_TIMESTAMP,
  ELT/FIELD, BIN/OCT/UNHEX, base64, …). Registered into `scalarFunctionHandlers` from an
  `init()` so the large map literal in `catalog_eval.go` stays untouched. Note
  More of them (date/time arithmetic, FORMAT, CONV, INET_*, UUID_*,
  FIND_IN_SET, SOUNDEX, session-function fallbacks) are in
  `catalog_eval_mysql_more.go`; TIME values are strings in MySQL's
  ±838:59:59 range (`parseTimeValue`, `formatTimeValue`; ADDTIME/SUBTIME
  and TIMEDIFF keep the wider argument's fractional digits,
  `addTimeHandler`, `padTimeFraction`; ADDTIME/SUBTIME of a string or
  number first argument are MySQL's string result instead, six digits
  with microseconds, none without, `untypedAddTimeResult`; a date-time second argument
  is NULL, `addTimeDatetimeDelta`, and so is a DATE/DATETIME zero date
  first argument, `zeroDateAddTime`;
  TIME/TIMEDIFF/MAKETIME get DOUBLE and DECIMAL arguments as Decimals at
  their digits, `query.timeFractionArguments`, read by
  `argFractionDigits`; a string date or time read up to junk warns 1292,
  date/datetime/time by what was read, `noteTruncatedTimeArguments` with
  `datetimeJunk`, which also types DATE_ADD's result), and
  `integration/mysql_more_functions_test.go` holds MySQL 8.4's results.
  FORMAT of a DOUBLE argument is rounded half to even before the handler
  (`FunctionCall.Evaluate` through `roundApproximate`) and every FORMAT
  writes the shortest round-trip digits padded with zeros
  (`roundedShortestFixed`: rounded exactly on those digits), as MySQL
  prints doubles. PI()'s 6 decimals carry through + - * / (`query.FixedDoubleDecimals`:
  result hint DOUBLE(53,d) and string contexts).
  STR_TO_DATE is a port of MySQL's extract_date_time
  (`catalog_str_to_date.go`: result type from the format,
  `strToDateResultType`; zero parts by the session's NO_ZERO_IN_DATE /
  NO_ZERO_DATE, `catalog.BindZeroDateMode` from `bindStatementClock`,
  lent to parallel workers; unbound code has both).
  Day numbers, weekdays and days of the year follow MySQL's calendar,
  whose year 0 is no leap year (`toDays` is `mysqlDayNumber`,
  `mysqlWeekdayOf`, `mysqlYearDay`; `parseFlexibleTime` refuses
  '0000-02-29'): never use time.Time's Weekday/YearDay in MySQL
  functions. FIELD and PERIOD_ADD/PERIOD_DIFF: `catalog_field_period.go`.
  GTID_SUBSET/GTID_SUBTRACT parse MySQL's GTID set text (`parseGTIDSet`,
  `catalog_gtid.go`); WAIT_FOR_EXECUTED_GTID_SET is 3062 (GTID_MODE is
  OFF) and SOURCE_POS_WAIT NULL (no replica).
  `GET_FORMAT`'s type keyword is parsed into a string argument
  (`parseFunctionCall`).
  Integer parameters (LEFT's length, ELT's index, ROUND's digits, ...)
  are rounded or read as leading integers before dispatch, as MySQL's
  val_int does, and hex/bit literals and DATE/DATETIME/TIME values
  there are their numbers (`integerArguments`, `pkg/query/integer_arguments.go`; other number
  parameters and CONV/BIN/OCT, `hexNumberArguments`;
  `ConstantIntegerArgument` for result scales); bit operators read text
  by its leading integer (`bitOperand`, `query.LeadingInteger`),
  DATE/DATETIME/TIME values as their numbers (`isBitOperator` with
  `TemporalNumber`) and DOUBLE operands half to even
  (`bitApproximateOperands`).
  MySQL's data dictionary functions (`internalDDFunctions`) are 3566
  when parsed; a missing function's 1305 names it as written
  (`writtenMissingFunction`, `qualified_missing_table.go`).
  Builtins' argument counts are checked when a call is parsed
  (`checkFunctionArity`, `pkg/query/function_arity.go`: 1582, or 1064 for
  MySQL's grammar functions); CAST takes the type names in
  `castTypeNames`.
  `DATE_FORMAT` needs its own formatter (`applyMySQLDateFormat`): MySQL's specifiers
  differ from strftime's — `%i` is minutes and `%M` is the month name, whereas
  `applyStrftime` uses `%M` for minutes. A date with a month and day 0
  ('2000-10-00', DATE_FORMAT(1000, ...)) formats its calendar specifiers
  as the day before the month's first, as calc_daynr counts it
  (`formatZeroDate`).
- `catalog_aggregate.go` - GROUP BY, aggregates, HAVING, hidden column management
- `catalog_window.go` - Window functions (ROW_NUMBER, RANK, LAG, LEAD, aggregates OVER)
- `catalog_insert.go` - INSERT logic with constraint validation
- `catalog_update.go` - UPDATE/DELETE with JOIN support
- `catalog_delete.go` - DELETE with soft-delete and FK enforcement
- `catalog_ddl.go` - DDL operations (CREATE TABLE, indexes, triggers, policies)
- `catalog_fastpath.go` - COUNT(*) and SUM/AVG streaming fast paths
- `catalog_rls.go` - Row-level security helpers
- `catalog_txn.go` - Transaction management, rollback, undo replay
- `catalog_maintenance.go` - Save/Load, vacuum, analyze
- `catalog_cte.go` - CTE execution (recursive and non-recursive)
- `catalog_view.go` - Materialized view management
- `catalog_returning.go` - RETURNING clause evaluation

**Thread Safety:**
- Uses `sync.RWMutex` for concurrency control
- Public methods acquire locks, internal `*Locked` methods are lock-free
- The mutex is NOT reentrant - never call locked methods from locked methods
  (Go's RWMutex blocks a second RLock once a writer waits, so a recursive
  read lock is a deadlock as soon as DDL runs concurrently; this froze the
  server via the auto-vacuum job). Lock order: `ddlMu`, `autocommitWriteMu`,
  `forUpdateMu`, `c.mu`, commit locks (`commitMu`), `vacuumMu`; a
  commit takes `forUpdateMu` shared before its commit locks and never
  holds `c.mu` with them (VACUUM and REINDEX take commit locks under
  `c.mu`; the opposite order froze the server).
- Lock-free paths (buffered scans, buffered INSERT) must not read
  `c.tableTrees`/`c.indexTrees`: use the snapshot or pass the tree
  (`recordManagerRead(..., tree)`), and code they call that runs
  `*Locked` statement paths (trigger bodies: `executeTriggersListLocking`)
  must take `c.mu` shared first; other goroutines see a transaction's
  written trees only through `writtenTrees`. DML statements hold
  `forUpdateMu` shared (`holdStatementLock`; nested public DML passes the
  context marker instead of locking again). Long DDL (column DDL, ADD/DROP
  PRIMARY KEY, CREATE INDEX, CHECK TABLE) marks its table instead of
  holding it exclusively (`beginTableDDL`, `catalog_ddl_marks.go`: taken
  exclusively only to mark and unmark, under `ddlMu`, which also
  serializes short DDL, `lockDDLExclusive`, RENAME TABLE and partition
  DDL); a DML statement checks the marks of every table it touches under
  its `c.mu` (`statementDDLWaitLocked`: named tables, views expanded,
  foreign key parents and children, trigger bodies; RLS or stored
  functions make it every table) and waits for the DDL and runs again
  (`ddlWait`, `retryAfterDDL`), commits check their written and read
  tables (`lockForCommit`, `commitTouchedLocked`), locking reads and
  `WithWritesExcluded` theirs, replication any mark; a buffered write
  reaching a marked table anyway fails as a conflict
  (`appendPendingWriteTs`). So writes to other tables go on during the
  DDL (`TestDDLLetsWritesToOtherTablesRun`,
  `TestDDLHoldsWritesTouchingItsTable`); code holding a mark rewrites its
  table's trees without commit locks (`replaceTreeEntriesMarkedLocked`,
  CHECK TABLE; `TestMarkedRebuildsLetCommitsRun`). Schema changes are
  recorded with `noteSchemaChange`, and a commit whose
  first buffered write predates a schema change of its table fails with
  ErrConflict (`schemaChangedSince`): its rows and index updates were built
  for the old schema.
- Foreign keys under concurrency (`catalog_fk_commit.go`): a buffered child
  write puts its parent row in the read set (`lockParentRead`; the
  single-row commit fast path is used only when all reads share the
  write's lock shard, `readsInWriteShard`), and `findReferencingRows`
  notes the child table's commit count (`noteFKChildScan`); COMMIT
  re-scans a child table committed to meanwhile (`fkChildrenAppeared`).
  ROLLBACK TO SAVEPOINT drops only reads made after the savepoint
  (`readOrder`, `savepointEntry.readPos`).

**Main Execution Paths:**
- `selectLocked` - Simple SELECT execution (dispatches to helpers)
- `scanTableRows` - Row scanning (index, MV, or full table scan)
- `executeSelectWithJoin` - JOIN support
- `executeSelectWithJoinAndGroupBy` - GROUP BY with aggregates
- `evaluateExpression` / `scalarFunctionHandlers` - Function evaluation with dispatch helpers (math, string, vector, CAST); CASE/COALESCE/IIF evaluate lazily via `query.BoolEvaluator`

#### Query Cache
Query results are cached in `pkg/cache` (`cache.Cache`, see `pkg/cache/query_cache.go`). The cache is managed directly through the `Cache` type — the deprecated `catalog.QueryCache` has been removed. Disabled by default.

#### Storage
- `DiskBackend` - Persistent storage with page manager
- `BufferPool` - LRU page cache with pin/unpin protocol
- `WAL` - Write-ahead logging for durability
- `Encryption` - AES-GCM encryption at rest

#### Interfaces
Core interfaces are defined for testability and modularity:
- `btree.KVStore` - Key-value storage operations (`pkg/btree/interfaces.go`)
- `storage.WriteAheadLog` - WAL operations (`pkg/storage/interfaces.go`)
- `storage.BufferPoolManager` - Buffer pool page management
- `txn.LockManager` - Lock acquisition/release with shared and exclusive modes
- `txn.TransactionManager` - Transaction lifecycle
- `cache.Cache` - Query result caching (`pkg/cache/query_cache.go`)

#### MVCC Version Store
`pkg/txn/version_store.go` provides per-key version chains for snapshot isolation:
- `Commit(key, value, commitTS)` adds a new version
- `GetAtSnapshot(key, snapshotTS)` walks the chain for visible version
- `Prune(minActiveTS)` garbage-collects old versions

## Testing

### Running Tests
```bash
# All package tests
go test ./pkg/...

# Integration tests (lives in ./integration, not ./pkg — not covered by ./pkg/...)
go test ./integration/...

# Single package
go test ./pkg/catalog/

# Single test by name (regex)
go test ./pkg/catalog/ -run TestCatalog_SelectWithJoin -v

# Single integration test
go test ./integration/ -run TestMySQLE2E -v

# Coverage
go test ./pkg/... -coverprofile=coverage.out
go tool cover -func=coverage.out
```

Three test trees coexist — `./pkg/...` for unit tests, `./integration/...` for cross-package integration, `./test/...` for benchmarks and large end-to-end suites. `go test ./...` runs all three.

Previously ~194 "coverage-boost" test files were gated behind a `coverage_padding` build tag and excluded from the default suite. They were verified to provide zero unique coverage of the untagged test suite, so the build tag and all 194 files have been removed (commit history, see `refactor.md`). The default `go test ./...` is now the only suite.

```bash
go test ./...                  # default suite — all tests
make test                     # same as above
make test-coverage            # coverage profile (no special tag needed)
```

Shared test helpers used across the boundary live in untagged `*_test.go` files (e.g. `pkg/catalog/shared_literals_test.go`, `pkg/replication/shared_mocks_test.go`). The experimental WASM package is separately gated behind `wasm_experimental` (see the WASM section).

### Test Statistics
- ~4,200 test functions across 276 test files (the `coverage_padding` build tag and its ~194 gated files were removed in a prior session; `go test ./...` is the single suite)
- All `pkg` packages passing
- Per-package `go test -cover` reports coverage; overall aggregate varies by package
- Direction: lift coverage through focused table-driven tests in production-critical packages; target 90%+ per package
- **Machine-enforced coverage gate** — `scripts/coverage-gate.go` (`make test-coverage`, `make coverage-gate`, `make coverage-gate-self-test`) enforces a per-package **minimum covered-statement count** for every package in the module, and runs as the `coverage` job in CI. The floor unit is a raw covered count, not a percentage: a covered-count floor catches LOSS of covered statements (a deleted or narrowed test) and never fails a tree that merely grew, but it does **not** fail a package whose coverage *ratio* fell because untested code was added. The 90%+ per-package target above is therefore a direction, not a machine-checked number — the gate checks covered counts, and the ratio is printed per package for a human to read. The floor table in the script holds the measured values; raising one is a deliberate act.

### Running Benchmarks Safely
```bash
# Full suite — bounded memory, safe CacheSize
go test ./test/ -run=^$ -bench=BenchmarkFullSuite -benchtime=500ms -benchmem

# Package-level
go test ./pkg/btree/ -bench=. -benchmem
go test ./pkg/storage/ -bench=. -benchmem
go test ./pkg/query/ -bench=. -benchmem
```

## Code Guidelines

### Adding New Features
1. Add tests first (TDD preferred)
2. Keep coverage moving toward the 90%+ package target
3. Use existing error types (ErrTableExists, ErrTableNotFound, etc.)
4. Update this document for significant changes

### Common Pitfalls
- **CRLF line endings** - Use Go scripts for text replacements, Edit tool may fail
- **JSON encoding** - Write paths use `json.Marshal`, read paths use `decodeVersionedRow()`
- **Stored expressions** - `exprToSQL` escapes backslashes and quotes in
  string literals (`sqlStringEscaper`) and quotes identifiers that do not read
  back as names (`query.QuoteIdentifier`: keywords such as `order`, names
  starting with a digit); loading parses stored CHECK/DEFAULT/ON UPDATE
  text through `parseStoredExpression`, which repairs older unquoted
  texts. A text that does not parse fails the open, so keep them parseable
- **Reserved words** - only MySQL's reserved words (`mysqlReservedWords`,
  `pkg/query/reserved_words.go`) need quoting: `expect(TokenIdentifier)`
  accepts any other keyword, and END/OFFSET/VIEW/BEGIN/COMMIT stand as
  columns in expressions (`operandKeyword`); implicit aliases (no AS) of
  select items, tables and derived tables take non-reserved keywords
  except the clause keywords (`isStructuralKeyword`; in expressions a
  clause keyword MySQL does not reserve, FULL, is a column,
  `operandKeyword`) and RETURNING
  (`keywordTableAlias`); `rank` and `key` are reserved; a keyword written right
  before a period (`case.id`) is lexed as an identifier, as MySQL does
- **Float precision** - Use `fmt.Sprintf("%.1f", val)` for comparisons
- **NULL sorting** - NULLs sort first ASC / last DESC (MySQL)
- **CacheSize is PAGE COUNT not bytes** - `CacheSize: 1024` = 1024 pages = 4MB. Do NOT use `1024*1024` (that's 4GB!)
- **MemoryBackend has 1GB default limit** - Use `NewMemoryWithLimit()` for custom limits
- **fmt.Sprintf in hot paths** - Use `strconv.FormatInt/FormatFloat` instead (see `hashJoinKey`, `valueToString`)

## Performance Considerations

### Row Decoding (v0.3.1)
- `decodeVersionedRowFast()` is the primary decoder — zero-reflection byte scanning (204ns/row)
- Falls back to `json.Unmarshal` for edge cases (1051ns/row)
- Integers parsed directly as `int64` (no float64→int64 roundtrip)
- Do NOT convert write paths to `encodeRowFast` (known to cause failures)
- Single-table scans (the full scan, index candidates, the unordered LIMIT
  walk, the COUNT fast path) decode only the columns the statement names
  (`scanReadColumns`, `catalog_scan_columns.go`, over `joinReadColumns`;
  `decodeVersionedRowColumns` skips the rest, which read NULL, so a JSON
  document or escaped text no longer costs a json.Unmarshal per row: 3-4x
  on a wide table); RLS decodes every column. Code reading a scanned
  row's columns past the WHERE, projection and window keys must name
  them in the statement (`SetScanColumnPruning`,
  `TestScanColumnPruningMatchesFullDecode`).
- `SELECT ... LIMIT n` without ORDER BY walks the table's sorted keys
  (`unorderedLimitCandidates`) only for legacy trees, or for a paged tree
  without WHERE and up to `maxPagedLimitWalk` rows: a paged tree's scan
  reads a batch at a time and stops at the LIMIT, and a WHERE matching
  fewer rows than wanted walked half the table before scanning it.

### Fast Paths
- **COUNT(*)** - `tryCountStarFastPath()`: `WHERE col = value` on a
  single-column index counts index entries (`countIndexEquality`: the key
  must be the compared value, INTEGER/int or plain text/string, index
  folded exactly when the column folds; no pending writes, RLS or AS OF); without WHERE, counts in place under each shard's read lock (`BTree.ForEachLocked`, no copy, no sort) and reads liveness from the row bytes (`rowLiveFast`: the JSON row format ends with the version object; other shapes are decoded). ~150 ms per million rows.
- **SUM/AVG** - `trySimpleAggregateFastPath()`: uses `extractColumnFloat64()` byte-level extraction when no WHERE clause. Falls back to full decode per-row on failure. Every MIN/MAX of an integer PK reads the sorted keys (`primaryKeyExtreme`).
- **Unordered scans** - `Scan(nil, nil)` copies and sorts the whole tree (over half of a full scan's time). Results that do not depend on row order use `scanUnordered` (`BTree.ScanUnordered`, one shard copied at a time): COUNT, MIN/MAX and integer SUM/AVG. Float SUM/AVG keep table order so their last bits are reproducible.
- **DISTINCT** - a single-table DISTINCT without ORDER BY, windows or RLS drops repeated rows in the scan (`distinctScan`, `catalog_distinct_scan.go`: first row of each folded value, kept rows detached; the values met are a `keyDedupe`: an open-addressing table of 64-bit slots, 32 hash bits and the key's index, and a log of the keys, in memory up to `keyLogMemBytes` (an eighth of `unionSpillBytes`) and then in a scratch file, read only to confirm a hash match, `TestKeyDedupeFindsEveryKey`; the post-processing pass then skips it, `distinctInScan`), so LIMIT stops early and the rows may stream; `TestDistinctScanMatchesPostPass` compares it with `SetDistinctScan(false)`. Rows are keyed by `rowKeyForDedup` (`catalog_dedup_key.go`: a tag byte per value, uvarint length, the text's own bytes or a number's decimal text; text and numbers never share a key) - also set operations, window partitions and row matching.
- **LIMIT/OFFSET** - Early termination in iterate loop when no ORDER BY/window functions or DISTINCT outside the scan (full scans, index candidate lists and materialized views alike); with ORDER BY a single-table scan keeps LIMIT + OFFSET rows in a heap (`scanTopN`, `catalog_order_topn.go`, ordered by `rowOrder`, which `applyOrderBy` also uses; ties by scan position, the later first for `indexBackwardTies`; rows returned in scan order for the post-processing sort; with DISTINCT one row per value, its best so far, `topNRows.pos`, a better row replacing it; not with windows or RLS; `TestOrderLimitTopNMatchesFullSort`)
- **Hash JOIN** - `hashJoinKey()` uses `strconv` instead of `fmt.Sprintf` for key generation; integral numbers (int64, whole doubles, integer texts) key as exact integers (`floatJoinKey`, `canonicalJoinString`); `executeJoinPass` hashes an ON equality of two columns, of the joined
  table's column and a left-side expression (`detectExprEqualityJoin`), or
  of two one-side expressions (`detectExprPairEqualityJoin`, the joined
  side evaluated once per row); expression joins key both sides by
  number when the values mix text and numbers (`joinValueKinds`) and
  always confirm pairs with the whole ON
- **JSONPath** - `getCachedJSONPath()` caches parsed paths in `sync.Map`

### Catalog.mu Lock Contention
The main mutex can become a bottleneck under high concurrency. Consider:
- Minimizing work inside critical sections
- Using read locks when possible
- Avoiding nested lock acquisitions

### Storage Safety
- `MemoryBackend` caps geometric growth at 64MB increments (prevents 50GB→100GB doubling)
- Default max size: 1GB. Use `NewMemoryWithLimit()` for benchmarks/tests
- `BufferPool` uses `sync.Pool` for page buffer recycling (`pageDataPool`)
- When every cached page is pinned, `BufferPool.makeRoom` takes the page
  past the capacity (`Stats().OverflowCount`) and later calls evict back
  under it; `ErrBufferFull` failed a COMMIT applying writes its WAL held
  (`TestBufferPool_EvictionAllPinned`). Every capacity check goes through
  `makeRoom`.
- `BufferPool.evict()` recycles page data via `putPageData()`; a dirty victim is
  written with up to 63 other dirty unpinned tail pages, each run of
  consecutive IDs in one write, when the backend takes multi-page writes
  (`flushEvictionBatch`, `evict_batch.go`, `coalescingBackend`:
  ScratchFile, DiskBackend; encrypting/compressing backends write page
  by page)

### Deadlock Detection
- **Row locks (active, `pkg/catalog/catalog_row_locks.go`):** a buffered
  write to a table row takes an exclusive lock on (tree, key) in
  `appendPendingWriteTs`, held until COMMIT (after the apply) or ROLLBACK
  (`putTxnState` releases). Only statements the engine marked take them
  (`MarkStatement`: `executeInTransaction` for INSERT/UPDATE/DELETE of an
  explicit transaction, the implicit transaction of
  `executeAutocommitWithRetry`). A locked row is not waited for inside the
  statement (it holds c.mu and forUpdateMu shared; a queued DDL would then
  block the owner's COMMIT): the statement returns `*catalog.RowLockWait`,
  the engine rolls it back to its mark (`RollbackStatement`, keeping its
  locks; it also drops the reads the statement recorded first and rebuilds
  the manager WriteSet, `syncManagerWrites`), waits with no catalog lock
  held (`WaitRowLock`) and runs it again. A row this statement read before
  locking it and that changed meanwhile restarts the statement the same way.
  `SELECT ... FOR SHARE` takes shared locks (`rowLock.shared`,
  `lockRowMode`, `catalogTxnState.sharedLockSet`/`shareLocking`): shared
  holders coexist, an exclusive lock waits for every other holder (the
  wait edge names one of them) and the only sharer upgrades in place.
  A transaction holding `rowLockEscalation` (65,536) exclusive locks in
  one lock space (a tree, or a unique index's or column's values) locks
  the space whole (`catalog_row_lock_escalation.go`, `spaceWait`,
  `noteExclusiveRowLock`): other transactions' row locks there wait for
  it, its own later writes leave no entry but still wait for rows locked
  before; released with the row locks (`releaseSpaceLocks`).
  The wait graph (`waitsFor`, one edge per waiting transaction) fails a wait
  that closes a cycle with `catalog.ErrDeadlock` (1213), and the engine then
  rolls the victim's whole transaction back as InnoDB does (a `Tx` whose
  transaction is gone returns `ErrTxRolledBack`); waits end after 50 s
  (`ErrLockWaitTimeout`, 1205; `SetRowLockWaitTimeout`), or after the
  session's innodb_lock_wait_timeout (`DB.lockWaitContext`,
  `catalog.WithLockWaitTimeout`). Owners are
  identified by `lockOwner`, not the transaction ID. Implicit
  transactions take catalog IDs from `implicitTxnIDBase` (2^62) up, Tx
  ones the manager's from 1: `BindTransactionToCurrentGoroutine` finds a
  transaction by ID, and an implicit one sharing a parked Tx's ID was
  rolled back in its place. `SELECT ... FOR UPDATE` of a
  simple single-table query in a transaction locks every row it returns
  (`recordForUpdateReads`, reading the index/PK candidates of the WHERE
  like the SELECT does, `useIndexForQueryWithArgs`, and the whole table
  only without them; the engine's `query` runs it through
  `withRowLocks`). With LIMIT, SKIP LOCKED or NOWAIT on a table with a
  primary key it locks in ORDER BY order instead
  (`lockForUpdateOrdered`, `catalog_for_update_skip.go`): LIMIT + OFFSET
  rows, skipping rows another transaction holds (SKIP LOCKED) or failing
  with `ErrLockNowait` (3572, NOWAIT), and the SELECT reads only the rows
  it locked (a key predicate added to its WHERE). Other FOR UPDATE shapes (joins, aggregates, GROUP BY,
  subqueries; locking reads skip the COUNT and SUM/AVG/MIN/MAX fast
  paths, which lock nothing) lock every base table's rows behind the result
  (`recordForUpdateJoinReads`, `catalog_for_update_join.go`: the FROM,
  JOINs and WHERE run again as a nested `selectLocked` returning each
  table's primary key; FOR UPDATE OF filters tables, ORDER BY/LIMIT kept
  when nothing groups rows; keyless tables, views and derived and
  partitioned tables are not locked). UNIQUE values are locked too: a UNIQUE column's value
  before the statement's duplicate check (`lockUniqueColumnValue`, the
  key COMMIT validation uses), a UNIQUE index key with the row's write
  (`PendingIndexUpdate.Unique`, set wherever index updates are built), so
  a second writer of the value waits and then fails at its statement
  (1062) or proceeds after a rollback; COMMIT validation stays as the
  backstop. An UPDATE builds no index update (so takes no such lock) for
  an index whose key and row key it leaves unchanged (`bufferUpdateEntry`,
  `applyUpdateEntryDirect`; `TestUpdateLeavesUnchangedIndexEntries`).
  An autocommitted SELECT ... FOR UPDATE/SHARE runs in an implicit
  transaction that takes its locks and rolls back
  (`autocommitLockingRead`), so it waits for locked rows as InnoDB's does.
  On a database without a WAL an autocommit INSERT/UPDATE/DELETE writes
  the trees directly and takes no row locks, so while any transaction
  holds a lock it runs as an implicit transaction that takes them
  (`DB.execute` with `Catalog.DirectWritesBlocked`, then
  `executeAutocommitWithRetry`) and waits as on a disk database
  (`catalog_direct_write_locks.go`): a transaction is counted as a lock
  holder at its first lock (`lockOwnerOf`, every lock path) and then
  checks that no direct write is in flight (`directWriteGate`; one in
  flight makes its statement wait for it and run again, a `RowLockWait`
  with `direct`), while a direct write enters the gate and then refuses
  with `ErrDirectWriteLocked` if a holder exists, which the engine runs
  again the transactional way; so one of the two always sees the other
  (`TestDirectWriteGate`, `TestMemoryAutocommitWritesWaitForRowLocks`).
- **Gap locks** (`catalog_gap_locks.go`): in REPEATABLE READ and
  SERIALIZABLE sessions (`DB.markGapLocks` after each `MarkStatement`;
  `BeginWith` `txn.RepeatableRead` sets `SetTransactionGapLocks`) a
  locking read, UPDATE or DELETE also locks what it reads
  (`lockReadGaps`, from `recordForUpdateReads`,
  `recordForUpdateJoinReads`, `lockForUpdateOrdered` via
  `lockOrderedGaps`, and the UPDATE/DELETE paths): through a single
  INTEGER primary key, the rows in the key ranges and gap intervals of
  the key order to the neighbouring live rows, MySQL 8.4's next-key
  choices (`pkKeyRanges`, `lockKeyRanges`; an uncorrelated scalar
  subquery's value counts as a literal, `scalarSubqueryInt`); through a
  secondary index or another key type on an INTEGER/character column, a
  value lock on the values read (`valuePredicate`, `registerPredicate`;
  InnoDB also locks the neighbouring index gaps); otherwise the table
  whole, shared or exclusive (`lockSpace`: the escalation's
  `spaceLocks`, which have shared holders; row locks check them after
  they are taken, `recheckSpace`). A write storing a live row waits for
  another transaction's interval holding its new key or value lock
  holding its row (`lockGapWrite`, `gapWriteWait`; the exclusive row
  lock keeps the row the holder's latest write stores, `rowLock.val`, for
  value locks taken later); gap locks never conflict with each other,
  so two holders inserting into each other's gap deadlock (1213). Held
  until the transaction ends (`releaseGapLocks`). Negative integer keys
  (whose keys do not sort as numbers) and partitioned tables lock the
  table whole; joined tables without a key condition of their own are
  locked whole. `integration/testdata/gap_locks.txt` holds MySQL 8.4's
  answers (`TestGapLocksMatchMySQL`).
- A wait-for-graph deadlock detector with DFS cycle detection and youngest-victim
  abort exists in `pkg/txn/manager.go` and runs every 100ms in the background.
- **Not on the production write path (verified):** `Manager.AcquireLock`/
  `AcquireLockMode` have no callers in `pkg/catalog` or `pkg/engine`, so
  `Transaction.waitingFor` is never populated and the wait-for graph is always
  empty. Real write concurrency is serialized by commit-mutex shards plus
  version-shard write-conflict detection (`GetCurrentVersion` + `readValues`),
  which is what actually prevents lost updates. The detector is effectively dead
  code until the lock manager is wired into the execution path — treat the
  "automatic deadlock detection" guarantee as aspirational, not active.
- Metrics tracked at `/transaction-metrics` endpoint (and Prometheus'
  `cobaltdb_deadlocks_detected_total`/`cobaltdb_lock_timeouts_total`): the
  row lock waits record deadlocks and lock wait timeouts there
  (`WaitRowLock`), since the txn lock manager that was to feed them is unused
- Lock wait timeout: 5s default (configurable via `Options.LockWaitTimeout`)
- Transaction timeout: Optional (configurable via `Options.Timeout`)

## Known Limitations

- **Commits serialize per lock shard** — transactions write concurrently
  (row locks, see Deadlock Detection), but COMMIT validates and applies
  under commit-lock shards, and a running replication master serializes
  replicated writes (`replOrderMu`). A SELECT does not hold writes back
  for its whole run; commits wait only while it registers a copy or a
  snapshot of a table (see the statement-level consistency note below).
- **Effective isolation is Read Committed (plus lost-update prevention), not
  Snapshot Isolation.** This is a valid, ACID-compliant isolation level — Read
  Committed is the *default* in PostgreSQL and Oracle, so this does NOT disqualify
  the engine from ACID compliance; it only means the default option's *name*
  (`SnapshotIsolation`, `pkg/txn/manager.go`) overclaims the read side. Concretely:
  reads consult the live B-tree, not a per-transaction MVCC snapshot (the
  `VersionStore` is write-only in production — `GetAtSnapshot` has no non-test
  callers), so a value committed by another transaction after this one began IS
  visible on a re-read — **non-repeatable reads are possible** (verified by
  `TestAuditIsolationLevelIsReadCommitted`). What IS guaranteed: **dirty reads are
  prevented** (uncommitted writes stay goroutine-local until commit) and
  **write-write conflicts abort one writer, so there are no lost updates** (a
  guarantee *stronger* than plain Read Committed, delivered by optimistic
  read-set/version-shard validation at commit). `REPLACE ... VALUES` inside
  a transaction runs as a buffered DELETE of the rows conflicting on the
  primary key (as a whole, never a composite key's columns one by one:
  `replaceKeySetsLocked`) or any UNIQUE constraint followed by a buffered INSERT
  (`pkg/catalog/catalog_replace.go`), so it is invisible until COMMIT; it
  used to mutate the shared B-tree immediately (pinned by
  `TestReplaceInTransactionIsIsolatedUntilCommit`). It deletes the holders key by key, PRIMARY first, then
  unique keys in MySQL's key order (DELETE triggers fire so). With BEFORE
  INSERT triggers the holders are found from the row the triggers leave:
  the row's INSERT calls `replaceConflictsAfterTriggers` (a context hook,
  `catalog.WithTriggeredRow`, scoped to the table) once they ran; ON
  DUPLICATE KEY UPDATE captures that row the same way and looks the
  conflict up, VALUES() and the row alias included, from it
  (`upsertTriggeredRow`). Without a
  WAL, REPLACE on a table with triggers runs in an implicit transaction
  (`execute`), since the direct path fires no DELETE triggers. `REPLACE ... SELECT`
  (the SELECT is evaluated once, up front) and `REPLACE ... RETURNING` (each
  row's result collected into the statement's capture) take the same
  buffered path. All former direct-path classes are fixed: vector-indexed tables, single- AND composite-PK
  `SET` changes (the composite extension, 2026-10-08, generalizes the
  Phase-2 deferred rekey to `buildCompositePK` over all PK columns — it
  also fixes an autocommit miskey where a composite-PK change updated the
  row under its stale key, making the live tuple re-insertable as a
  duplicate), and partitioned tables. Rollback itself was always correct
  (the undo machinery reverses direct-path writes); only visibility and
  key correctness were wrong. Vector-INDEXED table
  INSERT/UPDATE now buffers like every other table, with HNSW refreshed at
  COMMIT (`applyCommitVectorUpdates`; per `refactor.md` §1.16, option A
  keeps the graph itself commit-time-only while option B's
  `overlayPendingVectorResults`/`overlayPendingVectorResultsRange` make
  in-transaction `SearchVectorKNN`/`SearchVectorRange` see the
  transaction's OWN pending embeddings — new candidates, updated
  distances, tombstone filtering — without touching HNSW); single-column
  PK-changing updates buffer as a
  *deferred rekey* (new-key live write + old-key soft-delete tombstone,
  applied at commit — `bufferUpdateEntry`); and partitioned-table writes
  buffer keyed by their partition tree (statement-routed via
  `getInsertTargetTree`/`entry.treeName`; the read-your-writes overlays
  merge every partition's pending map — `pendingWriteMapsFor`), with the
  vector commit machinery matching partition tree names to their logical
  table (`logicalTreeName`). Each row of an INSERT is routed to its own
  partition (`partitionTreeForRow`: the value is `PartitionInfo.Expr`
  evaluated over the row, the column's, or the first primary key
  column's for KEY (); `partitionForValue` routes it as MySQL does (definitions checked first, `partitionLayoutError` and `partitionColumnsError`, `catalog_partition_check.go`), NULL
  to the first RANGE partition, LIST by `ListKeys`, RANGE COLUMNS by
  `Bound`, 1526 when no partition takes it; KEY tables with
  `PartitionInfo.KeyHash` (every KEY partitioning since, older tables
  keep CRC-32 until repartitioned) hash as MySQL's
  calculate_key_hash_value, `mysqlKeyHash`,
  `catalog_partition_key_hash.go`: integers, DATE, DATETIME, YEAR and
  binary strings; KEY () over a composite key routes by the tuple,
  `partitionTupleColumns`; SELECT reads every
  partition; an UPDATE whose new values route elsewhere moves the row: a
  rekey into the target tree on the buffered path, `updateEntry.targetTree`
  and `undoEntry.newKeyTree` on the direct one (on both, a keyless row takes a
  new row id, `movedRowKey`, as InnoDB; a key may still sit in two
  partition trees, live and tombstone: read the transaction's writes of a
  partitioned table through `pendingRowWrites`, where the live one wins;
  ordered walks and primary key ranges read every partition's keys
  merged, `tableKeyPager`/`partitionPager`, `catalog_partition_pager.go`,
  joins look partitioned tables up through `joinLookupTable`, and
  lookup candidates are put in MySQL's order, range by range and then
  partition by partition, `orderPartitionCandidates`); `t PARTITION (p, ...)`
  becomes a condition routing each row's value,
  `Catalog.PartitionSelection`, added by the engine to WHERE, a LEFT
  JOIN's ON or a derived table, `pkg/engine/partition_selection.go`, and
  INSERT ... PARTITION is checked per row, `checkInsertPartitions`; ALTER
  TABLE ... PARTITION BY / REMOVE PARTITIONING move every row,
  `RepartitionTable`; COALESCE PARTITION, ADD PARTITION PARTITIONS n and
  ADD PARTITION of a HASH/KEY table move every row too,
  `repartitionLocked`; RANGE/LIST COLUMNS and KEY over several columns
  route by the tuple of the row's values (`PartitionInfo.Columns`,
  `PartitionDef.Bounds` with `maxValueBound`, tuple ListKeys by
  `partitionTupleKey`; `partitionSpecFor` converts definitions; no
  pruning), LINEAR HASH/KEY by `linearHashIndex`; COLUMNS text compares
  under the columns' collations (`partitionFolds`); subpartitioning is
  parsed and dropped; code rewriting or reading every row of a table
  goes through its partition trees (`tableDataTreesLocked`, or for
  column DDL and its undo `rowStoreLocked`, one store whose keys carry
  the partition's position, `catalog_partition_rows.go`): the table's
  own tree holds no rows; what a partitioning may read is
  `partitionColumnsError` with `partitionExpressionError`
  (`catalog_partition_expr_check.go`, MySQL sessions); EXCHANGE PARTITION swaps the partition's tree
  with the table's and rebuilds both tables' indexes,
  `ExchangePartition`, while `t PARTITION (p)` selection still routes
  by value, so a row exchanged WITHOUT VALIDATION into the wrong
  partition is not selected there; ALTER TABLE ... ANALYZE/CHECK/OPTIMIZE/REPAIR
  PARTITION parse to a `TableMaintenanceStmt` with `OnPartitions`, and
  the protocol sends an ALTER naming PARTITION through Query,
  `isExecOnlyStatement`); WAL records name the partition tree
  ("table:partition:key") and replay resolves it (`replayTree`).
  Partitioned DELETEs are buffered like the other writes (applied
  directly, a checkpoint during the transaction made an uncommitted delete
  durable); the direct path's undo entries carry the row's tree. Any write
  applied before COMMIT must log through
  `appendDirectWAL`, which makes COMMIT write a commit record for the
  catalog txn ID (the manager commits under its own ID). Remaining: `refactor.md` §1.16.
  Do not rely on
  snapshot/repeatable-read/serializable semantics or phantom protection,
  except for transactions started `WITH CONSISTENT SNAPSHOT` and those of
  REPEATABLE READ sessions (or `BeginWith` `txn.RepeatableRead`), whose
  plain SELECTs read one snapshot, and those of SERIALIZABLE sessions,
  whose plain SELECTs lock what they read; locking reads, UPDATEs and
  DELETEs of both take gap locks against phantoms (see Gap locks above
  and MySQL sessions below; the
  tree-level version history is `pkg/btree/snapshot.go`). Other
  transactions are read committed (READ UNCOMMITTED too: no dirty reads). `BeginWith` refuses `txn.Serializable` with
  `ErrIsolationNotSupported` rather than silently running it as read
  committed.
  - **Lost-update nuance (important).** Two *different* mechanisms deliver the
    no-lost-update guarantee, depending on whether a statement runs in an
    explicit transaction:
    - **Autocommit INSERT/UPDATE/DELETE are serialized**, not conflict-checked.
      The public `Catalog.Insert`/`Update`/`Delete` hold only `c.mu.RLock()` for
      the whole statement, so concurrent writers would otherwise overlap; each
      takes `Catalog.autocommitWriteMu` first, which makes the statement's
      read-modify-write (or check-then-insert) atomic. Clients therefore see
      **no conflict errors** and never need to retry (matching MySQL, which
      blocks rather than aborting). Cost is bounded: measured ~300K INSERT/sec
      and ~208K UPDATE/sec single-worker, ~259K / ~170K at 8 workers.
      **Regression history — two distinct silent-corruption bugs this lock
      fixes; do not remove it without replacing the guarantee:**
      1. *Lost updates.* 8 goroutines each running `UPDATE ctr SET n = n + 1`
         50 times ended at ~45 instead of 400, with *every* statement reporting
         success and `RowsAffected=1`. Pinned by `integration/lost_update_test.go`.
      2. *UNIQUE violation.* `UNIQUE` is enforced by a check-then-insert, so 16
         goroutines inserting the same value all saw "no duplicate" and 3–5 rows
         landed. A duplicate **PRIMARY KEY** is caught regardless because the
         B-tree is keyed on it; **secondary UNIQUE columns were not**. Pinned by
         `integration/write_integrity_test.go`.

      This serialization only covers the *direct* autocommit path, i.e.
      databases without a WAL (`:memory:`) while no transaction holds row
      locks (otherwise the statement runs as an implicit transaction, see
      Deadlock Detection). On a disk database the engine runs
      every autocommit statement as an implicit transaction (a statement
      that loses a commit-time conflict is re-run by
      `executeAutocommitWithRetry`, `autocommit_retry.go`, so clients see no
      conflict errors there either), so both
      guarantees there come from commit-time validation: UNIQUE values
      (columns and unique indexes) are re-validated at COMMIT under commit
      locks (`pkg/catalog/catalog_unique_commit.go`), and without a WAL
      `CommitTransaction` also takes `autocommitWriteMu` so a direct
      autocommit write cannot land between a commit's validation and its
      apply. Pinned by `integration/unique_commit_validation_test.go`.
      COMMIT applies each key's final row only (a DELETE + INSERT of one key
    is one write), and an SQL COMMIT does not flush trees: the WAL makes it
    durable and checkpoints write pages (`commitWindowHook` is a test hook).
  - **Inside an explicit transaction**, writes take row locks (see Deadlock
      Detection): a second writer of a row waits for the first transaction
      and then reads its committed row, as in InnoDB, instead of failing at
      COMMIT. The read-set/version validation below still applies to what
      locks do not cover (FOR UPDATE of keyless tables, views and derived
      tables),
      and a conflicting writer there is aborted at COMMIT, so the
      application must retry. A statement that fails inside a transaction
      leaves the manager WriteSet as before it (`FailedStatement`): its
      buffered rows used to stay there and were replayed after a crash.
      The index paths of UPDATE and DELETE record reads only for rows
      matching the WHERE (`storedRowMatches`), as the scan paths do:
      recording every index candidate made unrelated commits conflict.
      Transaction state is per goroutine: in tests, run the "other
      connection" on another goroutine, or it joins the open `Tx`.

    The write-conflict guarantee (explicit transactions) is: a
    read-modify-write whose read is in the transaction's *read set* aborts at
    COMMIT if a concurrent txn changed the row. That read set is populated by
    **single-statement RMW** inside a transaction (`UPDATE t SET v = v - 1 …`)
    and by **`SELECT … FOR UPDATE`**. All three shapes — autocommit, explicit
    transaction, and `FOR UPDATE` — are pinned by
    `integration/lost_update_test.go`. A **bare
    `SELECT v; … ; UPDATE t SET v = <computed>`** across separate statements is
    NOT protected by default (plain SELECT reads are not tracked) and CAN lose
    updates under concurrency — this is standard Read Committed behavior (same as
    PostgreSQL/Oracle RC). To make that pattern safe, read the rows with
    **`SELECT … FOR UPDATE`**: those rows are locked, so a concurrent writer
    (autocommit too, with or without a WAL) waits for the transaction and then
    applies to its committed row — no lost update (verified by
    `TestAuditSelectForUpdatePreventsLostUpdate` and
    `TestAuditForUpdateBankTransferConserves`); they are also added to the read
    set (first-read-wins read tracking), so where locks do not reach (keyless
    tables, views) a concurrent modification makes the COMMIT fail with a
    conflict and the application retries. `FOR UPDATE` locks the rows of
    single-table queries and of joins/aggregates/subqueries over base tables
    with a primary key (see Deadlock Detection).
    The read set is recorded in a pass separate from the result scan, so a FOR
    UPDATE statement holds `Catalog.forUpdateMu` exclusively while writers
    (direct autocommit statements, commit validate+apply) hold it shared;
    otherwise a write between the two passes made it record a newer row than
    it returned and the lost update passed validation
    (`integration/read_atomicity_test.go`).
  - **Each SELECT sees every commit whole (statement-level consistency;
    fractured reads, T4, fixed).** Commits apply their rows one at a time and
    a SELECT scans without the catalog lock, so it used to see part of a
    commit (a SUM over a constant total came back wrong). Writers now mark
    the tables they apply to (`catalog_apply_guard.go`: an applyGuard per
    table, active while applying, version bumped after; batch commits mark
    their tables after the WAL write, for the tree writes only; direct
    non-buffered statements and REINDEX mark the "" guard every reader
    checks; column DDL marks its table), and `DB.consistentRead`
    (`pkg/engine/read_consistency.go`, around SELECT, CTE and UNION
    execution) reruns a read whose tables were applied to meanwhile, and
    after three tries runs it with writes excluded (`WithWritesExcluded`,
    forUpdateMu held exclusively). A read disturbed on its first try now
    runs once more on a read snapshot of its tables instead
    (`Catalog.BeginReadSnapshot`, `catalog_read_snapshot.go`): the trees
    of the tables and their indexes are snapshotted while no apply runs
    (`holdGuards`) and bound to the goroutine. Tree snapshots
    (`pkg/btree/snapshot.go`) copy nothing: while one is open, every write
    records the value it replaces with the tree's epoch (`recordHistLocked`,
    under the shard lock; a new write path into a shard must call it), and
    the tree's read methods on a bound goroutine resolve each key as of the
    snapshot's epoch. Trees with a memory limit cannot be snapshotted.
    A SELECT of one base table without
    joins or subqueries runs in atomic-scan mode instead
    (`catalog_atomic_scan.go`, `AtomicScanEligible`): its table tree is
    wrapped (`tableTreeForRead`; every select-path read of a table tree
    must go through it) so a scan copies the whole tree while registered
    as a reader of the table's applyGuard (`holdForCopy`; `beginApply`
    waits for readers), the query works on that copy while writes go on,
    and no version check is needed; a read that does not copy (`Get`,
    index lookups) marks the run raw and is checked as before. A single-row write with no index update
    is atomic and unmarked. This is a statement-level guarantee only:
    there is no snapshot across statements (no repeatable read), and a
    read waits out the commits applying to its tables.
- **Coarse-grained locking** — Catalog uses a single `sync.RWMutex`; DDL blocks all DML.
  Reads are *not* fully serialized, despite older notes claiming otherwise: `Catalog.Select`
  takes a **read** lock, and `selectLockedInternal` releases it during the heavy table scan
  (see the lock contract on `selectUnlocked` in `catalog_core.go`) so concurrent writes can
  proceed. Measured concurrent point-SELECT scaling on a 16-core machine is ~260K ops/sec at
  1 worker rising to ~3.3x at 8 workers (`test/concurrency_scaling_bench_test.go`,
  `TestReadScaling`) — contention-limited, but not the ~1.2x lock-bound figure quoted in
  older reports. WITH queries run under the shared lock too: their CTE views and
  results live on the statement's goroutine (`setLocalView`/`viewNamed`,
  `putLocalCTEResult`, `catalog_query_local.go`; name lookups go through
  `viewNamed` or `getViewLocked`, listings read `c.views`), where they used
  to be registered in the shared maps under the exclusive lock, so a slow
  report stalled every statement (`TestWithQueryDoesNotBlockOtherStatements`).
  CREATE INDEX builds its tree under the shared lock with forUpdateMu held
  exclusively (no DML statement or commit runs) and takes the exclusive
  lock only to publish it, building again under it if the schema version
  moved meanwhile (`buildIndexLocked`, `indexBuild.current`); CHECK TABLE
  reads the same way, and `Catalog.Save` (every DDL's persistSchema) stores
  definitions under the exclusive lock but writes pages under the shared
  one with `BufferPool.FlushDirty`, which holds no pool lock during the
  writes (`TestCreateIndexDoesNotBlockReads`, `TestSaveDoesNotBlockReads`).
  Column DDL (ADD/DROP/MODIFY COLUMN, FIRST/AFTER) validates and
  rewrites its rows under the shared lock the same way and takes the
  exclusive one to publish the definition (`runColumnDDL`,
  `catalog_column_ddl_phase.go`): reads of the table wait at its
  applyGuard, and a schema change slipping in before publication makes
  the body put its rows back and run again exclusively
  (`errColumnDDLRedo`; `TestColumnDDLDoesNotBlockReads`,
  `TestColumnDDLKeepsReadsOfTableWhole`). A body must change catalog
  state only after `columnDDLPhase.publish`. ADD/DROP PRIMARY KEY
  (`alterTablePrimaryKey`) runs the same way: rows move to their new keys
  (`moveRows`) and the indexes are rebuilt
  (`rebuildIndexesSharedLocked`: an index whose rebuild changes its
  definition, a fold change or an older composite index gaining NULL
  entries, gets the entries of its new definition, `rebuiltIndexDef`,
  and takes the definition at publication, `applyIndexDefChangesLocked`)
  before the key is published, and both are put back on a redo
  (`TestPrimaryKeyDDLDoesNotBlockReads`,
  `TestPrimaryKeyDDLOfTableRenamedMeanwhile`). A MODIFY that rewrites
  rows rebuilds the indexes the same way before publishing, unless it
  changes a primary key column, whose rows may move to new keys
  (`rebuildTableIndexesLocked` after publication;
  `TestModifyRebuildsIndexesUnderSharedLock`,
  `TestModifyOfTableRenamedMeanwhile`). Writes of the table wait for
  these (writes of other tables do not, see Thread Safety).
  `persistSchema` writes the trees and dirty pages once before taking
  `flushMu` (`preflushForSchema`), so the flush under it, which holds
  every commit back, writes only what changed meanwhile.
  The remaining serialization points are DDL and the single-writer
  commit path.
- **HA / clustering** — No built-in sharding, Raft/Paxos, or automatic failover.
- **Outer queries over derived results** — a SELECT over a derived
  table, a view evaluated as one, or a materialized CTE runs in
  `applyOuterQuery` (`catalog_select.go`), not the table paths; its
  grouped branch (`applyOuterQueryAggregates`) computes nested aggregates
  with `evaluateExprWithGroupAggregatesJoin` and HAVING/ORDER BY over the
  group's rows plus the result columns. Simple views and single CTEs are
  inlined instead (`tryViewSelect`), so test both shapes. Inlining a view
  over a join rewrites the outer query's references to its columns
  (unqualified, or qualified by the view's name or alias) to the view's
  column expressions and keeps the view's own table aliases
  (`rewriteViewRefs`); an outer query naming a column the view leaves out
  evaluates the view as a derived table, so it fails with 1054
  (`outerReadsHiddenViewColumn`); a view whose columns are not plain column
  references, or an outer query with a subquery, is evaluated as a derived
  table instead.
- **Derived ORDER BY** — a mergeable derived table's, view's or CTE's
  ORDER BY without LIMIT holds only when its outer block takes it over
  (no GROUP BY, aggregates, windows, DISTINCT, HAVING or ORDER BY, and
  it is the only source); otherwise it is dropped, as MySQL drops it
  (`catalog_derived_order.go`: `markIgnoredDerivedOrders` marks derived
  queries from `selectLockedInternal`, `selectBlock` and
  `eachDerivedBatch` run them without it, `viewWithoutIgnoredOrder`
  copies a shared view before `tryViewSelect` decides to merge it; a
  view a marked derived query reads drops its ORDER BY too,
  `viewOrdersIgnored`, keyed by goroutine and alias since the block is
  copied as it runs). A merged derived query runs with the plain items its
  outer block does not read as NULLs, a star of its table expanded
  (`narrowedDerived`, `outerReadItems`), so a covering index serves it
  as MySQL's merge does, while a dropped ORDER BY's columns still count
  as read (`blockExtraReads`, read by `coveringReadOrder`); the covering
  order's keys are qualified when a select item is aliased like the
  column (`selectAliasNamed`). A materialized derived result (DISTINCT,
  LIMIT, ...) meets a sort-based grouping in filesort order by the group
  key (`materializedGroupInput`, `catalog_derived_group_sort.go`).
- **ORDER BY resolution** — an ORDER BY item that is not a plain result
  column gets a hidden result column that is stripped before returning:
  `addHiddenOrderByCols` (single table, including window functions),
  `resolveHiddenJoinOrderByCols` (JOINs, evaluated on the joined row; an
  unqualified joined table's column by name) and
  `addHiddenGroupOrderByExprs` (grouped queries, evaluated per group like a
  SELECT expression with embedded aggregates). A resolver that cannot find a
  column must never skip the item silently — that returned unsorted rows.
  `resolvePositionalRefs` rewrites `ORDER BY n` to the n-th SELECT expression
  (and, in joins, an unqualified GROUP BY or ORDER BY name to the select
  list's column of that name, `selectColumnNamed`, as MySQL resolves it;
  a qualified star counts as its base table's columns, `starColumnLookup`).
  A bare ORDER BY/GROUP BY name naming two different select items
  (alias or column name; stars expanded from definitions) is 1052 before
  any rewrite (`checkOrderGroupNames`, `catalog_order_name_ambiguity.go`,
  MySQL's find_item_in_list; whole statements only). A SELECT DISTINCT's
  ORDER BY reading a column the select list lacks is 3065 in MySQL
  sessions (`checkDistinctOrderBy`, `catalog_distinct_order_check.go`,
  on the ONLY_FULL_GROUP_BY check's `newSourceBlock`; whole statements).
  A qualified star names an aliased table by its alias only
  (`starQualifies`): `t.*` with `t AS t2` also joined is t's columns.
  A single-table `ORDER BY <cols> DESC LIMIT n` whose columns end an index
  (other index columns fixed by WHERE equalities) returns tied rows in
  descending key order, as MySQL's backward index scan does
  (`indexBackwardTies`, `TableSnapshot.BackwardTies`: the key-ordered rows
  are reversed before the stable sort). In MySQL sessions other
  single-table ORDER BYs over a table read in primary key order (INTEGER
  key or none, or a range of it; no index whose leading columns are the
  sort keys, none on a WHERE column, none covering the statement; a
  WHERE of primary key ranges only, without LIMIT, is read and sorted
  even when such an index exists, unless the index covers the statement
  and the WHERE is `id <> v`, `pkRangeRead`) whose
  sort fits MySQL's sort buffer leave ties as MySQL 8.4's filesort does (`mysqlFilesortPlan`,
  `catalog_filesort_ties.go`: ports of libstdc++'s std::sort and
  nth_element and of the Bounded_queue heap, chosen as filesort chooses,
  the estimate being the table's or the key range's rows,
  `pkRangeRows`, which reads `id <> v` as the ranges around v; a TEXT or
  BLOB key or column read counts as max_sort_length bytes and takes no
  bounded queue, `filesortLOB`; past 100 rows the sort algorithm needs
  each key's kind, and an expression key has one when it is integer
  arithmetic or a string function of a 0900-collated character column,
  numbers allowed (`expressionSortColumn`), else MySQL's order is not
  followed; an ORDER BY of constants only, a
  literal select item named by position or alias included, is no sort,
  `constantOrderBy`; `TestFilesortTiesMatchMySQL`; MySQL's own estimate lags
  after bulk changes until InnoDB's statistics catch up)
  and substitutes SELECT aliases inside ORDER BY expressions. Without
  ORDER BY, a whole single-table statement whose columns a secondary
  index covers (primary key columns included) gets that index's key
  order (columns, then the primary key) as an implicit ORDER BY, the
  index chosen as find_shortest_key does (`coveringScanOrder`,
  `catalog_covering_order.go`, `mysqlKeyPartLength`; a SELECT DISTINCT
  of plain columns without LIMIT reads the covering index they lead,
  in their order first, `distinctOrderIndex`; a WHERE naming a
  column that leads another key leaves it; a merged view's statement
  counts as whole, `markWholeStatement`, as do query blocks run on
  their own, `selectBlock` (derived tables, CTEs and a WITH's main
  query, set operation branches of derived results, materialized views;
  not a derived query an outer query only counts, `markOrderFreeDerived`,
  which skips the sort) and scalar subqueries (`EvalSubquery`; not IN/EXISTS, whose order
  does not matter), and so does an INSERT ...
  SELECT source, whose ORDER BY then keeps it from streaming, its rows
  inserted at the end; a star counts when an index holds every column
  with the primary key; the row picks of UPDATE/DELETE
  ... LIMIT and UPDATE IGNORE, `catalog.BindRowPick`, read in
  `rowPickOrder` instead: the one secondary index whose first column a
  WHERE conjunct bounds by constants (MySQL's range access), else key
  order:
  `TestDataChangeRowPickOrder`); ungrouped order-sensitive
  aggregates read their rows in it (`ungroupedCoveringOrder`, through
  `filesortGroupInput`; `SetCoveringScanOrder`, `TestCoveringIndexScanOrder`).
  GROUP BY follows the same reads (`TestGroupByIndexReadOrder`): one
  grouped through an index (`groupReadIndex`) feeds its rows in that
  index's order (`groupIndexRowOrder`) and a descending first part orders
  the groups descending (`groupBySpec.desc`, honored by every group-key
  sort: `groupOrderByKey`, spilled placement); one grouped in a temporary
  table feeds the covering index's order (`groupedCoveringOrder`); a
  sort-based one sorts the covering scan (`filesortPlan.inputCols`/
  `inputDesc` from `coveringScanIndex`); and a GROUP BY of a unique key
  without aggregates is a plain scan (`groupingRemoved`). The orderings
  that feed rows (these and `ungroupedCoveringOrder`) read and sort every
  row, so they apply to tables of up to `groupCoverMaxRows` (16,384)
  rows. An ORDER BY a covering index leading with its columns serves
  (same or all reversed directions) gets the index's other columns and
  the primary key as tie-breakers (`coveringOrderTies`,
  `TestOrderByCoveringIndexTies`), except one item with LIMIT, which
  keeps the ordered index walk (`orderedLimitShape`). An ENUM
  column sorts by declaration position and a SET column by its bit mask,
  as MIN/MAX of an ENUM column do in a grouped ORDER BY
  (`markEnumSelectCols`; `selectColInfo.enum` from `orderValues`,
  `catalog_enum.go`; single-table and grouped queries; joins and derived
  results through `markOrderByTexts`, a derived column reading an
  ENUM/SET column carrying `enumMarker` with the column's collation,
  `enumCollation`, which a set operation keeps only beside NULL
  branches, as MySQL's column is a string beside any other). In a
  number context an ENUM is its position (`query.EnumEvaluator`,
  `EvalContext.EnumOrdinal`: arithmetic, comparisons with numbers, IN
  lists of number literals (a list mixing numbers and strings compares
  per item, `enumMixedIn`), BETWEEN numbers, INTERVAL amounts and numeric
  function arguments, `enumArgsAsNumbers`/`enumNumberArgs`; SUM/AVG/STD/VARIANCE arguments are rewritten to
  `col + 0` by `enumAggregatesAsNumbers`, `catalog_enum_aggregate.go`,
  which also reads hex literals and IF/CASE choosing one,
  `query.HexValued`, and outer aggregates in subqueries,
  `FunctionCall.OuterAggregate`), and a number written to it
  stores the value at that position (`enumValueForNumber`; a numeric
  DEFAULT must name a member and stores the member at its position,
  `numericListDefault`; a whole-number
  string that is no member too, as MySQL reads it; '0' stores the error
  value '' with no error, `catalog_enum_zero.go`, its slot marked for
  the implied check, `noteEnumZero`/`takeEnumZero`); A SET
  value in the same contexts is its bit mask (`setBitmask`), and a number
  written to a SET names members by bits (`setValueForNumber`;
  FIND_IN_SET of a constant in a SET column is the member's position in
  the definition, `query.SetMemberEvaluator`), while
  text is normalized to declared members in order (`normalizeSetText`,
  1265 for an unknown part); the checks
  run only once a table has an ENUM or SET column (`Catalog.enumColumns`).
  A condition reads them by number too (`temporalTruth` asks
  `EnumOrdinal`, as does `evaluateWhere`), and `EnumOrdinal` also gives
  DAYNAME()'s number in number contexts (`daynameNumber`: WEEKDAY's,
  Monday 0), as MySQL's Item_func_dayname does. NULLs sort
  first ASC / last DESC, as in MySQL and SQLite (`compareValues` treats NULL
  as the smallest value; NULLS FIRST/LAST override it). An ORDER BY
  <indexed text column> ASC walk therefore needs a column without NULLs
  (NOT NULL, or an index with an entry per row).
- **Window functions over groups** — grouped columns a window reads but the
  SELECT list omits are hidden group columns named after the column
  (`addHiddenWindowGroupColumns`). Grouped queries (single table and
  joins) compute their windows over all groups, then ORDER BY, DISTINCT,
  OFFSET and LIMIT (`groupedWindows` in `selectLockedInternal` defers
  `applyGroupByPostProcessing`); aggregates read only by windows are
  hidden group columns (`windowAggregateRefs`) on both paths, as are the
  aggregates around an embedded window (`SUM(v) / SUM(SUM(v)) OVER ()`),
  which the embedded-window pass substitutes from them. Window
  PARTITION BY/ORDER BY expressions over groups (`YEAR(d)`) are hidden
  group columns as well (`addHiddenWindowGroupColumns`).
- **HAVING evaluation** — `evaluateHaving` resolves names over the group's
  result columns (aggregates substituted, SELECT aliases) followed by one
  of the group's table rows (single table) or joined rows (joins), so a
  grouped column absent from the SELECT list is readable.
- **HAVING names (MySQL sessions)** — `checkHavingNames`
  (`catalog_having_names.go`, whole statements in `selectLockedInternal`
  and WITH queries in `executeCTELocked`; only with `GroupByChecks`)
  refuses a HAVING column of the block's own tables that is neither a
  select alias, a select item (aliased or under a star), a GROUP BY
  column nor an outer block's column (1054 'having clause'); aggregates
  and subqueries are not entered, and blocks with sources of unknown
  columns or USING/NATURAL joins are skipped. The embedded API keeps
  SQLite's HAVING over any column.
- **HAVING without grouping** — a query with HAVING but no GROUP BY and
  no aggregate filters rows: `havingAsRowFilter` (`catalog_having_filter.go`,
  at the start of `selectLockedInternal`) moves the condition, SELECT
  aliases substituted, into WHERE; only the grouped paths read HAVING.
- **Aggregates over no rows** — an aggregate query without GROUP BY
  returns one row for empty input; its non-aggregate items are evaluated
  on an all-NULL row (`fillEmptyAggregateConstants` for single-table and
  join queries, the empty group of `applyOuterQueryAggregates`), so
  constants keep their value as in MySQL.
- **WITH ROLLUP** — `SelectStmt.Rollup`; `selectRollup`
  (`catalog_rollup.go`, called first in `selectLockedInternal`) runs the
  SELECT once per GROUP BY prefix, rolled-up group expressions outside
  aggregates read as NULL and `GROUPING(e)` as 1/0 (`rollupSubstitute`),
  with the group values appended as hidden key columns to order the rows
  as MySQL does (ENUM keys by position, case-insensitive ones folded,
  `rollupKeyOrder`); ORDER BY/LIMIT run over the merged result. Every
  level meets its rows in MySQL's order for the whole GROUP BY list
  (`bindRollupSort`, `rollupSortGroups`: the filesort by it, forced, or
  key order when an index leads with it), not its own prefix's.
  The index read is the `ordered` one of `groupIndexRead` (a WHERE on
  other columns filters it; one leading another key sorts instead).
  GROUPING(a, b) is a bit mask; an ORDER BY GROUPING reads each merged
  row's level from a hidden column (`groupingByLevel`), and a GROUPING
  inside an aggregate is 0 (`rollupGroupingOnly`); 3602 is
  `rollupGroupingError`, 1111 the parser's `groupingUseError`. GROUP BY
  naming an aggregate select item is 1056 (`checkGroupOnAggregate`).
  JSON_ARRAYAGG/JSON_OBJECTAGG keep MySQL from grouping through an index
  (`jsonAggregates` in `groupIndexRead`): it sorts, reading a covering
  index leading with the GROUP BY columns in key order
  (`filesortPlan.keyInput`).
- **DISTINCT aggregates** — SUM/AVG(DISTINCT) of a DECIMAL argument
  round each value to the argument's scale before telling values apart
  (`distinctDecimalArgs`, also in the streamed folder's `feed`), as
  MySQL's Aggregator_distinct stores them; SUM/AVG(DISTINCT) of a DOUBLE argument add
  the distinct values in ascending order (`sortedDistinctNumbers`), as
  MySQL's sorted tree does; such aggregates do not stream
  (`distinctApproxSums`; a grouped join's never). The parser refuses
  DISTINCT where MySQL's grammar has none (`noDistinctAggregates`, 1064),
  GROUP_CONCAT(ALL), and DISTINCT window aggregates but MIN/MAX and
  GROUP_CONCAT windows (1235).
- **Statistical window aggregates** — STDDEV/VARIANCE and BIT_AND/OR/XOR
  OVER (...) are computed by `evalWindowStatAgg` (explicit frame, else up
  to the last peer with ORDER BY, else the partition); BIT_* aggregates
  share `computeStdevVar`'s dispatch (`computeBitAggregate`, unsigned
  64-bit, empty input: all ones / 0). STD/VARIANCE results are DOUBLE
  (`doubleFunctions`; window functions through the `*WindowExpr` case of
  `approximateExpr`), so ROUND of them rounds half to even.
- **Window result order** — windows are evaluated in MySQL's order
  (`windowEvalOrder`, Window::reorder_and_eliminate_sorts: a later window
  sorting like the current one is swapped next to it; the streamed stages
  too), and `evaluateWindowFunctions` leaves the rows in
  the last sorted window's order (each window partitions the rows in the
  previous window's order; partitions by key, `windowRowOrder`,
  `permuteRows`, which also permutes fullRows in place so callers stay
  aligned), as MySQL returns them without ORDER BY (windows that all
  have an empty OVER () get the rows sorted by the statement's ORDER BY
  first, `emptyWindowsPreSort`, `catalog_window_presort.go`: not
  grouped, no window or RAND in the ORDER BY, a join's ORDER BY of its
  first table only; the streamed path declines them); an ORDER BY's stable
  sort then leaves tied rows in that order, as MySQL's
  (`TestWindowOrderByTiesKeepWindowOrder`); windows with an empty OVER ()
  do not reorder. In MySQL sessions a single-table statement MySQL reads
  by a table scan (`filesortTablePlan`) sorts each window's rows as
  filesort does, ties included (`windowFilesortOrder`,
  `catalog_window_filesort.go`; a window ordered like the previous one,
  `sameWindowOrdering`: PARTITION BY then ORDER BY keys, is not sorted
  again), and its ORDER BY is a
  filesort of the windowed rows without a bounded queue
  (`windowsLeaveOrderBySort` in `mysqlFilesortPlan`), as MySQL's
  (`TestMySQLWindowFilesortTies`); tables whose rows fit the sort buffer
  are not streamed (`windowStreamFor`).
- **Group order** — without ORDER BY, single-table GROUP BY groups come
  in first-appearance order (the parallel path too,
  `parallel.ParallelGroupByOrdered`), or sorted by key when MySQL's plan
  sorts them (`sortedGroupOrder`, `catalog_group_order.go`: sort-based
  aggregates, `sortBasedAggregates`, MIN/MAX(DISTINCT) not among them, or
  GROUP BY columns leading an index with a WHERE on that index's columns
  only; GROUP BY t.col counts as the column). In MySQL sessions a
  sort-based grouping MySQL reads by a table scan feeds its rows in the
  order its filesort by the group key leaves them (`groupFilesortPlan`,
  `filesortGroupInput`, `catalog_filesort_ties.go`; the full pass, not
  streamed; a WHERE giving no key range, an OR with a side naming no key
  column or a LIKE starting with a wildcard, is such a scan,
  `whereReadsNoKeyRange`), which decides a case-insensitive group's spelling and
  GROUP_CONCAT's order without ORDER BY; an ORDER BY of the leading GROUP
  BY columns gives that sort its directions (`groupSortDesc`). Their
  ORDER BY then sorts the groups (key order when MySQL's plan sorts them,
  `groupsSortedByKey`; extended by the other GROUP BY columns when it
  names the leading ones, `groupPrefixOrderBy`) leaving ties as filesort
  does (`groupOrderPlan`: a temporary table's estimate is unknown, so a
  LIMIT takes the bounded queue; sorted groups only without LIMIT, as
  MySQL estimates them from statistics; none when costs decide how MySQL
  reads the rows, `groupReadAmbiguous`). With ORDER
  BY the GROUP BY columns all DESC (aliases too) and such an index, MySQL
  scans it backward, also filtering a WHERE on other columns unless it
  names another key's first column (`whereLeadsOtherKey`): each group's
  rows are then accumulated in reverse key order (`groupsReadBackward`),
  which decides floating sums, STD/VARIANCE digits, GROUP_CONCAT without
  ORDER BY and a case-insensitive group's spelling. Grouped
  joins sort only for sort-based aggregates (`sortedJoinGroupOrder`);
  rows inside a joined group keep the join's order, which in MySQL
  depends on its join order.
- **Window function arguments** — NTILE's count and LAG/LEAD's offset
  are checked against MySQL's stable-integer grammar while parsing
  (`windowIntegerArgument`, `pkg/query/window_arguments.go`) and their
  constant values, with NTH_VALUE's row number, by `windowArgumentValues`
  (1210, mapped by `windowArgumentsMessage` in the protocol).
- **Window null treatment** — FROM FIRST and RESPECT NULLS before OVER
  are consumed by `windowNullTreatment`; FROM LAST, IGNORE NULLS and
  GROUPS frames are 1235 (`notSupportedYet`), as MySQL parses but does
  not run them.
- **Window frames** — explicit ROWS and RANGE frames are resolved by
  `windowFrameResolver` (`catalog_window.go`); a frame starting at
  UNBOUNDED PRECEDING extends one accumulator from row to row
  (`evalWindowAggPrefixFrame`, adding values in the same order as a full
  pass), others sum each frame (`windowFrameRows` counts the rows
  visited); RANGE uses peers for CURRENT
  ROW and value distance for `n PRECEDING/FOLLOWING` (one numeric ORDER BY
  item; a fractional n is `WindowFrameBound.Fraction`, refused for ROWS
  with 3586) and for `INTERVAL n unit PRECEDING/FOLLOWING` (`WindowFrameBound.Unit`;
  the key is a time, kept as Unix seconds, shifted by `shiftUnixSeconds`;
  compound units become MONTH or MICROSECOND offsets when parsed, a
  fraction rounds except SECOND's, kept as microseconds). Named windows (`WINDOW w AS (...)`, `OVER w`, `OVER (w frame)`)
  Frame bounds are checked when parsed (`frameBoundsError`: 3584, 3585,
  3586 for an end before the start's side).
  are expanded on the token stream before parsing (`expandNamedWindows`,
  `pkg/query/parser.go`; a window starting with another's name extends it);
  window names are statement-wide. MySQL's window name errors
  (3579-3583, 3591) come from `namedWindowError`
  (`pkg/query/window_names.go`), which `Parse` returns first; FOR
  UPDATE OF targets are checked by `lockingTargetError` (3568/3569).
  Each SELECT block's aggregates and window functions are placed as
  MySQL allows when it is parsed (`groupFunctionUseError`,
  `pkg/query/group_function_use.go`: 1111 nested or in GROUP BY, 3593
  in GROUP BY/HAVING/an aggregate's arguments; 3595 on the tokens).
- **Warnings (diagnostics area)** — catalog code records conditions on
  the statement's goroutine (`noteWarning`/`noteNote`,
  `catalog_warnings.go`; lent to parallel workers with the clock, reset
  before a statement restarts, `catalog.ResetWarnings`; multi-row
  INSERTs set the row warnings and strict conversion errors name,
  `setWarningRow`, UPDATE the rows it read up to the row, matched or
  not, as MySQL counts them (`updateSnapshot.readRows`, the direct
  path's `read`; a primary key range, ORs of ranges included, reads only
  its rows, `updateReadRange`; with ORDER BY the matched row's ordinal)
  and ALTER MODIFY its scanned row's, LOAD DATA its batch offset, `SetWarningRowOffset`);
  `DB.Exec`/`Query`
  bind a collector for session statements and store the conditions in the
  session (`pkg/engine/diagnostics.go`), except for SHOW WARNINGS/ERRORS/
  COUNT, which read them. The protocol records errors
  (`Session.RecordError`, after the warnings the failed statement
  raised, `recordFailureConditions`), words conditions with its error mapping
  (`SetConditionFormatter`, `mysqlErrorText`) and sends the count in OK/EOF
  packets. A new lenient path (a value changed instead of an error)
  should call `noteWarning` with the strict error. A row's conditions
  naming a column are put in the statement's assignment order when its
  row number changes (`setWarningColumns`, `sortRowConditions`), as MySQL
  stores fields one by one; an INSERT's 1048 is noted once per column
  (`insertNullToImplicitDefault`, `noteWarningOnce`). Conversions used only
  for lookups use `quietArithmeticOperand`.
- **MySQL sessions and dumps** — `engine.Session` (attached per MySQL
  and native-protocol connection with `engine.WithSession`) holds `FOREIGN_KEY_CHECKS` and
  user variables set by SET (`session.go`); `DB.execute` binds
  `Catalog.DisableForeignKeyChecks` to the statement's goroutine while the
  session has checks off, and the catalog's child checks
  (`enforcedForeignKeys`), the enforcer's parent actions and DROP TABLE's
  reference check honor it. Without a session SET has no effect. A
  statement that mentions `@` in a session with variables is parsed again,
  uncached, by `query.ParseWithVariables` (`runStatement`), which turns
  `@v` into its value (unset: NULL) and session-set `@@v` (e.g. the MySQL
  server's `@@version`) into theirs; other `@@v` (any `session.`/`global.`
  scope) evaluate to the defaults in `systemVariableValue`, falling back to MySQL
  8.4's own defaults (`mysqlVariableDefaults`, generated from a MySQL
  server; listed by SHOW VARIABLES, in byte order of names, switches
  ON/OFF by `mysqlBooleanVariables`). When every
  assignment of a SET parses as `name = expression`
  (`SetVarStmt.Assignments`), user variables get the evaluated value
  (`DB.setAssignmentValue`, so subqueries and functions work); other SET
  forms keep the text path (`Session.applySet`). SET sql_mode is
  normalized as MySQL stores it (`normalizeSQLMode`, `sql_mode_names.go`:
  combination modes expanded, bit order, 1231 for an unknown mode); other
  session variables keep their value in `Session.systemVars`
  (`setSwitchLocked`'s default; ON/OFF are 1/0), SET GLOBAL/PERSIST
  leaves the session alone (`globalScope`), and `sessionReadOnlyVariables`
  are 1621. Names outside MySQL 8.4's variables are 1193, read or SET
  (`catalog.IsSystemVariable`, `mysqlVariableNames`, generated from a
  MySQL server; removed ones old drivers read, `legacyVariableNames`,
  still answer, read and SET), and integer variables check SET values against their
  ranges (`catalog.IntegerVariableValue`, `mysqlIntegerVariables`: 1232,
  clamped with 1292), switches take 0, 1, ON or OFF
  (`catalog.BooleanVariableValue`: 1231, a fraction 1232), ENUM variables
  their names or indexes (`EnumVariableValue`, `mysqlEnumVariables`),
  optimizer_switch/optimizer_trace merge flag items into the current value
  (`FlagSetVariableValue`), and block_encryption_mode, which AES_ENCRYPT
  reads (`catalog_aes_modes.go`), only MySQL's modes; scope comes first
  (`catalog.VariableScopeError`, the generated
  `catalog_mysql_variable_scopes.go`: 1229/1228/1238; `variableScope`
  needs the scope word followed by '.' or a space). sql_require_primary_key refuses CREATE TABLE without a primary
  key and DROP PRIMARY KEY (3750, `requirePrimaryKey`). `SELECT @...` is
  executed by the engine, not answered by the protocol.
  MySQL protocol sessions (`updateSetIsSequential`) refuse a subquery of
  UPDATE/DELETE/INSERT ... VALUES that reads the changed table outside a
  derived table (1093 naming the table's alias when it has one,
  `targetTableInSubquery`,
  `update_target_subquery.go`), before `checkSafeUpdate`.
  `sql_safe_updates` is checked at the top of `DB.Exec`
  (`checkSafeUpdate`, `safe_updates.go`), before ORDER BY/LIMIT rewrites.
  Sessions follow MySQL's transaction rules (`sessionTxnPrologue`,
  `session_txn.go`): COMMIT/ROLLBACK without a transaction are no-ops,
  AND CHAIN begins the next transaction with the same access mode and
  RELEASE closes the connection after the answer (`completeTransaction`,
  `Session.TakeRelease`, read by the protocol's `handleCommand`),
  BEGIN inside one commits it,
  DDL and the rest of MySQL's implicit-commit list commit an open
  transaction first (`causesImplicitCommit`; temporary tables exempt and
  never undone by ROLLBACK; UNLOCK TABLES only after LOCK TABLES,
  `holdsTableLocks`, or mysqldump --single-transaction loses its snapshot), while the embedded API keeps DDL
  transactional. With `autocommit = 0` a write,
  `SELECT ... FOR UPDATE` or SAVEPOINT begins a transaction (reads do not,
  so an idle connection holds none, except a REPEATABLE READ session's
  SELECT of a table, `startsReadView`, which begins one for its read view; SAVEPOINT without a transaction under
  autocommit is a no-op, ROLLBACK TO one is 1305); turning autocommit on commits.
  Access modes (`session_txn_mode.go`): `SET SESSION TRANSACTION READ
  ONLY` / transaction_read_only make the session read-only, `SET
  TRANSACTION READ ONLY` sets `Session.nextTxnReadOnly` until a COMMIT or
  ROLLBACK (1568 inside a transaction), BEGIN without READ ONLY/WRITE
  takes the session's mode, and `DB.execute` refuses an autocommit write
  of a read-only session (checked before its implicit transaction
  begins, `explicitTxn`); temporary tables are exempt
  (`writesTemporaryOnly`). The MySQL
  protocol's status flags come from `MySQLClient.statusFlags`. Named locks
  (`GET_LOCK` family, `named_locks.go`) are evaluated by the engine as
  top-level items of a SELECT without FROM (`evalNamedLockFunctions`) and
  belong to the session; servers call `DB.ReleaseSessionLocks` when a
  connection ends or is reset. MySQL sessions read `"text"` as a string
  (`Session.SetDoubleQuotedStrings`, off again with sql_mode ANSI_QUOTES)
  and `||` as OR (`ParseOptions.PipesAsOr`, `Session.pipesAreOr`; off with
  PIPES_AS_CONCAT or ANSI); with NO_BACKSLASH_ESCAPES string literals
  keep backslashes and LIKE gets ESCAPE '' (`ParseOptions.NoBackslashEscapes`,
  the lexer's `noBackslashEscapes`; `Session.NoBackslashEscapes`, which
  also sets the protocol's status flag 0x0200; COM_STMT_PREPARE's syntax
  check and multi-statement splitting still read backslashes as escapes);
  such statements, like those with session variables, are parsed per
  session with `query.ParseWith`, uncached. With
  COM_STMT_PREPARE learns columns through `DB.PrepareColumns` (kept per
  connection by statement text, `prepare_cache.go`, while `DB.SchemaVersion`
  and the database are unchanged; SET/USE clear it) (the SELECT
  runs with LIMIT 0, which `scanTableRows` answers without reading, so
  its column types are the declared ones alone: Prisma types results
  from them, and an untyped column reaches it as a string; check new
  expression kinds with a prepare, e.g. node mysql2 `prepare`, and
  NULL parameters; GET_LOCK is not called). With
  `CLIENT_MULTI_STATEMENTS` the MySQL server splits a COM_QUERY with
  `query.SplitStatements` (`handleQueryText`); result senders must
  continue `c.sequence` rather than restart at 1. `CREATE DATABASE` and `ALTER
  DATABASE` (`CreateDatabaseStmt`, `AlterDatabaseStmt`):
  their CHARACTER SET/COLLATE options set the database's default
  collation (`Catalog.SetSchemaCollation`, kept in the catalog tree;
  CREATE DATABASE only for a new name of a database without tables): new
  tables without their own take it, and @@collation_database, SCHEMATA
  and SHOW CREATE DATABASE report it, while @@collation_server,
  @@collation_connection and string literals keep the server's
  (`ServerCollation`). Multi-database mode routes ALTER DATABASE of
  another database to its engine (`alterDatabaseCollation`). Neither
  creates anything unless
  the server runs with `-multi-database` (`pkg/protocol/mysql_databases.go`:
  `Databases` holds one engine instance per database under
  `<data>/databases/<name>/`; the protocol answers USE/CREATE/DROP
  DATABASE itself and binds each connection to its database,
  `MySQLClient.engineDB`, cleaning up every database it used; USE moves a
  transaction that has done nothing, `DB.TransactionUntouched`, as
  mysqldump --single-transaction needs,
  `connectionDBs`; names the default database knows stay with it,
  `DB.KnowsDatabaseName`); `DROP
  DATABASE` (`DB.dropDatabase`, `drop_database.go`, run from `DB.Exec`)
  drops every object (events too), one DROP statement each, but only for a name clients
  used (session database, `DefaultSchemaName`, `DB.NoteDatabaseName` from
  the handshake, USE and CREATE DATABASE; kept in the catalog tree as
  "schema:<name>", `catalog_schema_names.go`, loaded on open and listed by
  SHOW DATABASES and SCHEMATA, `Catalog.DatabaseNames`; CREATE DATABASE is
  in `isSchemaDDL` so the name is persisted; an information_schema query
  with `<x>_SCHEMA = 'name'` for a recorded name reports its rows under
  that name, `informationSchemaNamedSchema`); and
  `START TRANSACTION WITH
  CONSISTENT SNAPSHOT` (`BeginStmt.ConsistentSnapshot`) gives the
  transaction a read snapshot of every table (`Catalog.BeginReadSnapshot`,
  `SetTransactionSnapshot`, released by `unregisterGoroutineTxn`): its
  SELECTs read the database as of its start, while DML, locking reads and
  COMMIT validation read current rows (InnoDB's behavior), so `mysqldump
  --single-transaction` is consistent across tables. A REPEATABLE READ
  session's transaction (SET [SESSION] TRANSACTION
  ISOLATION LEVEL, transaction_isolation) takes that snapshot at its
  first consistent read instead, as InnoDB assigns its read view
  (`pkg/engine/read_view.go`, `Catalog.DeferTransactionSnapshot`,
  `ConsistentReadSnapshot`, `catalog_read_view.go`); every SELECT path
  gets its view through `DB.transactionReadSnapshot`, which skips reads a
  data change or CREATE TABLE ... SELECT makes for itself
  (`withCurrentRead`: current rows, as InnoDB's locking reads). A table
  whose definition changed after the view was taken (CREATE, TRUNCATE,
  column and index DDL: `noteTableDefinition`, `Catalog.tableDefinedAt`;
  RENAME keeps it; the transaction's own changes and temporary tables
  exempt) fails the read with 1412 (`ErrTableDefinitionChanged`). ROLLBACK
  TO a savepoint set before the transaction did anything ends a view
  taken since (`savepointEntry.idle`), as MySQL rolls back InnoDB's whole
  transaction then. WITH CONSISTENT SNAPSHOT in a session that chose
  another level is ignored with warning 138 (one that chose none, the
  server's READ-COMMITTED default, still takes it).
  `integration/testdata/repeatable_read_view.txt` holds MySQL 8.4's
  answers (`TestRepeatableReadViewMatchesMySQL`). A SERIALIZABLE
  transaction takes no view: as InnoDB, every plain SELECT it runs (also
  with autocommit off, which begins it) is a locking read FOR SHARE of
  current rows, each query block converted (`serializableReads`,
  `pkg/engine/serializable_reads.go`: subqueries, derived tables, CTEs,
  set operation branches; not SELECT ... INTO, which stays a consistent
  read; a view or CTE merged into the outer query keeps
  the locking clause, `tryViewSelect`; a nested block's clause puts the
  enclosing one's lock mode back when it ends), so another transaction's
  write to a row it read waits, and its read of a row another
  transaction wrote waits; an autocommitted SELECT stays a consistent
  read. Rows are locked where FOR SHARE locks them, with gap locks (an
  insert into a range it read waits, MySQL's 1205), which autocommit
  writes wait for on a database without a WAL too (see Deadlock
  Detection).
  `integration/testdata/serializable_reads.txt` holds MySQL 8.4's answers
  (`TestSerializableReadsMatchMySQL`). transaction_isolation
  and transaction_read_only have MySQL's three scopes
  (`setTransactionVariable`, `session_txn_mode.go`): GLOBAL/PERSIST set
  the server's value (`catalog.SetServerTransactionIsolation`/
  `...ReadOnly`; server `-transaction-isolation`, `[mysql]
  transaction_isolation`; admin-only over the MySQL protocol, 1227,
  `engine.SetsServerVariables`), which `NewSession` copies (a session
  starting with the built-in READ-COMMITTED has chosen no level,
  `Session.isolationDefault`); SET [SESSION] sets the session's; SET
  TRANSACTION and `SET @@transaction_isolation` with no scope the next
  transaction's (1568 inside one), used up by it or by an autocommit
  statement that succeeds and reads or writes a table
  (`endAutocommitStatement`). tx_isolation/tx_read_only are aliases (MySQL
  8.4 has removed them, 1193). SHOW GLOBAL VARIABLES and
  GLOBAL_VARIABLES read the server's values, SESSION_VARIABLES the
  session's (`catalog.SessionVariableReader`).
  `integration/testdata/isolation_scopes.txt` holds MySQL 8.4's answers
  (`TestIsolationScopesMatchMySQL`). Table locks (`pkg/engine/table_locks.go`): `LOCK TABLES t READ|WRITE`
  and `FLUSH TABLES WITH READ LOCK` belong to the session and hold back
  other sessions' writes to the locked tables (any table for the global
  lock) - statements in `DB.execute` (`enterTableWrite`, by
  `query.RequiredTableAccess` non-SELECT actions) and COMMITs (by
  `Catalog.PendingWriteTables`, also in `Tx.Commit`) - until UNLOCK
  TABLES, another LOCK TABLES, BEGIN or `ReleaseSessionLocks`; reads are
  never blocked, and a write to an own READ-locked table fails (1099).
  Writers hold `tableLockManager.gate` shared while they check and write;
  a new lock drains it, so no write straddles the lock. Waits end after
  50 s (1205) or with the statement's context. Other FLUSH statements, and LOCK INSTANCE FOR BACKUP /
  UNLOCK INSTANCE, are accepted (`FlushStmt`).
  RESET PERSIST, PURGE BINARY LOGS, ALTER INSTANCE, INSTALL/UNINSTALL
  PLUGIN|COMPONENT and CLONE are `query.ServerAdminStmt`
  (`pkg/query/server_admin.go`), answered as a MySQL 8.4 server without a
  binary log, keyring or clone plugin (`executeServerAdmin`,
  `pkg/engine/server_admin.go`; RESET PERSIST knows the names SET PERSIST
  set since start, `DB.persisted`); their errors are `engine.CodedError`,
  sent with its code and text unchanged.
  HANDLER statements (`query.HandlerStmt`, `pkg/query/handler.go`;
  `pkg/engine/handler.go`): a session's open handlers
  (`Session.handlers`) keep the index read and the order columns' values
  of the last row (the index's columns, then the primary key's); each
  READ is a SELECT ordered by them past that position (NULLs first, a
  keyless table continued by count), and a dropped table's handler
  closes at its next READ.
  XA transactions (`pkg/engine/xa.go`, parsed by `parseXA`): a session's
  branch (`Session.xa`) is an ordinary transaction while ACTIVE/IDLE;
  `xaRefusesStatement` (in `sessionTxnPrologue`) gives MySQL's 1399 for
  BEGIN/COMMIT/implicit commits while one is open and for anything but
  SET or a table-less SELECT while IDLE; XA PREPARE detaches it
  (`Catalog.ParkTransaction`, keeping writes and row locks) into
  `DB.xa`, which XA COMMIT/ROLLBACK of any session ends
  (`UnparkTransaction`) and XA RECOVER lists. XA statements are
  transaction control (no implicit autocommit transaction). Prepared
  branches are not durable across a restart.
  SQL-level `PREPARE`/`EXECUTE`/`DEALLOCATE PREPARE` keep statement text
  in the session (`Session.prepared`, `pkg/engine/prepared_sql.go`;
  PREPARE checks the tables exist, `preparedMissingTable`);
  EXECUTE parses it again with `parseForSession` (the parse step of
  `runStatement`) and binds the USING user variables to its placeholders.
  ROW_COUNT() is -1 after a statement returning rows
  (`Session.recordRowsReturned`) and 0 after SET/DDL; UPDATE/DELETE
  IGNORE turn a skipped row's error into a warning (`dml_ignore.go`).
  ROW_COUNT()/LAST_INSERT_ID() are recorded for the executed statement
  (`recordResult` skips the EXECUTE itself).
  `DO` runs its expressions as a SELECT without FROM (so named locks work).
  The OK packet's insert id is `Result.OKInsertID` (the first generated
  value, else the last explicit AUTO_INCREMENT value written,
  `catalog.WithExplicitInsertID`, or an ODKU-updated row's), while
  LAST_INSERT_ID() keeps generated values only; a keyless table's hidden
  row numbers are not insert ids (`reportedInsertID`).
  `LAST_INSERT_ID(expr)` records expr as the statement's insert id
  (`catalog.BindExplicitLastInsertID`, bound in `DB.Exec`) unless the
  statement generated one (an ODKU that also inserted rows). INSERT
  IGNORE ... ON DUPLICATE KEY UPDATE notes the error of an update it
  skips (1062) and counts it a duplicate (`Result.ignoredUpdates`).
  `LAST_INSERT_ID()`, `ROW_COUNT()`, `FOUND_ROWS()` and
  `DATABASE()`/`SCHEMA()` are session values substituted the same way
  (the literal keeps the function in its `Session` field, typed by
  `sessionFunctionType`; CREATE VIEW is parsed again without
  substitution, as are ALTER TABLE, CREATE INDEX and CREATE TABLE
  without AS SELECT (`storesExpressions`), so views and DEFAULT/CHECK/
  generated expressions keep the calls, which the catalog evaluates
  from the bound session, `sessionFunction`; a view refuses variables,
  `query.ReadsVariables`, 1351, and DEFAULT refuses
  `disallowedDefaultFunctions`, 3770;
  `sessionFunctionVariable`, `query.SessionDependent`,
  `Session.recordResult`; `DB.recordFoundRows` reruns a
  `SQL_CALC_FOUND_ROWS` SELECT without LIMIT/OFFSET to count); the engine has one
  database, and USE or the handshake database only renames it for the
  session (`catalog.DefaultSchemaName` otherwise). The
  parser accepts mysqldump syntax (executable comments, LOCK TABLES, in-table
  KEY definitions, table options, UNSIGNED/ENUM; see
  `integration/mysqldump_import_test.go`). Index names are catalog-wide, so a
  KEY name already used by another table is stored prefixed with the
  table name and keeps its in-table name (`IndexDef.KeyName`,
  `DisplayName`; `pkg/engine/index_names.go`: `newIndex` picks both names,
  unnamed keys get MySQL's first-column names in definition order,
  `createTableKeyNames` over `CreateTableStmt.KeyOrder`; display and
  `indexNameOnTable` resolution go through the in-table name; DROP INDEX
  resolves through `indexToDrop`, which refuses another table's index of
  that name with 1091). A key repeating an earlier explicit key of its
  kind over the same key parts (prefix and direction) warns 1831
  (`Catalog.NoteDuplicateIndex`, `NoteDuplicateFullTextIndex`,
  `catalog_duplicate_index.go`; after each CREATE TABLE key and in
  `createUserIndex`). Statement
  index snapshots are sorted in MySQL's key order (`sortIndexSnapshots`);
  a UNIQUE key CREATE TABLE defines before the PRIMARY KEY that makes
  its column NOT NULL (KeyOrder's "p:"), or one an ALTER TABLE ADD
  PRIMARY KEY makes so, sorts with the keys over nullable columns until
  the table's next ALTER TABLE, CREATE/DROP INDEX or OPTIMIZE
  (`IndexDef.NullPart`, `catalog_key_null_part.go`), as MySQL's
  sort_keys saw it when it prepared the key.
  A CREATE TABLE's foreign keys are in `KeyOrder` ("f:<i>") and their
  generated indexes are ordered where they are defined
  (`orderCreateTableKeys`, `Catalog.OrderTableIndexes`); unnamed keys are
  t_ibfk_N counting unnamed keys only (`foreignKeyName`).
  MODIFY/CHANGE and primary key changes renumber the table's index Seqs
  in their current key order first (`freezeIndexOrderLocked`), since
  MySQL sorts keys again from its stored order, ties kept: a UNIQUE key
  whose column went NOT NULL and back stays ahead.
- **ALTER TABLE** — `parseAlterTable` returns the first action with the
  rest in `AlterTableStmt.More`, executed in MySQL's order
  (`orderAlterActions`, `alter_action_order.go`: DROP INDEX and DROP
  CONSTRAINT, RENAME INDEX through temporary names, column
  drops/changes/adds (FIRST/AFTER of MODIFY/CHANGE placed with the added
  columns in statement order, `orderColumnActions`' MOVE_COLUMN), then added keys and foreign keys in statement order
  over the new columns; a column's UNIQUE becomes an added key; unnamed
  foreign keys numbered past the statement's start,
  `WithForeignKeyNameFloor`; `checkAlterColumnActions` gives 1091/1054
  for column actions (ALTER COLUMN included) naming no column of the
  table before the statement or one another action changes; a dropped
  index a foreign key needs is checked after every action,
  `deferredForeignKeyDrop`, used only when another action may give the
  key an index; otherwise `droppedIndexUnserved` refuses it first). A
  multi-action statement's errors follow MySQL's phases
  (`executeAlterTable`): 1828 (`droppedForeignKeyColumn`), 1091, the key loop's 1068, 1072
  and 1170 (`checkAlterAddedNames`), 1553, 3780 of the table's own and added
  foreign keys over every MODIFY/CHANGE
  (`Catalog.ForeignKeyTypesAfterModify`), 1846, 3780 of the keys
  referencing the table, and an added
  CHECK's 1054 or a deferred 1846 only after the actions ran, unless an
  action fails otherwise (row errors yield to them,
  `alterCopyPhaseError`). Foreign key errors name keys in MySQL's order
  (`foreignKeysByName`; other tables' keys by table creation,
  `tableNamesInKeyOrderLocked`). A statement MySQL runs as ALGORITHM=COPY
  (named, ADD FOREIGN KEY with checks on, an enforced ADD CHECK or a
  type change, `checkCopyAlgorithm`, `ColumnTypeRebuilds`) may not
  rename a foreign key's column unless it drops that key (1846,
  `ColumnInForeignKey`), and with checks on may not change its data
  (1832/1833, `copyAlterForeignKeyLocked`, through
  `AlterTableStmt.CopyAlgorithm`); a CHECK dropped twice is dropped once
  (`dropRepeatedCheckDrops`). Generated columns make it a copy too: a
  STORED one added, a generated one changed, a VIRTUAL one added or
  dropped with actions neither INSTANT nor INPLACE takes
  (`checkCopyAlgorithm`, `inplaceWithVirtualColumns`: non-unique indexes
  and unvalidated CHECKs are in place, but not next to ordinary columns;
  a dropped indexed column and a VIRTUAL drop next to only added columns
  copy; InnoDB's choice also depends on rows, the rule is its answer for
  a table with rows).
  ALGORITHM=INSTANT/INPLACE and LOCK=NONE are checked against InnoDB's
  online DDL matrix for a table with rows (`checkOnlineDDL`,
  `onlineActionLimit`, `pkg/engine/online_ddl.go`; column changes
  classified by `Catalog.ColumnAlterKind`), before `checkCopyAlgorithm`.
  Catalog changes a failed ALTER must undo record undo entries
  (`undoIndexAttributes` for visibility and in-table renames,
  `undoIndexOrder` for `freezeIndexOrderLocked`). MODIFY/CHANGE and
  ALTER COLUMN DEFAULT go through `Catalog.AlterTableModifyColumn`
  (`catalog_alter_modify.go`), FIRST/AFTER through `Catalog.MoveColumn`;
  both rewrite rows (values are positional) and record
  `undoAlterModifyColumn`, which restores columns, rows and indexes on
  rollback. MODIFY converts each existing value through
  `ColumnStoredValue` (strict errors, non-strict nearest values); a
  temporal value going to a numeric type is its number first
  (`temporalTextNumber`: '2024-03-04' is 20240304), and a TIME going to
  DATE/DATETIME/TIMESTAMP is put on the statement's day
  (`timeOnStatementDay`); a DECIMAL/FLOAT(M,D) going to text keeps its
  scale (`scaledNumberText`), an ENUM/SET going to a number is its
  position/bit mask, a number going to DATE/DATETIME/TIMESTAMP is its
  text (`numberColumnText`: INT 121 is '121', no date), and a value
  becoming the zero date is marked
  `markRefusedZeroDate`. A MODIFY that copies the table (a type change,
  `columnTypeCopied`, or `CopyAlgorithm`) checks the row's other date
  columns as MySQL's copy stores them (`copiedZeroDateError`,
  `catalog_alter_copy_zero_dates.go`: 1292 when strict, else 1264 and a
  zero month or day zeroed, undone through `savedColumnValues`; columns
  the statement's other MODIFY/CHANGE actions convert are skipped,
  `BindAlterConvertedColumns`; an enforced ADD CHECK / ALTER CHECK
  ENFORCED copies too, `validateCheckConstraintsLocked`, and so does
  an ADD COLUMN of a STORED generated column or of a copying statement,
  in the backfill scan). Every
  ALTER TABLE runs in an implicit transaction, on `:memory:` databases
  too (`execute`), so a failing action undoes the earlier ones. ALTER INDEX i
  VISIBLE/INVISIBLE (action INDEX_VISIBILITY) sets `IndexDef.Invisible`
  (`Catalog.SetIndexInvisible`; also from KEY ... INVISIBLE and CREATE
  INDEX ... INVISIBLE), reported by SHOW CREATE TABLE (`/*!80000
  INVISIBLE */`), STATISTICS.IS_VISIBLE and SHOW INDEX; the index stays
  maintained, enforced and usable by the engine's index selection. RENAME INDEX/KEY goes through `Catalog.RenameIndex`, refused
  while a transaction has buffered writes to the table (buffered index
  updates name their index). `ADD PRIMARY KEY` / `DROP PRIMARY KEY` go through
  `Catalog.AlterTablePrimaryKey` (`catalog_alter_pk.go`; a DROP PRIMARY KEY
  followed by ADD PRIMARY KEY in the same ALTER runs as one
  `Catalog.ReplacePrimaryKey`, `DB.replacePrimaryKey`; the `...Options`
  variants keep the key parts' options, `TableDef.PrimaryKeyOptions`,
  which the undo entry carries on its `tableDef`): rows are keyed by
  the primary key (a keyless table by a row id from `AutoIncSeq`), so it
  rewrites every row under its new key (tombstones too; one that collides
  is dropped; the rows under their old and new keys are two
  `indexEntries` sets, `pkRows`, spilled like an index rebuild's
  entries, and live keys are told apart by a `keyDedupe`, so a 1M-row
  table needs about 100 MB, not 460; the undo entry keeps the sets,
  closed by `putTxnState` or a runtime cleanup; `TestPrimaryKeyRowsSpill`),
  rebuilds indexes and records `undoAlterPrimaryKey` (listed
  in `isDDLUndo`, like every DDL undo action, or ROLLBACK skips it). It is
  refused while any transaction has buffered writes to the table and for
  partitioned tables; the engine adds/drops the hidden `<table>__pk_ci`
  index (`DB.addPrimaryKey`, also used when ADD COLUMN or MODIFY/CHANGE
  declares the column PRIMARY KEY; `columnJoinsPrimaryKey` refuses a
  second key). DROP PRIMARY KEY is refused (MySQL 1553) while a foreign key on
  or to the table needs the key as its index, i.e. its columns lead the
  key and no other index or UNIQUE column starts with them
  (`primaryKeyServesForeignKeyLocked`). DROP of a primary key column
  takes it out of the key first (`dropPrimaryKeyColumn`,
  `Catalog.RemovePrimaryKeyColumn`). A literal TEXT/BLOB DEFAULT is
  ignored in non-strict sessions (`columnDefault`;
  `ColumnDef.DefaultParenthesized` marks DEFAULT (expr)), and SHOW CREATE
  TABLE writes such defaults as expressions. MySQL protocol sessions
  follow MySQL there (`validateColumnDefault`, `lobDefaultType`): a
  literal DEFAULT of a TEXT, BLOB, JSON or spatial column is 1101, except
  an empty string outside strict mode (dropped with warning 1101), and
  ALTER COLUMN SET DEFAULT of one is 1101 in every form. Every session
  refuses an UNSIGNED column's negative DEFAULT and TIME DEFAULT '' (1067),
  checks a zero date given as a number or short string ('0') against
  NO_ZERO_DATE, and reads DECIMAL DEFAULT '12abc' as 1366 when strict,
  else 12 with note 1265. ALTER COLUMN DROP DEFAULT of a
  nullable column sets `ColumnDef.NoDefault` (omitted: 1364, no DEFAULT
  NULL in SHOW CREATE). ADD COLUMN backfills a NOT NULL
  column without DEFAULT with the type's implicit default
  (`implicitColumnDefault`) and numbers an AUTO_INCREMENT one (which must
  lead a key, 1075, `createTableAutoKeyError`/`alterTableAutoKeyError`,
  and is NOT NULL; MODIFY to AUTO_INCREMENT numbers NULL/0 values); a DEFAULT
  goes through `enforceColumnTypes` first (DEFAULT '0' on TINYINT is 0).
  The backfill writes its rows `addColumnChunk` at a time while it scans,
  and its undo strips the column from the rows again
  (`stripRowColumns`, `undoEntry.stripColumns`; a failed backfill strips
  what it wrote), instead of holding every old and new row
  (`TestAddColumnBackfillInChunks`).
  DROP COLUMN, MODIFY and FIRST/AFTER write their rows the same way;
  their undo keeps DROP COLUMN's dropped values
  (`droppedColumnValues`, `catalog_alter_drop_rows.go`, restoring only
  rows with one value fewer, so it is idempotent), MODIFY's old values at
  the changed positions (`savedColumnValues`; both by row key in a
  `rowValueLog`, `catalog_row_value_log.go`: a packed buffer up to
  `indexEntryMemBytes`, then a scratch tree, closed with the undo entry
  like `pkRows`, `TestAlterUndoValuesSpill`) and, for a moved column,
  only the inverse permutation (`undoEntry.columnOrder`,
  `permuteRowColumns`, `catalog_alter_row_undo.go`); a failure before
  the definition changes puts the written rows back
  (`TestDropColumnRewritesInChunks`,
  `TestModifyAndMoveColumnRewriteInChunks`).
  Undo buffers keep values as rows without the zero version object
  (`appendPackedValues`). Index rebuilds (`replaceTreeFrom`) take the
  entries in key order and merge them with the index while scanning it,
  deleting and writing only what differs in sorted batches
  (`TestReplaceTreeContentsMerges`); the entries are held in memory up
  to `indexEntryMemBytes` (32 MiB, `COBALTDB_INDEX_ENTRY_BYTES`, 0 =
  never spill) and past it in a private paged tree in a scratch file
  (`indexEntries`, `catalog_index_entries.go`; in-memory databases keep
  them in memory; `TestIndexEntriesSpillMatchesMemory`,
  `TestIndexRebuildsSpillEntries`), so a rebuild no longer holds about
  100 bytes per row.
  DROP COLUMN of a column the statement also adds keeps its indexes
  whole over the new column (`readdedColumns`, `IndexesOverColumn`).
  A multi-action ALTER's generated column errors come first: 1221
  (`catalog.AlterGeneratedDefaultError`), then after 3821 the 3108/3106
  column walk (`Catalog.AlterGeneratedColumnError`); drops of generated
  columns run before other drops (`dropGeneratedFirst`), and a key whose
  columns are all dropped frees its name for an added key
  (`checkAlterAddedNames`).
  DROP COLUMN keeps a multi-column index over the other columns
  (`Catalog.IndexesNarrowedByDrop`, recreated by the engine after
  `AlterTableDropColumn` with the index's name, options and `Seq`,
  `CreateIndexStmt.Seq`; a UNIQUE rest that repeats fails the ALTER, whose
  implicit transaction undoes the drop), refuses a table's last column
  (1090, `hasOtherVisibleColumn`) and reports a foreign key on the column
  (1828/1829, `Catalog.ColumnUsedByForeignKey`) before its primary key.
- **SHOW CREATE and mysqldump** — `SHOW CREATE TABLE` prints MySQL DDL
  from `Catalog.MySQLCreateTable` (`catalog_show_create.go`: declared
  types, numeric defaults quoted and DECIMAL ones at their scale,
  temporal, YEAR and integer literal defaults as the column stores them
  (`temporalDefaultText`, also COLUMN_DEFAULT: SMALLINT DEFAULT 2.75 is
  '3', INT DEFAULT 0x10 '16'),
  CURRENT_TIMESTAMP without parentheses (and without a (0) precision,
  `mysqlTemporalFunction`; a temporal type of precision 0 is the bare
  type, `timestamp`), `NULL` on a nullable TIMESTAMP,
  RESTRICT referential actions, column and table COMMENTs
  (`ColumnDef.Comment`, `TableDef.Comment`, also in information_schema),
  column types from `mysqlDeclaredColumnType` (MySQL 8's: no integer
  display width but `tinyint(1)`, ENUM values case kept,
  `lowerOutsideQuotes`),
  column collations by MySQL 8's rule (`columnCollationSQL`: CHARACTER
  SET + COLLATE when declared, `ColumnDef.ExplicitCollation`; COLLATE when
  inherited and not the charset's default; inherited utf8mb4_bin omitted),
  KEY clauses from `tableKeys` (MySQL's key order, `sortTableIndexes`;
  index COMMENTs from `IndexDef.Comment`, `keyCommentSQL`;
  key part options such as `(10)` and ` DESC`, `IndexDef.ColumnOptions`,
  are display-only: whole values are indexed ascending; prefixes are
  checked against the column's declared type, 1089, and a full-length one
  dropped, `keyPartOptions`; in MySQL sessions a whole TEXT/BLOB key part
  is 1170 and a JSON one 3152, `lobKeyPartError`, also on MODIFY,
  `keysAfterChangeLocked`), `AUTO_INCREMENT=n`,
  constraints; implicit UNSIGNED/ENUM
  checks are left out via `declaredCheck`; CHECK expressions are written
  with backquoted column names, `mysqlExprText`, generated columns and
  functional key parts in MySQL's canonical form (`mysqlGeneratedText`,
  `catalog_mysql_canonical_expr.go`; unknown shapes fall back to
  `mysqlExprText`) with their declared VIRTUAL/STORED; CHECKs and
  parenthesized DEFAULTs (`ColumnDef.DefaultIsExpr`) use the same form,
  BIT defaults as b'...', `mysqlBitDefault`; display-only table options
  from `TableDef.Options`/`RowFormat`, `catalog_table_options.go`, in
  SHOW CREATE's and CREATE_OPTIONS' orders, set by ALTER TABLE through
  `SetTableOptions` and undone with `savedTableOptions`), and the text must stay
  loadable by both MySQL and CobaltDB. A view answers SHOW CREATE TABLE
  with MySQL's view columns (`MySQLCreateView`). `DB.TableSchema` (CLI,
  CREATE TABLE LIKE) keeps the engine dialect. DDL raw text is stored
  without `/*!NNNNN */` markers (`query.StripExecutableComments` in
  `annotateDDLRawSQL`). `SelectStmt.ColumnText` (from token offsets,
  `Token.Pos/End`, recorded only when the parser has the input text) names
  unaliased expression columns after their text (`resultColumnNames`;
  derived tables and CTEs `derivedColumnNames`, views by the alias
  `nameViewExpressionColumns` gives such items at parse time; a
  hex/bit literal as written, a string literal by its value; tokens
  `expandNamedWindows` inserts take the window name's position,
  `appendAt`, so `ROW_NUMBER() OVER w` keeps its text).
  Always-binary functions (UNHEX, FROM_BASE64, ...) are VARBINARY
  (`binaryFunctionType`) and STR_TO_DATE takes its constant format's type
  (`strToDateType`, `catalog.StrToDateType`).
  Character-counting string functions (LEFT, SUBSTRING, REVERSE, LPAD,
  CHAR_LENGTH, LOCATE, ... `byteWiseFunctions`) count a binary string's
  bytes (`binaryByteArguments`, `pkg/query/binary_bytes.go`: each byte
  becomes a rune below 256 for the handler and the result goes back,
  `bytesOfRunes`; binary by syntax, `query.BinaryStringEvaluator`,
  BLOB columns included), unless a text column is the stronger argument
  (MySQL aggregates their collations); LOCATE/INSTR/POSITION follow the
  string searched instead: a binary substring is converted to its
  character set and found under its collation (`foldedLocate`;
  LOCATE(0x62, 'ABC') is 2, no UTF-8 is 3854, `binarySubstringError`,
  which also covers REPLACE, SUBSTRING_INDEX, LPAD/RPAD, INSERT, TRIM,
  QUOTE and FIELD of text, `fieldConversionError`; a comparison, IN,
  LIKE or BETWEEN of a binary literal with text whose collation wins,
  a character column, CAST AS CHAR or a collation-keeping function of
  one, `winningText` with `ImplicitText`, is 3854 too,
  `binaryLiteralConversionError`, IN/LIKE/BETWEEN only for a hex or
  _binary literal operand, `binaryLiteralShape`), a binary string
  searched compares bytes, and the search's number is then a binary
  string in string functions (`searchedArgument` in `binaryStringExpr`:
  INSERT(LOCATE(0xC3, 0xE2), 1, 1, 0xFF) converts nothing; FIELD by its
  first argument); FIND_IN_SET compares folded elements with their
  trailing spaces (`foldedFindInSet`: my_strnncoll, also under PAD
  SPACE collations); UPPER/LOWER leave binary
  strings alone (`binaryCaseConversion`) and ORD reads a binary string's
  first byte (`binaryOrd`). A `_binary` literal is no literal operand
  for the connection collation (`isLiteralOperand`), and a binary
  literal pattern loses to a folding column in LIKE
  (`columnBeatsBinaryLiteral`). A collation-keeping string
  function of numbers (LOWER(ORD(s)), CONCAT(1 + n)) has the
  connection's collation (`query.NumberResultExpr` in
  `ExprCollationName`).
  The MySQL version string is `catalog.MySQLServerVersion` (8.4.x: the
  engine follows MySQL 8.4). SHOW VARIABLES writes switches as ON/OFF
  (`catalog.ShowVariableValue`, `mysqlBooleanVariables`).
  FULLTEXT keys (CREATE TABLE, `ALTER TABLE ADD FULLTEXT`) are full-text
  indexes (`TableIndexDef.FullText`, action `ADD_FULLTEXT`), listed last
  by `tableKeys`. `DB.TableSchema` writes `ColumnDef.SQLType` (minus the
  check it implies, `catalog.DeclaredCheck`), so dumps and CREATE TABLE
  LIKE keep declared types. Full-text index definitions are deleted from
  the catalog tree when dropped (Save only writes existing ones), and
  DROP TABLE drops the table's full-text and vector indexes.
- **information_schema** — `catalog_information_schema.go` builds the
  requested `information_schema.*` tables from the catalog when a SELECT
  names them (`registerInformationSchemaTables`, registered like derived
  tables; a query of one such table with a top-level `TABLE_NAME = 'x'` /
  `IN (...)` builds only those tables' rows, `informationSchemaTableFilter`,
  and table keys are computed once per build); the parser keeps `information_schema.<table>` lowercase and
  drops any other schema qualifier. TABLE_SCHEMA is the session database
  (`Catalog.BindSchemaView`). SHOW statements other than CREATE TABLE,
  INDEX and DATABASES (DESCRIBE and SHOW COLUMNS included) run as SELECTs over it
  (`pkg/engine/show_info.go`; SHOW SCHEMAS is SHOW DATABASES, and a LIKE
  pattern names the first column, `likeHeader`; SHOW ENGINE ... STATUS|MUTEX, SHOW PROFILES
  and INNODB_TRX answer with MySQL's shapes and no data, for monitoring
  tools); SHOW INDEX builds its rows itself and filters
  them by its WHERE (`ShowIndexStmt.Where`, each row's columns substituted
  into the condition, evaluated as a SELECT). Authorization treats information_schema
  (and SHOW TABLES/DATABASES/VARIABLES/...) like a table-less read, and
  the session's table filter (`Session.SetTableFilter`, set by both
  protocols from `Authenticator.HasAnyPrivilegeOnTable`) limits the
  tables and views it lists to those the user holds some privilege on,
  as in MySQL. Its ENUM columns (`informationSchemaEnumColumns`) carry
  `enumMarker` and sort by member position (`markOrderByFolds`).
  ENGINE reads `InnoDB` for compatibility; TABLE_ROWS is
  the tree's keys less dead tuples (`estimatedTableRows`).
  COLUMNS and STATISTICS rows are ordered by name within each table,
  ignoring case (`sortInformationSchemaRows`), as MySQL 8 returns them
  without ORDER BY; SHOW COLUMNS orders by ORDINAL_POSITION. `COLLATIONS` and
  `COLLATION_CHARACTER_SET_APPLICABILITY` list MySQL 8.4's collations
  (`mysqlCollations`, with `mysqlCharacterSets` for CHARACTER_SETS,
  `catalog_mysql_charsets.go`, generated from a MySQL server) plus every
  other declared one (`reportedCollations`), so joins on
  TABLE_COLLATION keep every table (columns of other character sets are
  still stored as utf8mb4); `KEYWORDS` is MySQL 8.4's list (`query.MySQLKeywords`,
  `mysql_keywords.go`, generated from a MySQL server; not the lexer's
  `query.Keywords()`).
  InnoDB's tables are `innodbTableResult`
  (`catalog_information_schema_innodb.go`, columns and INNODB_METRICS
  rows generated from a MySQL server in `catalog_innodb_tables_data.go`;
  ST_SPATIAL_REFERENCE_SYSTEMS from the embedded
  `st_spatial_reference_systems.tsv.gz`, `catalog_spatial_srs_table.go`).
  performance_schema tables without instrumentation are
  `query.PerformanceSchemaTables` (columns only), read through
  information_schema by `stripSchemaQualifiers`. A column of these
  tables read as it is, in a statement without joins, goes out with
  the metadata MySQL 8.4 sends for it (`ColumnOrigin.Wire`, generated
  into `information_schema_wire.go` by `pkg/engine/mkiswire/gen.py`:
  database, view and original table, type among the string types,
  length, decimals, flags; `applyWireColumn` in the protocol); SHOW
  statements drop it (`Rows.dropWireOrigins`), and a table added to
  `informationSchemaColumns` needs its entry regenerated
  (`TestInformationSchemaWireCoversColumns`).
  The *_EXTENSIONS tables, VIEW_ROUTINE_USAGE, USER_ATTRIBUTES,
  INNODB_FT_DEFAULT_STOPWORD and the empty role, PROFILING and
  OPTIMIZER_TRACE tables are `informationSchemaMoreResult`
  (`catalog_information_schema_more.go`; the extension tables project the
  TABLES, COLUMNS and STATISTICS rows).
  `mysql.user` (kept qualified by the parser and `stripSchemaQualifiers`)
  is served the same way from `Catalog.SetAccountLister`
  (`catalog_mysql_user.go`; the MySQL server sets the authenticator's
  `ListUsers`), so installers can check that their account exists.
  The privilege tables (USER_/SCHEMA_/TABLE_/COLUMN_PRIVILEGES) are built
  from `Catalog.SetPrivilegeLister` (`catalog_privileges.go`; the MySQL
  server feeds the authenticator's grants, `privilegeGrants`,
  `pkg/protocol/mysql_privileges.go`); a session user without CREATE USER
  sees only its own rows (`visiblePrivilegeGrants`).
  The same grants fill mysql.user's `*_priv` columns, mysql.db and
  mysql.tables_priv (`mysqlSystemTableResult`; the parser keeps
  `mysql.<t>` qualified for `query.MySQLSystemTables`).
- **Statement digests** — `query.StatementDigest` (`statement_digest.go`,
  its lexer `statement_digest_lexer.go`, token numbers generated from
  MySQL 8.4's grammar into `statement_digest_tokens.go` by
  `mkdigest/gen.py`) is a port of sql_digest.cc: values, lists and rows
  fold to `?`, `?, ...`, `(...)`, NULL stays NULL after IS [NOT] and in
  DDL, keywords print their last lex.h spelling, and the SHA-256 covers
  the token storage up to 1024 bytes, so DIGEST values are MySQL's
  (`testdata/statement_digests.tsv`, `TestStatementDigestMatchesMySQL`;
  extend it from a MySQL server with `STATEMENT_DIGEST`). `DB.Exec` and
  `DB.Query` record each client statement once (`recordDigest`,
  `pkg/engine/statement_digests.go`: not the `errNotAQuery` fallback,
  not stored program statements) under the session's database:
  picosecond timers, 450 histogram buckets (pfs_histogram.cc's bounds),
  quantiles as the bucket bound reaching them, a sample per
  performance_schema_max_digest_sample_age, 10,000 digests then one
  NULL row; the catalog serves them through `SetDigestTables`
  (`digestTableNames`, text columns utf8mb4_0900_ai_ci), sent as table
  fields (a LONGTEXT is a BLOB). TRUNCATE TABLE of a performance_schema
  table is parsed with its qualifier and run by
  `truncatePerformanceSchema` (summaries, histograms, histories and
  accounts/hosts/users reset or accept it, others 1142,
  information_schema 1044). `STATEMENT_DIGEST`/`STATEMENT_DIGEST_TEXT`
  are 3676 for text that is not one statement
  (`catalog_statement_digest.go`).
- **Time zones** — the statement clock (`catalog.BindClock`,
  `catalog_clock.go`, bound in `DB.execute`/`DB.query` by
  `bindStatementClock`, lent to parallel workers with the subquery cache)
  gives NOW()-family functions the statement's start time in the session's
  zone (`SET time_zone`, `Session.timeZone`, `engine.ParseTimeZone`;
  SYSTEM is `Options.DefaultTimeZone`, UTC by default, also CONVERT_TZ's
  'SYSTEM', `catalog.SetSystemTimeZone`), and
  UNIX_TIMESTAMP/FROM_UNIXTIME read date-times in it. Unbound code uses
  UTC. The statement clock also holds the statement's RAND(N)
  generators (`catalog_rand_seeded.go`, MySQL's my_rnd; RAND(col) is
  evaluated as RAND_RESEED, and seeded RAND keeps parallel scans off).
  `SET timestamp = n` fixes the session's statement time
  (`Session.fixedTimestamp`, `catalog.BindClockAt`; DEFAULT or 0 releases
  it); SYSDATE() keeps reading the real clock, as in MySQL. TIMESTAMP columns are stored and returned as written.
- **Unknown columns** — `checkSingleTableColumnRefs` (start of
  `selectLockedInternal`) rejects unknown bare names in the WHERE, select
  list, GROUP BY and HAVING, and names qualified by the table (its alias,
  else its name; other qualifiers may be outer references not yet
  substituted, so they are left alone) there and in ORDER BY, of a
  single-table SELECT over a base table or a registered result set before
  reading, with MySQL's 1054 text naming the clause; joins check
  their qualified names against base and derived tables and views with
  named columns (`checkJoinColumnRefs`; bare names in ON, WHERE and the
  select list too when every source's columns are known), and ORDER BY/GROUP BY positions past a
  star-free select list are 1054 (`checkOrdinalRefs`, before
  `resolvePositionalRefs`; over a view or derived result,
  `applyOuterQuery` checks names and positions against its columns,
  `checkSourceColumnRefs`, `checkOrdinalRefsOver`; a SELECT alias there
  is no name for its WHERE or select list, 1054 as in MySQL, worded
  'window partition by' / 'window order by' inside a window,
  `windowClauseNaming`, while a nested query of a later item, HAVING or
  ORDER BY reads it as its expression, `substituteNestedAliasRefs`); a USING
  column missing on either side of its join is 1054 'from clause'
  (`usingColumnMissing`); elsewhere names
  resolve per row (so an unknown name with no row read is not reported).
- **AND/OR short-circuit** — `BinaryExpr.shortCircuit` returns FALSE AND x /
  TRUE OR x without evaluating x (0 AND EXP(2024) is 0), as MySQL does;
  NULL on the left still evaluates the right.
- **Truth values** — a JSON operand of IF/CASE WHEN is read as a number
  (`jsonIntCondition` in `evalConditionOperand`: true 1, false/null/
  arrays/objects 0), while WHERE/NOT/AND/OR/IS TRUE count every JSON value
  but the number 0 as true (`JSONConditionValue`, `jsonLogicalOperand`,
  JSON columns and COALESCE/IFNULL of JSON values, `jsonChoice`,
  included). A DATE/DATETIME/TIME-typed condition is its
  number (`temporalTruth`; WHERE through `TemporalNumber` in
  `evaluateWhere`): '00:00:05' is true. Otherwise a condition's value is true when it is a non-zero
  number; a string counts by the number at its start (`stringTruthy`:
  '0', 'abc' and '' are false), as in MySQL; `toBool` and `evaluateWhere`
  apply it.
- **BETWEEN and GREATEST/LEAST types** — BETWEEN compares its three
  operands under one type: numbers when an operand is a number or
  numeric-typed (`numericTyped`: number literal, integer/DECIMAL column,
  COUNT; numeric strings become numbers, `betweenNumber`,
  `query.NumericOperandEvaluator`) unless one is temporal; next to a
  temporal column an integer bound that names no date is the zero date
  (`zeroDatetimeText`), and so is a text bound next to a
  DATE/DATETIME/TIMESTAMP column (`noDateBound`; index ranges skip such
  bounds, `noDateBetweenBound`; a text value BETWEEN such a column and
  text or NULL compares date-times too, `textBetweenDateColumns`, and
  another column's text compared with one that names no date is the zero
  date, `noDateTextComparand`: s >= d is false for 'abc'; a character
  column IN a list with such a column compares the list as date-times,
  `textInDateColumnList`: s IN (d, 'x') holds for 'abc'; a string IN a
  list mixing numbers with one compares its text as a string,
  `mixedInWithDateColumn`, and a number its number; next to text
  bounds a JSON extraction is its JSON text, `betweenExtractionTexts`:
  '"v"' BETWEEN 'a' AND 'z' is false; the three operands' collations
  aggregate, a binary or JSON column, `DeclaredBinaryColumn`, winning
  over a folding one unless one names its collation), but only when another bound converts
  to the column's type: with none converting (numbers naming no date, 0,
  another column, even a DATE one) and not all bounds strings the column
  compares as its number with doubles (`dateColumnBetweenNumbers`,
  MySQL's convert_constant_item: d BETWEEN 0 AND 99999999999999 holds).
  GREATEST/LEAST with a DATE/DATETIME/TIMESTAMP argument
  (`query.TemporalTypeEvaluator`, `EvalContext.TemporalType`) compare
  every argument converted to that type and return one
  (`temporalExtreme`, `pkg/query/temporal_extreme.go`; with an argument
  that is no date LEAST compares the texts, while GREATEST compares the
  dates, that argument the zero date, and writes the result with the
  function's digits: six for a string or DOUBLE argument, a DECIMAL's
  scale; of a date column and a non-temporal argument they are a
  string whose number, in arithmetic, IN lists with numbers and BETWEEN
  with a number bound, is the chosen date's DOUBLE or 0,
  `mixedTemporalExtreme`, `mixedExtremeNumber`, the engine's
  `mixedTemporalExtremeDecl`); of TIME values only they are a TIME
  (`temporalExprBase`, `temporalExpr`), of a TIME and other values a
  VARCHAR of the chosen argument's text, compared as strings
  (`mixedTimeExtreme`: LEAST(TIME'00:00:00.0000', 0) is '0'); with a DOUBLE argument they compare numbers as
  doubles (`doubleExtremeArguments`); with a JSON argument they compare
  every argument as text, a JSON one as its JSON text (`jsonExtreme`:
  LEAST(5, j->'$.k') of "v" is '"v"'). SUM/AVG/STD/BIT_* of a temporal
  expression (DATE(d), d + INTERVAL, CAST AS DATE, GREATEST/LEAST with a
  temporal argument, COALESCE/IFNULL of temporal values) add its number
  as of a temporal column (`enumAggregatesAsNumbers`' `isTemporalExpr`;
  a DISTINCT aggregate reads GREATEST/LEAST/COALESCE/IFNULL as text).
  SUM/AVG/STD/VARIANCE(DISTINCT) key text values by the number they read
  as (`distinctNumberKey`: SUM(DISTINCT CONCAT(d)) adds 2024 once), as
  MySQL's DISTINCT tree holds the sum's type. A DATE/DATETIME/TIME column
  divided is a DECIMAL of its fractional digits (`TemporalColumnFrac` in
  `internalDecimalFrac`: d / 3 exact, 1 / d zero; its result scale too,
  `decimalScaleOf`, next to a DECIMAL, in a division or with digits of
  its own: CONCAT(d % b) is 1.00, d + 1 stays an integer). SUM/AVG of
  DATE_ADD/DATE_SUB/ADDDATE/SUBDATE of a string literal read its
  date-time number as a DOUBLE (`stringDateArithmetic`). -d of a temporal
  column or expression is a DOUBLE (`UnaryExpr.Evaluate`,
  `temporalOperand` in `approximateExpr`: JSON_ARRAY(-d) is
  [-20240131000000.0]). GROUP_CONCAT writes an IF/CASE/IFNULL/COALESCE
  of exact numbers at the expression's scale, the widest branch's
  (`branchFieldText`, `query.WidestBranchScale`), as MySQL's field holds
  it, while CONCAT keeps each branch's own.
- **Text in arithmetic** — + - * with a text operand (string, StringBox,
  bytes; typed so for a string function's result or MOD() of one too,
  `approximateExpr` through `TextTypedExpression`) are DOUBLE in MySQL: no exact BIGINT/UNSIGNED result and no 1690
  past BIGINT (`arithmeticText` in `addValues`/`subtractValues`/
  `multiplyValues`, and % in `moduloValues`, fmod), nor DECIMAL
  rounding or exact DECIMAL results next to a DECIMAL ('0.1' + d is
  0.30000000000000004; declared DOUBLE through `doubleOperand`). Bit operators and
  BIT_COUNT read text past BIGINT up to 2^64-1 (`textBitOperand`); on
  binary strings that are no hex, bit or NULL literals (CHAR() without
  USING, BINARY x, CAST AS BINARY, binary columns) they work bytewise
  (`binaryStringBitOp`, `pkg/query/binary_bit_ops.go`: & | ^ of equal
  lengths, else 3513; shifts keep the length), typed VARBINARY by
  `binaryBitResultType`.
  Numbers as TIME seconds round their fraction to
  microseconds (`hhmmssNumber`), not truncate; a TIME text's fraction is
  digits only (`parseTimeValue`), and TIME() rounds past six digits.
  RADIANS/DEGREES multiply by `radiansPerDegree`/`degreesPerRadian`
  (MySQL's M_PI/180 in double), not x * Pi / 180. A time alone is no
  date (`parseFlexibleTimeAny` has no "15:04:05" layout: DATE('10:30:00')
  is NULL; CAST of a TIME-typed value to DATETIME/DATE is today's date plus
  it, `TimeAsDatetime`; so is a TIME compared with a DATE/DATETIME or
  beside one in GREATEST/LEAST, `timeBesideDate`, `timeAgainstDate`;
  date functions' TIME-typed arguments too,
  `timeAsDateArguments`; a DATE-typed argument of a TIME function is midnight,
  `dateAsTimeFunctions`, while date text is its leading number, MINUTE('2024-02-29')
  is 20); TIME functions read it with `parseTimeValue`, and with
  `parseTimeArg` a text's time before junk (TIME('10:30x'), not an
  exponent: '-3.5e1' is no time); writes keep `parseTimeValue`.
  ADDDATE/SUBDATE(d, n) become INTERVAL n DAY before evaluation
  (`daysInterval`). `toBool` counts
  uint64 and query.Decimal values.
- **Number vs string comparisons** — comparison operators, `<=>`, IN
  lists (value sets too: `inValueKeys` gives a non-numeric string an
  "n:" key), IN subqueries and BETWEEN compare a number with a
  non-numeric string as its leading number (`predicateCompare`, with
  `arithmeticOperand`; 0 = 'abc' and 1 = '1abc' are true), as MySQL
  does (a comparison's string literal or parameter is converted once per
  statement and warns once, `ConstantComparand`, kept in the warning
  sink); an integer compared with an integer string compares exactly
  (`integerComparand`), as an index lookup does: through doubles,
  BIGINT ids past 2^53 matched their neighbours on scans. Sorting, MIN/MAX and grouping keep `compareValues`. SUM/AVG
  (every path: grouped, fast path, window frames) read values through
  `arithmeticOperand` too ('3x' is 3, TRUE is 1, AVG counts 'abc' as 0),
  and arithmetic reads JSON true/false as 1/0 and JSON null, arrays and
  objects as 0 (CAST to a number too, `jsonCastNumber`); a JSON operand
  makes arithmetic DOUBLE (`approximateExpr`).
- **MySQL expression-semantics divergences** — the wire protocol is MySQL-compatible, but a
  few expression semantics are not:
  - **Division by zero** (`/`, `%`, MOD, DIV) follows MySQL's strict
    mode with ERROR_FOR_DIVISION_BY_ZERO: NULL in queries (SELECT, SET,
    CTEs, views), error 1365 "Division by 0" in data changes (INSERT,
    UPDATE, DELETE and their WHERE, LOAD DATA, CREATE/ALTER TABLE) except
    INSERT IGNORE and LOAD DATA IGNORE/LOCAL, which store NULL. The engine
    binds the mode per statement (`strictDivisionStatement` in
    `DB.execute`/`DB.query`, `catalog.BindStrictDivision`; lent to
    parallel workers with the clock; a session whose sql_mode lacks
    ERROR_FOR_DIVISION_BY_ZERO gets NULL with no warning or error,
    `SQLModeFlags.NoDivisionByZeroCheck`); evaluation outside a bound statement
    (catalog-level calls) is strict, so catalog tests may still use `1/0`
    as an error guard for lazy COALESCE/CASE/IF. Engine-level tests that
    need an erroring expression in a query use `CAST(CONCAT('x', e) AS
    JSON)` ("Invalid JSON text").
  - **Zero dates** — sessions follow NO_ZERO_DATE / NO_ZERO_IN_DATE
    (in MySQL 8.4's default sql_mode, `catalog.DefaultSQLMode`; the
    server's is `catalog.ServerSQLMode`, set by `engine.SetServerSQLMode`
    from `-sql-mode` / `[mysql] sql_mode`; sessions start with it,
    `NewSession`). Only values a statement writes are checked:
    `temporalToNumberColumn` (every INSERT/UPDATE value site) marks a
    refused zero date `refusedZeroDate`, which `declaredLimits.apply`
    refuses (1292; lenient writes store it, 1264); a zero month or day is
    kept by `zeroInDateKept` from the bound mode; DEFAULTs
    (`validateColumnDefault`, 1067) and the ADD COLUMN backfill check
    `zeroDateRefused`. Unbound code (no session) keeps zero dates.
    ONLY_FULL_GROUP_BY is enforced for MySQL protocol sessions whose
    sql_mode has it (`catalog_group_check.go`, `checkOnlyFullGroupBy`:
    1055/1140 from definitions and the statement only, functional
    dependencies as MySQL proves them; a nullable UNIQUE key counts once
    a WHERE, inner ON or, for its null-supplying table, outer ON rejects
    NULL for its columns, `nullRejectedColumns`; set operation branches
    of derived tables and CTE bodies too, `setOpBlocks`,
    `checkCTEGroupBlocks`); embedded calls are not checked.
  - **Strict mode** — sessions are strict (STRICT_TRANS_TABLES) until
    they set sql_mode (SET x = DEFAULT restores the server's value:
    `setAssignmentValue` passes "DEFAULT"; `@@GLOBAL.x` reads the
    server's value, never the session's, `systemVariableLocked`); without STRICT_TRANS_TABLES/STRICT_ALL_TABLES/
    TRADITIONAL (`Session.strictWrites`), and for INSERT/UPDATE IGNORE,
    the engine binds lenient writes per statement (`lenientStatement` in
    `DB.execute`, `catalog.BindLenientWrites`, `catalog_sql_mode.go`):
    type and size errors store the nearest value (`lenientColumnValue`,
    `declaredLimits.lenient`; warned as MySQL words them,
    `lenientConversionWarning`, and an omitted NOT NULL column as 1364;
    strict errors use the same 1265 classes, `strictConversionError`), implied ENUM/UNSIGNED checks repair the
    value (`lenientImpliedCheck`), omitted NOT NULL columns get implicit
    defaults, and NULLs into NOT NULL columns become defaults for UPDATE,
    multi-row INSERT and INSERT ... SELECT (`nullToImplicitDefault`, at
    every NOT NULL check: a new check site must call it). Division by zero
    is then NULL everywhere, and so is an invalid logarithm argument
    (`invalidLogarithm`, 3020: a warning in queries, the error in strict
    data changes, bound like division by zero). Conversions MySQL's
    strict mode makes errors in data changes (1292 "Truncated incorrect
    DOUBLE value" from `numericOperand`, CAST AS SIGNED/DOUBLE) go
    through `noteConversion`: under a strict binding the first one is
    kept on the statement (`ConversionError`, `StrictConversionError`)
    and fails it before its writes (`applyUpdateEntries`,
    `bufferUpdateEntries`, the DELETE equivalents, the end of
    `insertLocked`) or, for other statements, in `DB.execute` before the
    implicit commit (`withRowLocks` rolls an explicit transaction's
    statement back to its mark); elsewhere it is a warning. A new
    conversion warning site that MySQL's strict mode refuses should call
    it. CAST(x AS CHAR) (and CONVERT(hex USING utf8mb4)) of bytes that
    are no UTF-8 is NULL in a strict session and the text before them
    otherwise, with warning 1300 either way (`checkCharsetCast`,
    `query.CharsetCastEvaluator`, `SQLModeFlags.NotStrict`, bound for
    queries too). CONVERT(x USING cs) and CAST(x AS CHAR CHARACTER SET
    cs) are a CastExpr with `Charset` (and `Using`): cs's default
    collation (`castCharsetCollation`; COLLATION()/CHARSET() report cs's own collation,
    `ReportedCollationName`, `namedCharsetCollation`; USING binary is CAST AS
    BINARY), characters cs lacks become '?'
    and a binary string's bytes are read in cs (`charsetRoundTrip`,
    `pkg/charset`); storage stays UTF-8, so HEX of a latin1 or ucs2
    result shows UTF-8 bytes. Date and time functions returning NULL for an argument they
    cannot read go through it too (`noteTemporalArgument`,
    `temporalArgFunctions`, called after the scalar handlers), and a
    comparison with a NULL left operand does not evaluate its right one
    (`BinaryExpr.Evaluate`, MySQL's Arg_comparator), so it raises
    nothing; nor do bit operators, `d + INTERVAL`, BETWEEN and LIKE, and
    functions MySQL ends at a NULL argument skip the rest
    (`nullStopFunctions`, `pkg/query/null_argument_stop.go`, MySQL 8.4's
    list function by function: ROUND, REPEAT, IN lists and DIV read
    every argument; JSON functions by argument position, `jsonNullStops`:
    a NULL document or path stops, a NULL value to set does not); ELT and MAKE_SET evaluate only the strings chosen
    (`choiceArgumentSkipped`). The query package reports its conversions through
    `query.ConversionNoter` (the catalog's EvalContext): integer
    parameters read from text (`noteIntegerTruncation`). MySQL reads
    TEXT/BLOB columns as numbers quietly, and VARCHAR values its length
    check misses (`EvalContext.QuietNumber`, through
    `query.QuietNumberEvaluator`/`lobNumber` in comparisons with numbers,
    arithmetic, IN lists of numbers and BETWEEN numbers, CAST AS DOUBLE;
    CAST AS DECIMAL warns DECIMAL with the text as given and reads a
    TEXT/BLOB column quietly, 1366 without a number, `decimalCastText`,
    `query.LOBColumnEvaluator`). Queries a data
    change runs for itself (a join's main table read whole forwards a
    refused conversion of its own conditions to the strict binding when
    MySQL reads it first, its filter estimate leaving at most one row,
    `mainTableRowFilter`, `condFilter`; `withinDataChange`: UPDATE/DELETE ... LIMIT's
    row pick, INSERT's WITH query) keep its strict binding in `DB.query`. DECIMAL writes note rounded digits (`decimalRounded`, note 1265;
    `lenientDecimalText` for '2.25abc').
  - **Collations** (`catalog_collation.go`). Strings compare byte-wise
    (`utf8mb4_bin`, `catalog.DefaultCollation`) unless a column has a
    case-insensitive collation (`*_ci`) from its COLLATE clause or its
    table's default (`TableDef.Collation`: the COLLATE table option, or
    the default collation of a CHARSET-only option; text columns without
    their own collation take it at CREATE/ADD/MODIFY). Declared names are
    normalized (the column attribute `TEXT BINARY` / `CHAR(n) BINARY` is
    utf8mb4_bin; NVARCHAR/NCHAR/NATIONAL types are utf8mb3_general_ci,
    `nationalCharType`, and utf8mb3 columns refuse four-byte characters,
    `beyondUTF8MB3`; `normalizeCollation`: utf8mb3_x kept and utf8_x is
    utf8mb3_x, reported with charset utf8mb3, `collationCharset`; NOCASE and
    latin1_swedish_ci become utf8mb4_general_ci; BLOB/BINARY columns take
    no collation, `binaryDataType`). A comparison folds by the
    collation's kind (`foldKind`, `catalog_collation_fold.go`: general_ci
    with 'ı' = 'i' and 'ß' = 's'; unicode_ci (UCA 4.0) with 'ı' after 'i',
    'ß' = 'ss', 'ø' after 'o'; 0900_ai_ci/unicode_520_ci with 'ø' = 'o',
    'æ' = 'ae'; turkish_ci and tr_0900_ai_ci with ç ğ ı ö ş ü letters of
    their own and 'I' the capital of 'ı'; _as_ci case only): case and
    accents stripped, NO PAD. A letter of its own folds to its base letter
    plus `foldMarker` (U+10FFFF), so it sorts after the base letter's words;
    LIKE folds one rune per character (`foldLikeString`, `Folder.FoldLike`).
    Fold decisions carry the kind, not a bool (`selectColInfo.folds`,
    `RowFolds`, `query.CollationEvaluator.ComparisonFold` returning a
    `query.Folder`); a new folding site must take the kind of the operand's
    collation. Folded index keys record their rules
    (`IndexDef.FoldVersion`, `CurrentFoldVersion`); older ones are rebuilt
    on open (`IndexesWithoutNullEntries`). MAX of an indexed folding column
    without WHERE returns the last of equal values, as MySQL reads the
    index's end (`columnLeadsIndex`). Punctuation is placed as each
    collation orders it (fold version 4): general_ci weighs letters as
    capitals, so [ \ ] ^ _ ` { | } ~ follow the letters (`weighASCII`:
    0x7f and the character; non-ASCII letters fold to capitals, 'Æ' <
    '×'), and the UCA collations fold punctuation, symbols, spaces,
    numbers and controls by MySQL 8.4's primary weights (`ucaFoldTable`,
    `uca_punct.bin`, written by `mkuca/extract.py` and `mkuca/pack.go`
    from a MySQL server: a weight below the digits is 0x01 and two
    bytes, one of an ASCII letter or digit that character, an ignorable
    character nothing; 0900_as_ci leaves out accented ones). Characters
    past the BMP are one weight in general_ci (U+FFFD's) and the UCA
    4.0.0 collations (`oneSupplementaryWeight`), and trailing characters
    weighed as a space are padding in PAD SPACE ones. Letters of other
    scripts still fold by code point (Greek and Cyrillic order and their
    accents, kana, fullwidth forms), as do the PAD SPACE collations'
    characters weighed below a space at the end ('a\t' < 'a' in MySQL).
    The PAD SPACE folding collations (general_ci,
    unicode_ci, unicode_520_ci, turkish_ci: `foldKind.padSpace`) drop
    trailing spaces in their fold ('a' = 'a ', one UNIQUE value), while LIKE
    and the 0900 collations count them, as in MySQL; byte-wise comparisons
    (utf8mb4_bin, PAD SPACE in MySQL) stay NO PAD. `compareValues` reads
    date- and time-shaped strings as temporal values (a date equals its
    midnight date-time, fractions padded, TIME texts as durations), which
    DATE/DATETIME/TIME values need; character columns hold text, so
    ORDER BY, GROUP BY order and DISTINCT of one (`selectColInfo.text`,
    `characterColumn`: declared CHAR/VARCHAR/TEXT/BINARY/BLOB types, or a
    derived column with a collation), a hash join of two and IN lists of
    date-shaped texts (`query.untypedDateList`) compare them as strings
    (`compareTextValues`, `catalog_text_compare.go`;
    `TestCharacterColumnsCompareDateTextsAsStrings`). MIN/MAX and derived
    set operations whose column the catalog cannot type still read them
    as dates. A comparison folds when an
    operand is a folding column or says `COLLATE x_ci`, and only between
    texts: against a number or a DATE/DATETIME/TIME value it compares by
    that type (`query.NumberCompared`, `temporalCompared`, `foldedMixedIn`
    for IN lists mixing them, `joinColumnsFold` for joins; a folded
    '-2' is no number); `BINARY x` and
    `COLLATE utf8mb4_bin` force byte-wise. Both parse to the function
    `query.CollateFunction`. In MySQL sessions an unknown collation is
    1273 and a string literal of another character set than the
    collation's (introducer, binary for hex, else the connection's) 1253
    (`EvalContext.CheckCollate`, `catalog_collate_check.go`; columns are
    not checked, as they are stored as utf8mb4). Comparisons whose
    collations do not aggregate are 1267, or 1270 for three operands
    (`checkCollationMix`, `catalog_collation_mix.go`, a port of
    DTCollation::aggregate over the operands' collations and
    derivations: comparison operators, LIKE, IN, BETWEEN, STRCMP, in
    whole SELECTs and through `CheckDataChangeCollationMix` in
    UPDATE/DELETE; MySQL sessions only; string functions' result
    aggregation too, `stringResultOperands` over
    `stringResultArguments`, numbers NUMERIC latin1 and NULL IGNORABLE
    binary operands there; a converted string a character
    set lacks characters of, `query.CharsetHolds`); a column declared in a
    character set stored as UTF-8 (`ColumnDef.ForeignCharset`,
    `TableDef.ForeignCharset`, `foreignCollation`) is not checked, as its
    collation is not MySQL's. A BINARY/VARBINARY/BLOB column (or a string
    function of one) compares bytes against any implicit collation
    (`binaryColumnRef`; an IN list with one, `binaryItem`). Folding is applied by `BinaryExpr`, `InExpr`
    (lists), `BetweenExpr` and `LikeExpr` through the optional
    `query.CollationEvaluator` (implemented by `EvalContext`; the column
    lookup runs only once some column folds, `Catalog.foldingCollations`),
    and separately by hash joins (`joinColumnsFold`), GROUP BY keys
    (`groupValue`; an expression takes the collation of a collation-keeping
    function's argument, `operandCollation` with `collationKeepingFunctions`,
    so GROUP BY LEFT(s, 3) folds), COUNT(DISTINCT), single-table DISTINCT and ORDER BY
    (`selectColInfo.folds`) and UNIQUE scans (`columnValuesEqual`).
    Indexes store folded keys when `IndexDef.Folded` (`indexColumnKey`);
    an unfolded index on a folding column (built before this, or a
    UNIQUE whose values collide once folded) is not used for lookups
    (`indexServesColumn`), and REINDEX/MODIFY rebuilds set the flag
    (`rebuiltIndexEntriesLocked`). Table keys hold primary-key values as
    given, so CREATE TABLE gives a primary key with a folding column a
    hidden unique index `<table>__pk_ci` (`IndexDef.Hidden`, skipped by
    `GetTableIndexes` and `tableKeys`) that enforces it and serves its
    lookups; it keeps its name when the table is renamed, so find it with
    `Catalog.PrimaryKeyFoldIndex`, never by the table's name. ALTER TABLE
    table options (DEFAULT CHARSET/COLLATE/COMMENT, action TABLE_OPTIONS,
    `Catalog.SetTableOptions`) set the table default and comment; CONVERT
    TO CHARACTER SET (action CONVERT_CHARSET, `Catalog.ConvertTableCharset`)
    also sets every text column's collation, widens TEXT types when the
    character set needs more bytes and rebuilds the indexes. Derived results (derived tables, views evaluated as one, set
    operations, materialized CTEs) carry per-column collations
    (`cteResultSet.collations`, worked out from the statement by
    `resultCollations`, `catalog_result_collation.go`: column references,
    COLLATE and collation-keeping string functions; a set operation's
    NULL first branch takes a later branch's DECIMAL marker and two
    DECIMAL markers merge, `mergedDecimalMarker`) into the ColumnDefs
    the outer query evaluates with (`columnsWithCollations`; CAST AS CHAR
    takes the default collation, recursive CTEs their anchor's,
    `executeRecursiveCTE`), and
    `applyOuterQuery` folds DISTINCT / COUNT(DISTINCT) over them. NULLIF compares like = (`nullIfByEquality`) and has its first argument's collation (`collationArgs`). INSTR,
    LOCATE, POSITION, FIELD, STRCMP and FIND_IN_SET fold their arguments
    when the first and another compare folded (`foldCollatedArguments`,
    `pkg/query/ast.go`; INSTR/LOCATE/POSITION compare same-byte-length
    stretches, as MySQL's my_instr_mb, `foldedLocate`); REPLACE stays case-sensitive, as in MySQL. GREATEST/LEAST of strings
    compare folded and return the argument as given (`foldedExtreme`; next
    to numbers every argument compares as its text under the strings'
    collation, the numbers' positions from `mixedExtremeText`, and the
    winner's text is returned: LEAST('€', 0) is '€' under
    utf8mb4_0900_ai_ci). Regular expression functions
    (REGEXP/RLIKE, REGEXP_LIKE/INSTR/SUBSTR/REPLACE) are compiled
    case-insensitively when subject and pattern compare folded and
    match_type has no 'c' (`caseInsensitiveRegexp`, `pkg/query/ast.go`,
    marks the pattern with `query.RegexpFoldPrefix`). They run on
    `pkg/icuregex`, a backtracking matcher written to ICU's behavior
    (`catalog_regexp_engine.go`: `compileRegexp` caches by pattern and
    `icuregex.Options`, match types c/i/m/n/u by `regexpOptions`):
    ICU's syntax and errors with their positions (look-around,
    back-references, possessive/atomic groups, \Q...\E, set operations,
    Unicode classes, full case folding; `\N{name}` is 3690), empty-match
    iteration (REGEXP_INSTR/SUBSTR search their `pos` suffix as a region,
    REGEXP_REPLACE the whole text from `pos`), and MySQL's default
    regexp_time_limit/regexp_stack_limit (32 / 8000000, `regexpLimits`:
    3699/3698, counted in ICU's units: one tick per saved state, frames
    of ICU's size; `pkg/icuregex/limits_test.go` holds MySQL's thresholds;
    the variables are global in MySQL and not settable here). Errors keep
    MySQL's wording (`regexpError`, `catalog_regexp_errors.go`) and the
    protocol maps them by message (`mysqlRegexpErrorCode`).
    REGEXP_REPLACE replacements are ICU's (`regexpReplacement`). A binary
    subject or pattern next to a character string is 3995
    (`query.CharsetMismatchError` from `regexpCharsetMismatch`; binary by
    syntax: hex and _binary literals, CAST AS BINARY, the BINARY
    operator (parsed as COLLATE 'binary'), BINARY/VARBINARY
    columns but not BLOBs, `binaryResultFunctions` and collation-keeping
    functions of one, `catalog_regexp_charset.go`; an LPAD/RPAD of a
    constant NULL or negative length, or REPEAT of such a count, is none,
    as MySQL folds it, `foldsToNullPad`; a string function whose
    deciding arguments are all NULL is one, `nullStringCall`
    (CHARSET(LEFT(NULL, 2)) is binary, REGEXP_LIKE(LOWER(NULL), 'a')
    3995; it gives way to other arguments as a NULL does; IFNULL,
    COALESCE, NULLIF and IF fold to a NULL constant; a search
    function's number inside a string function takes the searched
    string's character set, `searchedArgument`, while REGEXP_REPLACE's
    result is neither, matched against both); the same test,
    `IsBinaryString`, makes LIKE match bytes and CHARSET()/COLLATION()
    'binary'). MySQL refuses it when
    the statement is resolved; here a SELECT without FROM is checked
    whole before it runs (`checkConstantRegexpCharsets`,
    `catalog_regexp_resolve_check.go`: calls a CASE, MAKE_SET or NULL
    argument skips, subqueries without FROM), otherwise only a call that
    runs fails. ORDER BY
    of joins, grouped queries (`markGroupOrderByFolds`, through the grouped
    resolver, so ORDER BY 1 counts; grouped joins call it from
    `executeSelectWithJoinAndGroupBy`) and derived results
    (`applyOuterQueryProjection`, and `applyOuterQueryAggregates` for grouped
  ones) folds a case-insensitive sort key
    (`markOrderByFolds`; information_schema columns are utf8mb4_general_ci,
    as MySQL's are, and referencing one turns the collation checks on), and single-table DISTINCT/ORDER BY folds
    expression columns too (`markFoldingSelectColsExprs`). MIN/MAX of a case-insensitive argument compare folded and return
    the first value found in key order (`minMaxCompare`; the
    single-table fast path scans them in key order, grouped,
    joined and derived aggregates). A set operation column with text on
    one side and numbers on the other compares and returns text, as in
    MySQL (`textSetOpColumns`, `pkg/engine/set_op_text_columns.go`, by
    declared types; derived ones `textSetOpSides`,
    `catalog_set_op_text.go`, by values). A column with a DATE on one
    side and a DATETIME/TIMESTAMP on the other is a DATETIME whose DATE
    values read with a midnight time before rows are compared
    (`widenSetOpDates` before keying in `unionOf` and the streamed
    chain; derived ones by `setOpDateWidening`,
    `catalog_set_op_dates.go`, which types columns from the statement:
    column references, MIN/MAX of one, CAST, NULL, and temporal
    expressions through the
    engine's `staticTemporalType`, `catalog.SetTemporalExprTyper`; at the
    top level `commonSetOpType` reads a `temporalDecl`'s static type;
    `TestSetOpDatesCompareAsDatetime`); not when a branch anywhere in the
    operation makes the column a string or a number, since MySQL types
    the columns over all branches at once (a side that is itself a set
    operation enters `commonSetOpType` with its TEXT type's length in
    characters, `mergedSetOpSide`, and binary types merge by bytes,
    `binarySetOpType`; a right side that is a set operation joins its
    branches' types left to right, `foldedRightSetOpType` over
    `Rows.setOpLeaves`/`staticSetOpLeaves`, and a parenthesized set
    operation without ORDER BY/LIMIT is combined as the enclosing one's
    nodes, `inlinedSetOpBranch`; `setOpTreeColumns`,
    `catalog_set_op_text_dates.go`: `noWiden`, and `str` for a column
    that is a string over the whole tree, whose numbers every node turns
    into text with their own branch's digits, `branchStoredText`;
    recorded for each inner node in the call's subquery cache by
    `noteSetOpRoot`; the engine passes them down, `unionOfIn`,
    `unionNode.widen`; a parenthesized branch run on its own still
    widens; a hybrid item's TIME value there is the zero date-time with
  1292, `HybridSetOpItems`/`HybridTimeAsDatetime`, as MySQL stores it
  through its text). Sides of DATETIME/TIME types of
    different fractional digits are padded to the wider type's
    (`PadTemporalDigits`): DATETIME UNION DATETIME(3) keeps
    '... 00:00:00.000' once. The engine's set operation sort orders TIME
    texts as durations (`catalog.CompareTimeTexts` in
    `compareUnionValues`); in MySQL sessions it leaves ties as filesort
    of the temporary table does (`catalog.FilesortTemporaryOrder` from
    `applyUnionOrderBy`, `unionOrder.filesortShape`: std::sort, the
    bounded queue with a LIMIT, records within the sort buffer, text keys
    only up to 100 rows). Set operations (UNION/INTERSECT/EXCEPT and their ORDER BY, top-level
    `DB.executeUnion`, whose UNION de-duplicates through
    `distinctSetOpRows`, `set_op_dedupe.go`, and derived `executeCTEUnion`) compare and sort the
    columns that fold folded (`setOpFolds`, from the first branch's
    `resultCollations`; `FoldRowForCompare`), keeping the first row met.
    Window PARTITION BY keys, window ORDER BY (sort and peers) and window
    MIN/MAX fold too (`windowExprFolds`, flags computed once per window;
    joins mark their result columns first, `markJoinWindowFolds`).
    `x IN (SELECT y ...)` folds through `query.FoldingInSubqueryEvaluator`
    (`InSubqueryFolds`: an explicit COLLATE on x decides, else y's declared
    collation, so a `_bin` column wins as in MySQL, else x's; value-set
    results use `foldedValueSet`). DISTINCT of joins and grouped queries
    folds through `markResultColumnFolds`/`selectColFolds`, and
    GROUP_CONCAT folds its DISTINCT (`withMinMaxFold`,
    `distinctAggregateValuesFold`) and its ORDER BY
    (`groupConcatOrderedRows`). Its ORDER BY follows MySQL's sort tree
    (`catalog_group_concat_order.go`): a NULL key is its type's zero value
    (`groupConcatNullKey`), equal keys come in reverse row order, and
    DISTINCT keeps each value's first row before sorting
    (`firstRowPerValue`). A comparison of a declared binary column
    (utf8mb4_bin) with a folding one compares byte-wise, as in MySQL
    (`declaredBinaryColumn` in `ComparisonFolds`, and `joinColumnsFold`). Two
    string literals or placeholders (or collation-keeping functions of
    them, TRIM('ABC'), and `literalStringFunctions` of literals such as
    EXPORT_SET, `isLiteralOperand`; the formatting and hashing
    functions HEX, MD5, DATE_FORMAT, ... whatever their arguments,
    `query.ConnectionCharsetFunction`, CAST AS CHAR and strings built
    from numbers or number columns, `nonStringColumn`; COLLATION()
    reports them so, `fixedResultCollations` for system, binary and
    temporal results) compare under the default
    collation (MySQL's connection collation; `Catalog.literalsFold`), so
    'a' = 'A' is true under a `_ci` default.
    `Options.DefaultCollation` (server `-default-collation`, `[storage]
    default_collation`; `Catalog.SetDefaultCollation`) is the default of
    tables created without COLLATE/CHARSET; "" keeps them byte-wise. It is
    reported as the database's collation (`Catalog.DatabaseCollation`:
    @@collation_database/_server/_connection, SCHEMATA, SHOW CREATE
    DATABASE).
  - **NUL bytes** — a raw NUL inside a quoted string is part of the
    literal (PHP sends binary values unescaped); outside one it is
    refused, so nothing after it is silently dropped.
  - **Syntax errors** — `Parser.Parse` and the lexer wrap their errors in
    `query.SyntaxError` (`syntaxErrorAt`: the text from the failing token,
    80 characters, and its line; a check that knows a better token, such
    as LIMIT's count or a call's closing parenthesis, wraps it itself),
    and the protocol sends 1064 in MySQL's "near '...' at line N" wording
    unless the message says the form is not supported. Error() keeps the
    parser's text. Punctuation never parses as an identifier
    (`wordToken`).
    A look-ahead that parses an expression and backtracks (the keyword
    forms of SUBSTRING and TRIM, `parseSubstringFrom`, `parseTrimFrom`;
    INTERVAL tails) restores `placeholderCount` with `pos`, or the
    statement's later `?`s are numbered past its arguments.
  - **Comments** — `--`, `/* */` and MySQL's `#` line comment are skipped
    by the lexer (`skipWhitespaceAndComments`; `--` only before
    whitespace, a control character or the end, `query.IsDashComment`,
    also in `SplitStatements` and the protocol: `5--2` is 7); a COM_QUERY of comments
    only is answered with OK (`commentOnlyQuery`). An executable comment
    `/*!NNNNN ... */` reads exactly five version digits and is skipped
    whole when NNNNN is past `query.MySQLVersionID` (keep it in step with
    `catalog.MySQLServerVersion`; `StripExecutableComments` agrees); a
    select item is named without its markers (`itemTextWithoutExecMarkers`:
    `1 /*!80000+1*/` is `1 +1`), and each version not followed by
    whitespace is warning 4164, added when the statement's warnings are
    collected (`withParseWarnings`, `query.VersionCommentWarnings`), so a
    cached parse still warns. Deprecated type and character set syntax
    (display widths, ZEROFILL, float digits, YEAR(4), utf8/utf8mb3 names
    and collations, NATIONAL types) warns the same way, from the tokens
    (`query.DeprecationWarnings`, `DeprecationWarning` carries the code).
  - **LIKE escapes** — the default escape character is the backslash
    (`EvalLike`; ESCAPE '' turns escaping off), and the lexer keeps `\%`
    and `\_` in string literals as two characters, as MySQL does, so
    `LIKE '%\%%'` and ORM-escaped bound patterns match a literal % or _.
  - **MySQL builtins that need the parser:** `a DIV b` is parsed as
    `INTDIV(a, b)` (a zero divisor errors, like `/`). INTERVAL amounts
    (`IntervalExpr.Evaluate`) round half away from zero, DOUBLEs
    (exponent literals, DOUBLE functions, float-bound placeholders,
    `approximateExpr`) half to even, except strings
    (their leading integer, `leadingInterval`: 'abc' is 0) and fractional
    SECONDs (kept, as MICROSECONDs with `IntervalValue.FracSecond`); a
    date-time result of a fraction-less value shows six fractional digits
    only when it has microseconds (`formatIntervalResult`; a TIME operand counts as typed and
    keeps its digits, `TimeAsDatetime`, while a time-shaped string with
    `IntervalValue.TypeKnown` is read as a date-time), unless MySQL's
    typing applies: `IntervalValue.Scale` (the interval's decimals,
    `intervalScale`) and `Typed` (a DATE/DATETIME operand, set by
    `markTypedInterval` in BinaryExpr and DATE_ADD evaluation) give a
    typed operand max(its digits, Scale) and a string six digits with
    microseconds. `parseFlexibleTime` (every date function's parser) reads an integer as a
    MySQL date number (`mysqlDateNumber`, number_to_datetime's ranges: 101
    is 2000-01-01, 1/0/100 are no date; a fraction is a date-time
    number's microseconds, `fractionalDateNumber`; ADDTIME/SUBTIME read
    numbers from 1e10 as date-times, `dateTimeNumber`; a BIGINT UNSIGNED
  value past BIGINT is its signed value to TIME functions and CAST AS
  TIME, `signedTimeNumber`) and never as Unix seconds, except
    with SQLite's 'unixepoch' modifier (`parseModifiedTimeValue`); year-only
    strings ('2024') are no date; text made of digits is read by
    str_to_datetime's part widths instead (leading digits ending at a
    point by its internal format, `internalFormatParts`; `parseFlexibleTimeValue`,
    `digitTextTime`, `catalog_digit_text_dates.go`: DATE('12121') is
    2012-12-01, '121' no date; date function sites pass the argument, not
    its text). CAST to DATE, DATETIME(fsp), TIMESTAMP and TIME(fsp) goes through
    `EvalTemporalCast` (`query.TemporalCastEvaluator`): MySQL's
    normalization, rounding to the precision, numbers as [YY]YYMMDD[hhmmss].
    CAST AS YEAR is `castYear` (dates give their year, 1292/1525 warnings).
    EXTRACT of a unit with time parts (HOUR ... SECOND_MICROSECOND) parses
  to `EXTRACT_TIME('unit', x)` (`query.ExtractTimeFunction`,
  `extractTimeHandler`: two digits per part, six for MICROSECOND, a TIME's
  sign and full hours; text read as HOUR() reads it, `extractTimeText`;
  numbers below 1e10 that are no TIME are NULL with 1292, `noteTimeNumber`); other units map to the date functions.
  A function argument with junk after a delimited date-time is read up to
  the junk (`parseTruncatedDatetime`, last in `parseFlexibleTime`;
  `catalog_datetime_args.go`, also `unixTimestamp` and
  `UnixTimestampScale`, which types UNIX_TIMESTAMP of constants).
  Date differences never go through a time.Duration, which saturates past
  292 years (DATEDIFF uses day numbers, `mysqlTimestampDiff` Unix
  microseconds); UNIX_TIMESTAMP/FROM_UNIXTIME stop at `maxUnixTimestamp`,
  and TIME + INTERVAL past 838:59:59 is NULL (`applyIntervalToTime`,
  warning 1441).
  `CONVERT(x, type)` is parsed as
    `CAST(x AS type)` and `CONVERT(x USING cs)` as `x` (`parseConvert`);
    `INSERT(str, pos, len, new)` is parsed as a function when the INSERT
    keyword is followed by `(` in an expression. The common MySQL scalar set
    is implemented — see `integration/mysql_compat_functions_test.go`.
    Logical `a XOR b` parses (between OR and AND,
    `parseXor`) to the function XOR, which returns a Go bool like AND/OR
    (JSON true/false). Predicates (IN, BETWEEN, LIKE, REGEXP, MEMBER OF;
    `parsePredicate`) bind tighter than comparisons: `a = b IN (0)` is
    `a = (b IN (0))`. A hex literal as a condition is its number
    (`evalConditionOperand`), and so is an IF/CASE choosing one in
    operators, conditions, IN lists, BETWEEN, `hexNumberFunctions` and
    integer parameters (`hexBranchOperand`, ELT's chosen argument too,
    `eltCall`,
    `pkg/query/chosen_branch.go`: the operand becomes the literal, or a
    copy whose conditions are the truth values they gave, so none runs
    twice; arithmetic reads the chosen literal as a DOUBLE,
    `chosenHexAsDouble`, and a bytewise bit operator, `bitOpBytewise`,
    the IF/CASE's bytes through CAST AS BINARY, `branchAsBinary`; a hex
    literal IN a list mixing numbers and strings compares each item by its
    type; NULLIF
    of a hex literal is the literal when it is not NULL); date functions read an IF/CASE argument through its chosen
    branch (`chosenBranchDateArgs`, MySQL's get_date; TIME() only for a
    DATE branch, which is midnight, `isChoice`). A CTE's main query may be a set
    operation (`WITH c AS (...) SELECT ... UNION ...`, wrapped as SELECT * FROM
    (set operation) in `parseWithCTE`). `FROM DUAL` is dropped by the parser (`isDualContinuation` keeps a
    real table named dual usable in joins); `REGEXP_SUBSTR`/`REGEXP_INSTR`
    live in `catalog_eval_regexp_mysql.go` (character positions, match
    types c/i/m/n/u). Hex and bit-value literals (`0x41`, `x'41'`,
    `b'1'`) parse to a `*query.StringLiteral` with `Hex` set (not
    `_binary X'41'`, a binary string with `Introducer` "_binary", which
    `exprToSQL` stores as `_binary X'..'`): a binary
    string, read as an unsigned number (`HexNumber`) only by arithmetic and
    numeric comparisons (`query.NumericHexOperands`), numeric columns
    (`hexForColumn` on INSERT/UPDATE/DEFAULT/PK keys) and numeric CASTs
    (`CastExpr.Operand`); serialized as `X'..'`. `:=` lexes as `TokenAssign`;
    SET reads it as `=`. A statement assigning user variables in an
    expression (`SELECT @r := @r + 1 ...`, `query.AssignsUserVariables`;
    not CREATE bodies) is parsed with a `query.UserVariables` store (the
    engine's `Session`, else a statement-local one): `@v` becomes
    `query.UserVariable` and `@v := e` `query.UserVarAssign`, evaluated per
    row. Such statements are never cached (the AST holds the store), and
    `hasSubqueriesInExpr` reports assignments so parallel scans stay off.
    `CloneStatement` shares the store rather than copying it. A stored program body with
    `:=` is parsed with a `query.DeferredUserVariables` store, which
    `routineExec.bind` replaces by the caller's (`query.BindUserVariables`).
  - **JSON_TABLE** (`query.JSONTable` on `TableRef.JSONTable`, parsed in
    `json_table.go`; `catalog_json_table.go`) is expanded at the start of
    `selectLockedInternal` (`expandJSONTables`): an uncorrelated one becomes
    a per-query result set under its alias; a lateral one (its document
    reads a column of a table earlier in FROM) is materialized together
    with that table (each row followed by its JSON_TABLE rows; LEFT JOIN
    supports only ON TRUE) into one result set that replaces the table, and
    `alias.column` references to either are rewritten. A JSON_TABLE column
    named like a column of that table is stored as `jtalias\x1fname`.
    Column values convert like MySQL (wrong type or non-scalar: ON ERROR,
    default NULL; ERROR ON ERROR/EMPTY gives MySQL's 3156, 3665, 3666 and
    3669, `jsonTableColumnValue`; repeated column names are 1060,
    `duplicateJSONTableColumn`). `[INNER] JOIN` without ON is a cross join.
    A document reading an outer query's column is substituted like any
    outer reference (`resolveOuterRefsInDerived`; bare names through
    `outerUnqualifiedNames`, JSON_TABLE columns counted by
    `queryScopeColumns`).
    `LATERAL (SELECT ...) alias` (`TableRef.Lateral`) is expanded by the
    same pass (`expandOneLateral`; `mergeLateral` is shared): the subquery
    runs per row of the one earlier table it references, with that row's
    values as outer references; one reading no earlier table (and not
    first-after-the-first) is an ordinary derived table.
- **CREATE TABLE ... AS SELECT** — columns read from NOT NULL columns (and
  COUNT, DEFAULT 0) are NOT NULL (`ctasNullability`, from `Rows.ColumnOrigins`);
  DECIMAL expression types carry MySQL's precision (`decimalPrecision`),
  and string functions (CONCAT, CONCAT_WS, UPPER, LEFT, LPAD, SUBSTRING,
  IFNULL of strings, ...) are VARCHAR(n) by MySQL's length rules
  (`stringFunctionType`, `pkg/engine/string_result_length.go`: INT 11,
  BIGINT 20, DATETIME(3) 23, DECIMAL(p,s) p+2), which also sets their
  wire metadata and view column types; TEXT columns count their byte
  limit as characters (TEXT 65535) and results past 16383 characters are
  LONGTEXT (hinted `LONGTEXT(n)`, `longTextDecl`, so the wire length and
  set operation merges keep n; stored types drop it, `plainLongText`;
  text BLOB wire lengths are byte limits times the result set's longest
  character, `blobResultLength`), while CTAS makes an expression's VARCHAR/VARBINARY over 512
  characters TEXT/BLOB (`ctasWideStringType`), as MySQL does. Predicates and integer functions
  are declared by `integerResultType` (`integer_result_type.go`): BIGINT
  on the wire, int (`intDecl`) or bigint in CTAS by MySQL's widths;
  COUNT BIGINT and DOUBLE arithmetic/aggregates DOUBLE (`doubleArithmetic`,
  `doubleAggregate`; float arguments are DOUBLE params);
  integer + - * by MySQL's display lengths (`integerArithmeticLength`,
  int up to 11; temporal columns by their number's digits,
  `arithmeticOperandLength`; unsigned with an UNSIGNED operand or
  literal, `unsignedIntegerExpr`, `unsignedLiteral`, UNSIGNED columns by
  their digits, `unsignedColumnLength`, signed columns then without the
  sign, `signDropped`), binary strings for CAST AS BINARY and string
  functions of a binary operand (`binaryOperand`), numeric functions and COALESCE/IF/CASE branches by
  `expression_result_types.go` (window ranking functions BIGINT UNSIGNED;
  FLOOR/CEIL of exact numbers evaluate to int64, `query.exactFloorCeil`) (`integerFunctionLength`,
  `integerLiteralType`, `doubleFunction`, `stringLiteralType`; DECIMAL
  precision of ROUND/TRUNCATE/division/branches in `decimalPrecision`),
  and expression nullability by `exprNotNull` (`result_origin.go`; NOT
  NULL CTAS columns get DEFAULT 0 or ''), and integer columns count their digits in DECIMAL
  precision (`integerDecimalPrecision`). Functional key parts are
  described by `catalog.FunctionalKeyPart` (canonical text, nullability)
  and keys over virtual columns sort last (`virtualColumnKey`).
  `executeCreateTableAsSelect`
  (`pkg/engine/database_ddl.go`) gives the query's columns their declared
  result types (`Rows.declTypes`, parsed back into a column definition by
  `ctasColumnDef`), else types inferred from the values; with declared columns (`CREATE TABLE t (defs) SELECT ...`) it
  runs `executeCreateTable` with MySQL's column order (declared columns the
  query lacks first, then the query's) and inserts by column name.
- **Table value constructors and derived column lists** — `TABLE t`
  parses to `SELECT * FROM t` and `VALUES ROW(...), ...` to `SELECT *
  FROM (<rows joined by UNION ALL, columns column_0, ...>) AS __derived_n`
  (`parseTableStatement`, `parseValuesStatement`), as statements, derived
  tables, INSERT sources and set operation operands (first or later,
  `parseSetOp`, `foldIntersect`). A derived column list, `(query) AS t (a, b)`,
  is applied at parse time as aliases on the query's select list
  (`renameQueryColumns`: a set operation's first branch, a parenthesized
  query's inner one; a select list with `*` is refused, and a count
  mismatch is MySQL's 1353).
- **Session limits** — sessions bind per statement (`bindStatementClock`)
  group_concat_max_len (`BindGroupConcatMaxLen`, default 1024: GROUP_CONCAT
  results are cut at a character boundary with warning 1260,
  `capGroupConcat`; embedded calls without a session are not cut) and
  collation_connection when set (`BindConnectionCollation`: the fold of
  literal-only comparisons, `Catalog.literalFold`) and
  div_precision_increment (`SQLModeFlags.DivPrecisionIncrement`, read by
  `catalog.DivPrecisionIncrement` and `query.DivPrecisionIncrement`: the
  digits / and AVG add, never a literal 4) and
  default_week_format (`BindDefaultWeekFormat`, WEEK(date)'s mode; lent
  to parallel workers with the clock) and lc_time_names
  (`BindLCTimeNames`, `catalog_locale.go`: the month and weekday names of
  DATE_FORMAT, DAYNAME and MONTHNAME from `mysqlLocales`, generated from a
  MySQL server; SET checks it by name or id, `lcTimeNamesValue`, as
  `sqlModeValue` reads sql_mode's bit mask and `numericCharsetValue`
  collation ids) and the sql_mode switches the
  evaluator reads (`BindSQLModeFlags`: ALLOW_INVALID_DATES in
  `normalizeTemporalValue`, `temporalParts.invalidDay`, date functions
  still read such dates as no date; HIGH_NOT_PRECEDENCE and REAL_AS_FLOAT
  reach the parser as `ParseOptions` through `Session.parserModes`, and
  REAL is stored as FLOAT, `EngineDialectText`; NO_UNSIGNED_SUBTRACTION through
  `query.UnsignedSubtractionEvaluator`, TIME_TRUNCATE_FRACTIONAL in
  `normalizeDatetimeText`/`normalizeTimeColumnValue`). max_execution_time
  (or a `/*+ MAX_EXECUTION_TIME(n) */` hint) gives a top-level SELECT a
  context deadline in `DB.Query` (`maxExecutionTime`, error 3024).
  `@@x` items of a SELECT with FROM are expressions, not columns
  (`buildSelectColumnInfo`). A system variable's name may be backquoted
  after an optional scope (``@@GLOBAL.`innodb_page_size` ``): the lexer
  makes it the bare `@@GLOBAL.innodb_page_size` token
  (`systemVariableScope`), and the column keeps the text as written
  (`selectItemText`, and `parseSelectItem` for substituted session
  variables).
- **Expression typing cost** — typing walks (`decimalScaleOf`,
  `integerOperand`, `stringOperandLength`, `derivedResultSource`) must
  not ask the same subtree twice per level: a nested shape then costs
  2^depth (derived tables are memoized per select node,
  `derivedMemoKey`; COALESCE measures each argument once), and parser
  look-aheads that backtrack keep what they parsed (`keepLookahead`,
  `takeLookahead`). The outer-reference resolver returns a nested
  subquery's own node when nothing in it changed (`subqueryChanged`):
  caches keyed by the node missed every copy, and nested IN/EXISTS ran
  2^depth times; a CTE's collations come from its materialized result
  before its view registration (`refColumnCollations`), and a view's
  column origins reuse its body's (`derivedColumnOriginsOf`).
  `TestNestedExpressionCost` covers the known shapes.
- **CTEs naming themselves** — a CTE whose body reads its own name
  without a UNION is 3573 under RECURSIVE; otherwise the name is the
  table of that name, so the body is materialized before the CTE exists
  (`ExecuteCTE`): registered as a view, it was inlined into itself until
  the stack overflowed.
- **Recursive CTE members** — `recursiveCTEMembers` flattens the UNION;
  members reading the CTE are recursive (`selectReadsTable`), run per
  iteration after the anchors (naming the CTE once, in their FROM
  clause: 3577, `recursiveTableReadOnce`); LIMIT/OFFSET over the UNION cap the rows,
  ORDER BY over it is 1235 and an aggregating recursive member 3575
  (`selectAggregatesOrWindows`). A recursive member's values are not
  fitted to the anchor's column widths (MySQL's 1406).
- **Recursive CTE limits** — `executeRecursiveCTE` stops after the
  session's @@cte_max_recursion_depth iterations (`BindCTEMaxRecursionDepth`,
  bound with the statement clock, `bindStatementClock`; 3636) and at
  `maxRecursiveCTERows` (1M) rows.
- **View bodies and WITH in DML** — a view body may be parenthesized or a
  non-recursive WITH query (`parseCreateView`; CTEs are inlined as
  derived tables, `inlineCTEs`), and so may a derived table
  (`parseDerivedWith`, parenthesized-query WITH case); a derived table's
  WITH RECURSIVE stays a `SelectStmtWithCTE` in `TableRef.SubqueryStmt`,
  run by `executeNestedCTE` (its names hide enclosing CTEs, views and
  per-query result sets of the same names while it runs, and are not
  tables for `TablesReadBy`). `WITH RECURSIVE ... UPDATE|DELETE` keeps
  its CTEs on the statement (`UpdateStmt.With`, `DeleteStmt.With`; their
  tables are read-checked, `TablesReadBy`); `DB.materializeWith` (called
  from `resolveDMLOrderLimit`) runs each through `ExecuteCTEWithContext`
  and inlines its rows as a balanced UNION ALL of literals.
- **Updatable views** — INSERT/UPDATE/DELETE of a single-table view (or a
  chain of them) are rewritten onto the base table in `DB.execute`
  (`rewriteViewDML`, `pkg/engine/updatable_views.go`): view columns map to
  base columns, computed ones read as their expression and refuse writes
  (1348; no INSERT, 1471), and the view's WHERE is ANDed in; a view that
  takes no write is 1471 for INSERT, 1395 for DELETE of a join view, else
  1288 (`viewNotUpdatable`). TEMPTABLE
  views (`Catalog.ViewIsTemptable`, from the stored text) and views with
  outer joins/grouping/aggregates/DISTINCT/LIMIT are 1288; an UPDATE of a
  view over inner joins of base tables becomes the multi-table UPDATE of
  its joins (`joinViewUpdate`; one base table per statement, 1393); an
  INSERT into one becomes an INSERT into the base table its named columns
  belong to (`joinViewInsert`, sharing `mapJoinViewColumns`; 1394 without
  a column list, 1395 for REPLACE); INSERTs through views bind the view's
  name (`catalog.BindInsertView`) so a missing default is 1423;
  window functions, select-list subqueries and WHERE subqueries reading
  the written table refuse writes as in MySQL (`query.ViewWriteBlockers`,
  `query.SubqueryTablesIn`);
  `information_schema.VIEWS.IS_UPDATABLE` uses `viewUpdatableLocked`
  (a view reading no column is NO); WITH CHECK OPTION of a view
  `Catalog.QueryUpdatable` refuses is 1368 (`checkOptionTarget`). WITH
  CHECK OPTION (`Catalog.ViewHasCheckOption`, from the stored text) is
  checked before the write: INSERT rows by substituting their values and
  defaults into the composed WHERE, UPDATE by probing for a matched row
  that fails it after SET (`checkViewInsert`, `checkViewUpdate`; 1369;
  with IGNORE the INSERT drops such rows and the UPDATE ANDs the
  condition into its WHERE). The condition follows MySQL's modes through
  a chain of views (`viewCheckCondition`, `Catalog.ViewCheckOption`):
  CASCADED checks its WHERE and every view's below, LOCAL its own, a view
  without one only what a CASCADED view above asks; the error names the
  view written, and a literal its column refuses in a strict statement
  is left to the write's own error, which MySQL reports first
  (`refusedValue`), and so is an earlier row's refused value or
  duplicate key (`earlierRowFails`: MySQL checks each row just before
  writing it). A REPLACE through a view that would replace a row the
  view's WHERE hides is 3059 (`checkViewReplace`, after the check option),
  and the check reads values as their columns store them (`storedValues`).
  ON DUPLICATE KEY UPDATE through such a view checks the proposed row and,
  when it meets a key, the updated row (`rowKeyMatch`); a multi-table
  UPDATE may write a view over inner joins, whose tables are joined in its
  place (`spliceJoinViewTarget`).
  A multi-table UPDATE/DELETE writing a view (a SET or DELETE target)
  replaces that view by its base table named by the view's name or alias
  (`rewriteMultiTableViewUpdate`/`...Delete`, `view_multi_dml.go`): view
  columns become base columns or the view's expressions
  (`requalifiedViewTarget`) and its WHERE is ANDed in; views only read
  are left to the join. A view target's check option is checked over the
  joined rows after SET (`viewAfterCheck`, only each changed row's first
  match, `firstJoinedRowsFail`; an ORDER BY ... LIMIT UPDATE probes the
  rows its limit picks; IGNORE ANDs it into the WHERE). A view with an INSTEAD OF trigger for the statement's event
  keeps the trigger path (`Catalog.HasInsteadOfTrigger`).
- **View stars** — CREATE VIEW expands `*` and `t.*` of a plain SELECT
  over base tables when the view is created, in its query and stored text
  (`freezeViewStars`, `pkg/engine/view_star_freeze.go`; not for WITH,
  set operation or NATURAL/USING bodies), as MySQL does: columns added
  later are not the view's, duplicates are 1060. A statement reading a
  view whose definition no longer resolves fails with 1356
  (`invalidViewError`, from `nameMissingObject`), and CHECK TABLE of a
  view checks its definition (`viewIsValid`). SHOW CREATE VIEW and VIEWS.VIEW_DEFINITION print MySQL's canonical
  query text (`mysqlViewDefinitionLocked`, `catalog_view_definition.go`,
  on the generated-column writer with a `viewWriter` context: columns
  qualified by table (with the schema in VIEWS), items named, joins
  parenthesized, count(0), AND/OR chains flat, NOT EXISTS as `exists(...)
  is false`, ORDER BY n resolved, string introducers as written,
  `StringLiteral.Introducer`; a one-value `IN (v)` as `= v` and `NOT IN
  (v)` as `<> v`, as MySQL's parser rewrites them, in CHECKs and
  generated columns too; derived tables as `(select ...) `x``, set
  operations as `union [all]`, window functions in MySQL's upper-case
  OVER form with a frame always as BETWEEN, `viewWriter.windowText`) and
  the stored text for shapes it does not write (USING/NATURAL, RANGE
  INTERVAL frames, ...);
  a view with a column list is written from its query parsed again
  without it (`viewBodyBeforeColumnList`: MySQL keeps the items' own
  names), the list quoted (`viewColumnListSQL`) and the check option
  appended;
  ALGORITHM and SQL SECURITY are read back from the stored text
  (`viewAlgorithm`, `viewSecurity`, `catalog_view.go`). An inlined view's
  references by its table's name follow the alias the merge gives it
  (`requalifyExpr` in `tryViewSelect`).
- **WITH ROLLUP grand total** — the level without group columns groups
  by a constant (`rollupLevel`), so a select list without aggregates
  still gives one total row.
- **View cycles** — CREATE [OR REPLACE] VIEW refuses a definition that
  reads the view itself, directly or through other views
  (`DB.viewReadsItself`, `query.TablesReadBy` over view bodies); a cycle
  overflowed the Go stack at the first SELECT.
  A view over a missing table fails with 1146 (`DB.viewMissingTable`),
  and one whose join has an ambiguous name with 1052
  (`Catalog.CheckAmbiguousColumns`; `checkAmbiguousColumns` names the
  clause in the error, which the protocol words as MySQL does).
  Missing-table errors are named per statement kind by
  `DB.nameMissingObject` (execute and query paths): add new statement
  kinds there. One named through a schema qualifier is reworded by
  `DB.qualifiedMissingTable` (`qualified_missing_table.go`, deferred in
  `DB.Exec`/`DB.Query`): 1049 for a qualifier that names no database,
  else 1146 naming the qualifier.
- **Parenthesized queries** — `( query )` at the start of a statement, as
  a set operation's operand, as an INSERT source (`INSERT INTO t (a)
  (SELECT ...)`; a set operation after an INSERT source is wrapped by
  `wrapSetOpSource`) or as a derived table's body is parsed as
  `SELECT * FROM (query) AS __derived_n` (`parseParenthesizedQuery`,
  `parser_dml_select.go`), so its own ORDER BY/LIMIT stay with it; an
  ORDER BY/LIMIT after the closing parenthesis goes into the wrapper and
  `foldSetOp` moves it to the set operation, like an unparenthesized last
  operand's. `parseFromAndJoins` leaves `((SELECT` to the derived-table
  path (`derivedQueryAhead`).
- **Subqueries with set operations and ANY/ALL** — an expression
  subquery containing UNION/INTERSECT/EXCEPT is parsed as `SELECT * FROM
  (<set operation>)` (`parseSubquerySelect`), so every subquery stays a
  `*query.SelectStmt`. `x op ANY|SOME|ALL (SELECT ...)` is an `InExpr`
  with `Compare`/`All` set (`= ANY` is IN, `<> ALL` is NOT IN), evaluated
  by `EvalContext.EvalQuantifiedSubquery`; code that copies an `InExpr`
  must copy those fields. A LIMIT in such a subquery's own query
  expression (through the parser's `__derived_n` wrappers, not real
  derived tables) is 1235 when parsed (`queryExprHasLimit`), and
  `IN ((SELECT ...))` is an IN subquery. A scalar subquery of more than one column is
  1241 (`EvalSubquery`). `(a, b) IN (SELECT ...)` is an `InExpr` whose Expr is a
  `*query.RowExpr` (`EvalRowInSubquery`; a cached result of 32+ rows is
  keyed by its most distinct column, `rowInIndex`); `(a, b) op (SELECT x, y)`
  is the same InExpr with `Compare` set (quantified comparisons never hold
  a row), evaluated by `EvalRowSubqueryComparison` over the subquery's one
  row (NULL without one, 1242 with more); expression walkers must descend
  into RowExpr items (`query.MapRow`), or placeholders and outer
  references inside the row are missed. A view over a set operation is stored the same
  way (`parseCreateView`; its column list names the first branch's
  columns). Derived-table and CTE set operations apply their
  ORDER BY/LIMIT/OFFSET in `applySetOpOrderLimit` (`catalog_cte.go`);
  top-level ones go through `DB.executeUnion`. A set operation whose ORDER BY has an
  expression (not a result column name or position) is wrapped by the
  parser as SELECT * FROM (set operation) ORDER BY ... LIMIT ...
  (`orderSetOpByExpressions`).
- **Duplicate table names** — `uniqueTableNames` (`parseFromAndJoins`)
  refuses two tables/views with one alias (or name) in a FROM clause
  (MySQL's 1066; case-sensitive), and two derived tables of one alias; a
  derived table may share a table's alias: `expandSharedAliases`
  (`catalog_shared_alias.go`, after `expandJoinGroups`) renames it and
  points t.x at the table of that alias that has x (1052 when both do;
  t.* is both), and the engine types results through the same rewrite
  (`catalog.ExpandSharedAliases` in `declaredResultInfoWithOuter`). A derived table or CTE repeating a column name is 1060
  (`duplicateDerivedColumn`, `cteDuplicateColumn`; the parser's
  `__derived_n` wrappers exempt).
- **Identifier names** — names a statement defines are checked after it
  parses (`identifierNameError`, `pkg/query/identifier_names.go`: 1059
  past 64 characters, 3061 for SET user variables, 1280/1103 for index and
  dropped table names ending with a space, 1458 routine, 1102 database; a
  renamed column past 64 characters is 1166); table names keep the
  catalog's check (`validateTableName`). Aliases are not limited (MySQL
  accepts 256-character select aliases and long derived table aliases).
- **Table definition limits** — `Catalog.TableDefinitionLimitError`
  (`catalog_table_limits.go`, after CREATE TABLE with its cleanup and
  after ALTER TABLE in its implicit transaction; CREATE INDEX checks first,
  `NewIndexLimitError`): 1017 columns, 64 keys, 16 key parts, comment
  lengths (cut with a warning when lenient). Key length (1071) and row
  size (1118) are not checked: columns of other character sets are stored
  as utf8mb4, so their byte lengths are not known.
- **Join table limit** — a SELECT block, multi-table UPDATE or DELETE
  joining more than 61 tables is 1116 when parsed (`tooManyTablesError`,
  `pkg/query/join_table_limit.go`; a parenthesized join counts its
  tables, a view or derived table one, as MySQL merges them only when
  they fit); query blocks nest at most 64 deep (`Parser.selectDepth`,
  1473).
- **Parenthesized joins** — a group first in FROM is flattened by the
  parser (left-nested groups join in order). A group elsewhere
  (`JOIN (a JOIN b ON ...) ON ...`) is `TableRef.JoinGroup`; at the start
  of `selectLockedInternal`, `expandJoinGroups` turns it into a derived
  table whose columns are named `alias\x1fcolumn` and rewrites the
  statement's `alias.column` references (reflection walk), and an
  unqualified name only one grouped table has (and no table outside) is
  rewritten to its group column (`rewriteUnqualifiedGroupNames`, which
  does not enter subqueries). Groups may hold base
  tables, views, nested groups and derived tables whose columns are
  named or `SELECT *` of one table (`joinGroupTableColumns`), not derived
  set operations. NATURAL/USING joins in a chain with a group are
  rewritten to ON joins over MySQL's visible columns, and a bare * is
  expanded to them (`rewriteGroupNaturalJoins`, `chainVisible`). A `((SELECT` that opens such a group rather than a
  parenthesized query is told apart by what follows the derived table's
  `)` (`joinGroupOfDerived`).
- **Subqueries without FROM** read the outer row (`(SELECT id + 1)`;
  `outerUnqualifiedNames` accepts them). In a SELECT list, one whose single
  item has an aggregate of outer columns, `(SELECT MAX(id) + 1)`, is
  inlined (`inlineOuterAggregates`, `catalog_outer_aggregate.go`), so it
  aggregates the outer query as in MySQL; COUNT(*) reads no column and
  stays the subquery's own. UPDATE ... SET keeps it per row, as MySQL does.
- **Multi-level correlated subqueries** — one-level correlation (a subquery
  referencing the outer query's columns, qualified or — when no table of the
  subquery has the name and exactly one outer column does — unqualified, see
  `Catalog.outerUnqualifiedNames`) works, and a subquery nested further down
  may reference an outer table *qualified* (`l.amt > c.lim` two levels below
  `c`): `resolveOuterRefsInExpr` substitutes the outer row into nested
  `SubqueryExpr`/`ExistsExpr`/`IN (SELECT ...)` queries through
  `resolveOuterRefsInNestedQuery`, where a table the nested query declares
  shadows the outer one; unqualified names at any depth resolve in the
  nearest scope that has them (`outerUnqualifiedNames` scans the nested
  queries). Derived tables' queries are resolved too (`derivedQueriesOf`,
  `resolveOuterRefsInDerived`; MySQL 8.0.14's outer references): they skip
  the sources of the query whose FROM holds them unless LATERAL, and the
  SELECTs of a set operation in an expression subquery (parsed as SELECT *
  FROM (... UNION ...)) are reached the same way; `subqueryChanged` compares
  the FROM and JOIN sources, so such a subquery is not cached as
  uncorrelated. A qualifier that no scope of the statement has is 1054
  before anything runs (`checkUnknownQualifiers`, whole statements only:
  `selectLockedInternal` with canReleaseLock), since a qualified name is
  otherwise read by column name from a single source's row. An aggregate
  in a subquery whose arguments read only the statement's columns
  (`SELECT (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) FROM a`)
  aggregates the statement, as in MySQL (`markNestedOuterAggregates`,
  `catalog_outer_aggregate_nested.go`, at the start of
  `selectLockedInternal`): on a copy, it is marked
  `FunctionCall.OuterAggregate` and the queries down to it
  `SelectStmt.OuterAggregates`; `collectAggregatesFromExpr` lists marked
  aggregates of the subqueries an expression holds, and
  `replaceAggregatesInExpr`/`resolveAggregateInExpr` put the group's
  values into the subquery before it runs (`replaceOuterAggregates`,
  copying only what changes), so every grouped path computes them as its
  own. One in the statement's WHERE, ON or GROUP BY, or one of the
  subquery's own in its WHERE, is 1111 (a COUNT(*) there counts the
  statement, as MySQL moves it out); over no rows a select item that is
  such a subquery is NULL (`emptyGroupNullItem`). Not done: MySQL's 3029
  for one in ORDER BY of an otherwise ungrouped statement, window
  specifications holding one, and the DECIMAL scale of AVG of an outer
  INT column (20.0000 in MySQL, 20 here). Outer JSON columns are
  substituted as `CAST(v AS JSON)` (`outerValueExpr`), so they stay JSON.
- **Numeric column types are enforced on write** (`enforceColumnTypes`,
  `pkg/catalog/catalog_column_types.go`, called from every row validator):
  INTEGER values are coerced to int64 (fractions round half away from zero),
  BOOLEAN columns are MySQL's TINYINT(1) (TRUE stored as 1, range
  -128..127; index keys of booleans are `I:1`/`I:0` like the integers, so
  indexes built when BOOLEAN columns held Go bools need REINDEX; in
  string contexts, `ValueToStringKey`, a bool is "1"/"0", and text
  columns store TRUE as '1': a number written to a CHAR/VARCHAR/TEXT
  column is stored as its text, `columnStoresText`/`numberAsColumnText`,
  with single text primary keys keyed the same way, `textPrimaryKey`;
  rows written before keep their numbers; a DOUBLE-typed value
  (`query.ApproximateExpr`, whole ones read back as int64 too) into
  CHAR/VARCHAR(n), BINARY/VARBINARY(n) is MySQL's my_gcvt text in n characters (PI() expressions count, `doubleForText`),
  `doubleCharColumnText`, `catalog_double_text.go` (cut to n with 1265
  when lenient), and into TEXT/BLOB `doubleLOBText`: a FLOAT column's
  six digits (`gcvt` single), a DOUBLE column's my_gcvt in 24, any other
  value in 22 (String::set_real); a DECIMAL-typed value keeps
  its scale there, a quotient or AVG nine-digit words,
  `decimalTextColumn`/`query.StoredDecimalText`, and a temporal value
  written to a numeric column is its number, `temporalToNumberColumn`
  (which also writes an ENUM column's position and a SET column's bit
  mask into numeric and YEAR columns, `EnumOrdinal`, and a temporal expression's
  year into a YEAR column, `temporalToYearColumn`; a plain temporal
  column there is its number; a DATE-typed value into a TIME column is
  00:00:00 and a TIME-typed one into DATE/DATETIME today plus it,
  `temporalToTemporalColumn`; INSERT ... SELECT applies these to YEAR
  and temporal targets too and writes Decimal/uint64 values as numbers),
  rounded to the second first for an integer column,
  `roundTemporalToSecond`, as a fractional date-time stored in a DATE
  column is; a zero DECIMAL from - * / % MOD AVG is '0' there and in
  JSON, `zeroDecimalResult`),
  REAL values to float64, FLOAT ones (single precision: FLOAT,
  FLOAT(p<=24), FLOAT(M,D)) to float32 values with a range check, and
  (M,D) types rounded to D decimals (`declaredLimits.applyFloat`); FLOAT
  values are written with six significant digits (`query.MySQLFloatText`,
  the protocol's `floatTextScale`, `query.FloatColumnEvaluator` in string
  contexts) and arithmetic on (M,D) columns keeps D decimals
  (`fixedFloatArithmeticDecimals`) (a DOUBLE half written to an integer column
  rounds half to even, `doubleToIntegerColumn`, as CAST AS SIGNED does;
  a BIT or YEAR column truncates a DOUBLE, and a lenient out-of-range BIT value
  is all ones);
  non-numeric strings, NaN/Inf and values outside the
  int64 range are errors, like MySQL strict mode. Integer arithmetic on integer
  operands that overflows BIGINT fails (1690, `bigintOverflow`); a string
  operand that is not a number counts as its leading number
  (`arithmeticOperand`, date-shaped strings included: '2024-01-31' + 0
  is 2024; temporal columns reach arithmetic as their numbers first,
  `TemporalNumber`, exact Decimals past 15 digits, and numeric aggregates and MIN/MAX in arithmetic of
  them are rewritten to `col + 0` by `enumAggregatesAsNumbers`); DOUBLE
  operands overflow into floats. A uint64 past BIGINT (CAST(-1 AS
  UNSIGNED), literals 2^63..2^64-1) is computed and compared exactly
  (`unsignedArithmetic`, `compareUnsigned`; DIV and % too,
  `exactIntegerDiv`; a 1690 past 0..2^64-1 is worded with the operands as
  written, `unsignedValueOverflow`; -x of such a value is a DECIMAL for a
  constant and 1690 for a column's, `negateUnsigned`, MySQL's
  Item_func_neg; bit operators note 1292 for text read only in part,
  `noteBitTextTruncation`, and read a DECIMAL rounded and clamped to
  BIGINT, `bitIntegerOperand`); integer + - * with an UNSIGNED-typed operand (YEAR
  and BIT columns count as unsigned, as in MySQL) that
  goes negative is 1690 (bit operators, YEAR(d), MIN/MAX of an unsigned
  operand - also as an aggregate's substituted literal, through
  `NumberLiteral.Source`, which error texts write as the call - and
  `unsignedFunctions` such as CRC32 count as unsigned too; `query.UnsignedColumnEvaluator`,
  `unsignedResultError`; a DOUBLE operand, even a whole one like 1e3, makes
  it DOUBLE, `bigIntegerOperand`; ABS/FLOOR/CEIL/ROUND/TRUNCATE of such a
  value are exact, `unsignedMath`); BIGINT UNSIGNED columns
  hold such uint64 values (`unsignedBigintValue`), other integer columns
  int64. Text columns refuse bytes that are no UTF-8 (1366, `invalidUTF8`;
  non-strict writes keep the text before them). Numbers written to BINARY/VARBINARY/BLOB columns are stored
  as their text (`binaryStringColumn` in `enforceColumnTypes`'s default
  branch), uint64/bool/Decimal values into temporal columns are date
  numbers (`normalizeTemporalValue`), ENUM values are stored as their
  declared member (`enumDeclaredMember`) and fractional numbers name
  ENUM/SET members by their integer part. ZEROFILL implies UNSIGNED and is kept at the end of `SQLType`
  (" UNSIGNED ZEROFILL"): column types show the display width
  (`catalog.ZerofillWidth`, int(10) by default) and the MySQL protocol
  pads text results with zeros (`ColumnOrigin.Zerofill`,
  `formatZerofill`). The checks ENUM and UNSIGNED imply fail
  with 1265/1264 (`columnCheckError`, naming the row of a multi-row INSERT, `rowSuffix`), not as CHECK constraints,
  and only for written values: an UPDATE skips them for columns it leaves
  unchanged (`checkRowConstraintsFrom`; a non-strict write may store an
  ENUM's error value ''). A strict write's error is the first failing
  value in the statement's assignment order (`firstAssignmentError`,
  `catalog_assignment_order.go`: INSERT column list or table order,
  UPDATE SET order), these checks included. A DECIMAL
  value with more than 15 significant digits is a `query.Decimal`
  (canonical text, `pkg/query/decimal_value.go`): DECIMAL columns round
  writes exactly (`exactDecimalColumnValue`), rows store it as a JSON number
  padded to 18+ digits (`StorageText`; the decoder reads such numbers back
  as Decimals, `IsStoredDecimal`, since a float64's shortest form has at
  most 17; rows with a BLOB, the binary row format, too:
  `restoreBinaryRowNumber`), index keys are "D:" + text, and comparisons, + - * / %, SUM/AVG,
  ROUND/TRUNCATE/FLOOR/CEIL/ABS, unary minus and CAST AS DECIMAL with a
  Decimal operand are exact (`catalog_decimal_exact.go`); CAST AS
  DECIMAL(p,s) clamps to the type's largest value (p defaults to 10;
  1264 through `noteConversion`, naming `CastExpr.ItemName`). Decimal has no
  String method: fmt.Stringer values are read as text. Code switching on
  value types must handle Decimal (a DOUBLE column takes its float).
  A DECIMAL division (`/` of integers or DECIMAL-typed operands) is
  MySQL's do_div_mod quotient: nine-digit words, truncated
  (`decimalQuotient`, `pkg/query/decimal_quotient.go`, from
  `BinaryExpr.Evaluate`; `internalDecimalFrac` is the value's fraction
  digits, which exceed the shown scale after a division), and
  ROUND/TRUNCATE of a DECIMAL cap their digits at its scale
  (`capDecimalRoundDigits`); ROUND of a BIGINT is exact and 1690 when
  it leaves BIGINT (`roundInteger`, `roundIntegerOverflow`).
  Other DECIMAL values are stored as REAL; `+ - *`, SUM
  and AVG make it exact where float64 can hold the result by rounding to
  the operands' decimals (`decimalPlaces`, `decimalResult`; `%`/MOD by `decimalModulo`,
  `sumAccumulator.scale`/`average`, `catalog_decimal_round.go`; an AVG
  path must use `sumAccumulator.average` (integers: `query.DecimalAverage` at scale 0,
  nine digits truncated; the byte-level fast path adds INTEGER columns'
  values as int64), which divides exactly when the
  quotient passes a double's 15 digits; a sum switches to exact
  accumulation once it nears 2^49 units of its last decimal,
  `floatSumLosesDigits`, and + - * of DECIMAL operands whose result's
  digits at the scale a float64 cannot carry are exact Decimals,
  `decimalArithmeticExact`, which returns the float nearest the exact
  result up to 15 significant digits, keeps the operands' own decimals
  (a quotient's) and keeps products past scale 30 truncated at 36
  decimals, as decimal_mul's words do (shown rounded at 30), and drops
  whole low fraction words of the operands when they need more than nine
  words, integer words by digits and fraction words by declared scale,
  `internalDecimalFrac`, a product's capped at 31 (`mulBoundedOperands`); AVG of a DECIMAL is
  `query.DecimalAverage`, do_div_mod's digits for the argument's declared
  scale, `sumAccumulator.declScale` from `aggregateArgScale` on every
  AVG path; window accumulators also round each value to it first,
  `sumAccumulator.roundArg`, as MySQL's window field stores it (not a
  constant argument, `constantArgument`), and return a SUM at that scale,
  `roundResult`; TRUNCATE of a DECIMAL float is exact, `truncateDecimalFloat`,
  a DOUBLE keeps math.Trunc as MySQL does; a Decimal quotient goes
  through `decimalQuotient` too; a DECIMAL float is read as its shortest
  text, never printed at a scale, `query.FloatAtScale`; a lenient
  out-of-range write stores `declaredLimits.decimalLimit`, a Decimal past
  15 digits). Values with more than 15
  decimals count as DOUBLEs and are not rounded, nor are SUM/AVG of a
  DOUBLE argument (`sumAccumulator.approx`, set from
  `query.ApproximateExpr` by every SUM/AVG path: `withMinMaxFold`,
  `approxAggregateArg`, `windowArgApprox`, the fast path).
  Transcendental functions (SIN ... POW, `catalog_trig_precise.go`) are
  computed in double-double arithmetic (huge trig arguments reduced by pi/2
  with big floats, `reduceHugeTrigArg`) and rounded once (Go's math
  package is off by an ulp where glibc is not; LOG10 is glibc's fdlibm
  formula, `preciseLog10`); a NaN POW result is 1690.
  ROUND of an approximate expression (exponent literal, FLOAT/DOUBLE/REAL
  column, DOUBLE functions, ABS/CEIL/ROUND/SUM/AVG/MIN/MAX of one, a string
  literal in arithmetic; `query.approximateExpr`) rounds half to even, and
  JSON embeds such a whole value as `2.0` (`JSONArgument`). Arithmetic
  with a string operand returns a DOUBLE (`BinaryExpr.Evaluate`), and
  so does arithmetic with a character, binary, ENUM or SET column
  (`query.CharacterColumnEvaluator`, `EvalContext.IsCharacterColumn`, in
  `approximateExpr`).
  + - * with such an operand skip that rounding (`approximateArithmetic`):
  0.1e0 + 0.2e0 is 0.30000000000000004 as in MySQL. CAST of a string AS
  SIGNED/UNSIGNED reads its leading integer (`leadingInteger`, 1292 for
  the rest; 1105 for a negative one to UNSIGNED or one past BIGINT to
  SIGNED, 1292 past 64 bits, `noteIntegerCastText`; ADDTIME/SUBTIME of a
  literal stay text there, `untypedAddTime`); integers, exact DECIMALs and integer strings past BIGINT
  convert without a float64 and clamp as MySQL does
  (`CastExpr.Apply`, `exactDecimalToInteger`, `bigIntegerText`), and
  integer division, AVG, BIT_* aggregates, TRUNCATE and FORMAT stay exact
  past 2^53 (`bigIntegerQuotient`, `sumAccumulator.average`,
  `mysqlFormatExact`); EXP/POW overflow is 1690 (`doubleRangeError`; COT(0)
  too), its message naming the call as written (`FunctionCall.Evaluate`).
  A DOUBLE read as an integer past BIGINT (bit operators, CAST AS
  SIGNED/UNSIGNED, integer parameters, CHAR, INTERVAL amounts but SECOND)
  goes through `doubleBigintOverflow`: a computed DOUBLE is 1690 naming
  the expression, a DOUBLE column (or a grouped MIN/MAX, read from its
  temporary table) saturates with 1292, a literal quietly, and a FLOAT
  column or a scalar subquery is BIGINT's least value, as MySQL's
  unchecked conversion gives on x86. Interval arithmetic adds whole days
  plus the rest (`applyInterval`, `addTimeUnits`): a time.Duration
  overflows past 292 years; out of range is NULL with 1441. Days count
  MySQL's day numbers near year 0 (`addIntervalDays`: year 0 has 365
  days, day numbers up to 365 are 0000-00-00 with the time kept).
  1690 messages name the expression (`errorExprText`,
  `mysql_error_expr_text.go`; + - * / errors are rewritten from the
  values by `namedRangeError`); columns are qualified `db`.`t`.`c` by
  the catalog's `EvalContext.ErrorColumnText` when the reference is
  qualified or the row is joined (`sourceTbl`), bare otherwise
  (single-table rows carry no table name: the statement binds its table,
  `bindErrorTable`, and a row evaluated over that table's own column
  slice is named by it, `tableOwningColumns`).
  Text read as a double goes through `query.ParseDouble`: past the range
  it is +-DBL_MAX ('1e400' + 0), below it 0, as MySQL reads it
  (strconv's range error made such strings non-numeric).
  CAST AS DECIMAL(p,s) with p > 18 yields a Decimal, a derived/CTE column
  of one carries `decimalMarker`, and integer + - * with a DECIMAL-typed
  operand that overflows BIGINT is computed exactly
  (`decimalIntegerOverflow`), as is DECIMAL + - * with an operand or result
  past 2^53 (`decimalArithmeticExact`, at MySQL's result scale; % and
  MOD too). TRUE/FALSE and predicate results are int64 1/0 in arithmetic
  (`numericOperand`). A subquery may start with WITH
  (`parseSubquerySelect` reuses `parseDerivedWith`).
  CONCAT/CONCAT_WS, the other string functions in
  `decimalTextFunctions`, LIKE, CAST AS CHAR and GROUP_CONCAT read a BIT(n)
  column as its big-endian bytes (`query.StringContextText`,
  `query.BitColumnEvaluator`) and write DECIMAL operands
  with their scale (`query.DecimalText`; the scale comes from the expression:
  DECIMAL columns via `query.DecimalColumnEvaluator`, decimal literals,
  and MySQL's + - * / scale rules; the text is cut at 30 digits, `maxDecimalScale`, while arithmetic keeps the wider value). Columns with
  a recorded declared type also get its size (`declaredLimits`):
  CHAR/VARCHAR(n) characters (CHAR values lose their trailing spaces on
  write, `declaredLimits.isChar`: MySQL strips them when reading CHAR),
  TEXT/BLOB types' and VARBINARY(n)'s bytes (`declaredLimits.maxBytes`,
  `textTypeBytes`; non-strict writes cut text at a character boundary),
  TINYINT/SMALLINT/MEDIUMINT ranges, BIT(n)'s n bits (1406,
  `declaredLimits.isBit`; a binary string is its big-endian bytes,
  `bitBytesValue`, and in MySQL sessions so is any text, '7' too ('' is 0), too
  long text all ones outside strict mode; an ENUM/SET column copied in
  is its position/bit mask, `statementValueForColumn`; a DECIMAL-typed
  value rounds half away from zero and a negative one is 1264, 0 when
  lenient, `decimalBitValue`, `catalog_bit_decimal_write.go`; BIT(64) is
  `isBit` without a range, `bitWidth`, its values unsigned,
  `bitColumnValue`), BINARY(n) padding with 0x00 bytes
  (`declaredLimits.binaryLen`, `padBinary`), and
  DECIMAL(p,s) rounding and integer digits. DATE/DATETIME/TIMESTAMP values are
  read in MySQL's input forms (text of digits by str_to_datetime's
  part widths, `temporalFromDigitText`: '12121' is 2012-12-01 and '121'
  no date, where the number 121 is 2000-01-21) and stored canonically, impossible ones
  refused with 1292 (`normalizeTemporalValue`,
  `catalog_temporal_write.go`, through `declaredLimits.temporal`; zero
  dates are accepted and date functions read their parts,
  `catalog_zero_date.go`; `normalizeDatetimeText` rounds fractions to the
  precision, and `zeroPartsDatetimeText` those of zero dates and dates
  with a zero month or day, which become the zero date-time when the
  rounding carries into the second, as do the non-strict zero values
  `declaredLimits.lenient` writes; a TIMESTAMP takes the zero date only
  with a zero time; YEAR maps two-digit years, `yearColumnValue`, and a constant
  compared with a YEAR column too, `yearComparand`/`yearOfConstant`, also
  in index lookups; the zero year is '0000' in string contexts,
  `query.YearColumnEvaluator`);
  TIME(fsp) columns store `[-]HH:MM:SS[.frac]` (`normalizeTimeColumnValue`,
  `declaredLimits.isTime`; non-strict writes clip numbers past the range
  to 838:59:59 with 1264, `timeNumberPastRange`; a date-time number
  stores its time part, `datetimeNumberTime`; `compareValues` orders TIME texts past 99 hours
  or negative as durations, `compareLongTimes`, and TIME columns get no
  text index ranges or ordered index walks, `timeColumn`), and a string or number compared with one is
  converted to that form (`timeComparand` in `TemporalComparand`, IN lists
  and `datetimeSearchValue`; only once a table has a TIME column,
  `Catalog.timeColumns`), a constant rounded to the column's digits as
  MySQL converts it (a date, '2024-01-01', is no TIME constant: the
  comparison is text, `dateOnlyText`, while a BETWEEN bound reads its
  leading number through `query.TemporalBoundEvaluator`,
  `EvalContext.TemporalBoundOf`; an IN list only when its items are constants of one
  kind, no NULL; another column's value keeps its digits:
  `query.TemporalOperandEvaluator`, `TemporalComparandOf`'s constant
  flag); TIME texts of different digits compare and join equal
  (`padTimeFractions`, `canonicalJoinString`), except in comparisons
  MySQL makes between strings: a TIME expression or column against
  text that is no constant, or two untyped time-shaped strings
  (`untypedTimeTexts`, `timeAgainstText`; only a TIME column converts a
  constant); a non-canonical date string ('2001-2-5',
  '20010205') compared with a DATE/DATETIME/TIMESTAMP column is converted
  to its canonical text (`canonicalTemporalText`, `looseTemporalText`, in
  `TemporalComparand` and `datetimeSearchValue`; digit text by part
  widths, leading spaces skipped, a delimited date with junk read up to
  it; in MySQL sessions a SELECT comparing such a column with a string
  literal of no date is 1525, `checkTemporalConstantComparisons`,
  `catalog_temporal_constant_compare.go`, `WrongTemporalValueError`;
  DATE/DATETIME expressions too, CAST AS DATE, CURDATE(), NOW(), DATE(),
  a column plus an INTERVAL (`temporalExprColumn`), without FROM and
  inside IF/COALESCE, a one-value IN and NULLIF counting as =; such an expression
  BETWEEN a text bound of no date reads the bound as the zero date,
  `query.StaticTemporalEvaluator`; queries bind `BindSequentialUpdateSet` too; UPDATE/DELETE/INSERT ...
  SELECT check through `CheckDataChangeTemporalConstants` from
  `DB.execute`: 1292 when strict, IN items and BETWEEN bounds too, else
  1525); a canonical one with another
  number of fractional digits is padded or trimmed of zeros to the
  column's fsp (`alignFraction`; other digits kept, MySQL compares at
  full precision); a string
  date compares equal to the midnight date-time (`padDateAgainstDatetime`
  in `compareValues`; two strings neither of which is temporal compare
  as strings, `untypedDateTexts`), date-times of different fractional digits compare
  padded (`padDatetimeFractions`), and index lookups and range bounds on such columns
  normalize their value (`datetimeSearchValue`; a number is read as
  the date it names, 0 as the zero date, in the column's digits,
  `temporalFromNumber`/`withColumnFraction`; a number with a fraction,
  an exact DECIMAL too, is the column's value rounded to its digits,
  `fractionalTemporalNumber`, as MySQL converts number constants to the
  column's type, as comparisons do through
  `query.TemporalComparisonEvaluator`, while a temporal expression -
  CAST AS DATE, CURDATE() - compares with a number as its number,
  `temporalExprComparand`; a string compared with a CAST AS DATE is read
  as a DATETIME once either side is a constant or the string is a
  DATETIME column's, else as a DATE, `query.castDateAsDatetime`; so is
  one compared with a function, date arithmetic or scalar/IN subquery
  MySQL types DATE/DATETIME, `query.temporalComparisonKind` through
  `StaticTemporalType`, subqueries by `subqueryTemporalType`), hash-join keys too
  (`canonicalJoinString`, fractions without trailing zeros, scanned
  `StringBox` text included; a text column joined with a number column is
  keyed and confirmed by its leading number, `numberAgainstText`, as `=`
  compares them, and one joined with a DATE/DATETIME column by its date
  reading, `textJoinedWithDate`, `textDateOperand`: a DATE reads another
  column's text by its date only). INT and INTEGER are 64-bit
  (INTEGER is the engine's int64 type, as in SQLite; do not give it a
  32-bit range). information_schema nevertheless reports declared INTEGER
  as `int`, MySQL's meaning, which ORMs (Prisma) compare against.
- **Column definitions MySQL refuses** are refused at CREATE/ALTER TABLE
  by `validateDeclaredType` (`catalog_type_validation.go`; ENUM/SET
  members by `validateListMembers`: 255 characters, 64 SET members, no
  comma, duplicates under the column's, table's or default collation,
  `validateDeclaredTypeIn`; a non-strict CREATE TABLE converts an
  over-long VARCHAR/VARBINARY to MEDIUM/LONG TEXT/BLOB, `lenientLOBType`,
  note 1246, not ALTER, whose table charset is unknown; lengths by
  character set, `varcharLimit`, with the table's collation as written
  at CREATE and `unknownTableCollation` for ALTER, since tables store
  latin1 as utf8mb4; precisions, widths, duplicate ENUM/SET members) and
  by the parser (a second primary key, `errMultiplePrimaryKey`, 1068);
  a primary key column declared NULL (`query.ColumnDef.ExplicitNull`) is
  1171 in CREATE TABLE and ALTER ADD/MODIFY/CHANGE
  (`createTableNullKeyError`, `alterTableNullKeyError`,
  `pkg/engine/primary_key_null.go`).
- **Column-level UNIQUE is an index** — an unnamed column UNIQUE becomes
  a unique index named after the column (`DB.indexUniqueColumns`,
  `pkg/engine/unique_column_index.go`, from CREATE TABLE, ADD COLUMN,
  MODIFY/CHANGE and on open for older databases; primary key columns
  too, as MySQL keeps such a key) and
  `ColumnDef.Unique` is cleared (`Catalog.ClearColumnUnique`), so the
  index is the constraint and DROP INDEX removes it, as in MySQL. A
  column still flagged (index creation failed on duplicate rows) is
  checked by a full table read on every write and COMMIT
  (`checkUniqueConstraintsSnapshot`, `snapshotUniqueChecksForCommit`);
  `Catalog.UniqueColumnsWithoutIndex` lists them. A transaction's unique
  index checks read the net pending effect per key from the pending
  index overlay (`pendingIndexKeyState`), not a scan of its writes; an
  UPDATE may take a value whose committed holder the transaction already
  changed or deleted (`checkConstraintsForUpdate`).
- **Invisible columns and functional indexes** — `ColumnDef.Invisible`
  (INVISIBLE) and `ColumnDef.Hidden` (functional key parts) are honored by
  `catalog_invisible.go` once a table has one (`Catalog.invisibleColumns`):
  `expandInvisibleStars` (start of `selectLockedInternal`) replaces `*` by
  the visible columns (not with USING/NATURAL joins), and
  `insertWithVisibleColumns` gives a column-less INSERT the visible columns;
  engine result typing skips them too (`DeclaredColumnTypes`' invisible
  flags). A functional key part parses to the index column "(expr text)"
  (`query.IsFunctionalKeyPart`); `bindFunctionalKeyParts`
  (`pkg/engine/functional_index.go`, from `createUserIndex` and the CREATE
  TABLE index loops) adds a hidden generated column `__fidx_<index>_<k>`
  of storage class `ANY` (values kept as computed) and indexes it;
  `functionalIndexWhere` maps a WHERE repeating the expression to it for
  index selection (`useIndexForQueryWithArgs`, `TableAccess`). Hidden
  columns are skipped by information_schema COLUMNS, SHOW CREATE TABLE
  (`keyPartsSQL` prints the expression), `TableSchema`; DROP INDEX drops
  them (`dropFunctionalColumns`). ON DUPLICATE KEY UPDATE matches a
  functional unique key by its expression over the inserted values
  (`upsertFunctionalKeyValue`, `catalog.SubstituteIdentifiers`).
- **Generated columns** — `AS (expr) [VIRTUAL | STORED]` columns are all
  stored. `ColumnDef.Generated` keeps the expression as SQL text
  (`generatedColumnSQL` checks it parses back), and
  `Catalog.computeGeneratedColumns` (`catalog_generated.go`) fills them
  in every row validator and in joined UPDATE and FK action rows; a new
  write path must call it before NOT NULL/type checks. Values given for
  them are refused (`buildInsertRow`, `checkSetGeneratedColumns`).
  `DB.TableStoredColumns` lists the other columns (used by the CLI dump).
  ALTER TABLE ADD COLUMN of a generated column computes it for the existing
  rows in the ADD COLUMN backfill.
  A generated column reads only ordinary columns and generated columns
  defined before it (3107, `generatedColumnOrderError`, at CREATE, ADD,
  MODIFY and `MoveColumn`).
  A column a generated column reads cannot be dropped or renamed (3108,
  `ensureColumnNotUsedByGenerated`), nor renamed while a declared CHECK
  reads it (3959, `ensureColumnNotRenamedUnderCheck`; type-implied checks
  follow the rename, `renameCheckColumnReferences`). MODIFY of a generated column recomputes it
  from its new expression (`AlterTableModifyColumn`), and MODIFY of a
  column the generated columns read recomputes them
  (`generatedDependents`); a kind change is 3106,
  as is MODIFY of a VIRTUAL column to or from an ordinary one, while a
  STORED one may become ordinary (values kept) and an ordinary column
  STORED (computed). A generated column takes no DEFAULT (1221,
  `errGeneratedColumnDefault`), and a VIRTUAL one no primary key part
  (3106, `virtualPrimaryKeyColumn`); a generated INTEGER key never takes
  an embedded row id (`rowidPrimaryKey`).
- **Statement timeouts** — MySQL protocol statements have no deadline
  (`queryContext` is cancellable only: KILL QUERY, a closed connection;
  a read-only statement whose client closes the connection is cancelled
  by `watchClientClose`, `mysql_client_close.go`: from 100 ms on a timer
  peeks at the socket, `MSG_PEEK`, through `rawConn`'s layers; writes run
  to their end, as in MySQL),
  and the server's `ConnectionPool.QueryTimeout` is negative (none)
  unless `-query-timeout` sets one (`serverEngineOptions`); the embedded
  engine applies its 60 s default only to calls without a deadline
  (`runStatement`). max_execution_time bounds SELECTs (`DB.Query`).
- **Query cancellation** — the engine binds each SELECT's context to the
  executing goroutine (`Catalog.BindQueryContext`, `catalog_query_cancel.go`);
  table scans and both join implementations (`executeJoinPass`,
  `executeJoinChainForGroupBy`) poll it, and the engine never returns a
  canceled query's partial result as success. Framed window aggregates
  (O(rows x frame), `evalWindowAggFrame`) poll too; sorting and grouping
  (O(n log n) / O(n)) do not. Joined rows are held in memory, so each join
  step counts the rows it materializes (`cancelCheck.addRow`) and fails
  with `catalog.ErrQueryTooLarge` past `ConnectionPool.MaxIntermediateRows`
  (default 10,000,000, about 2 GB; negative = unlimited). There is no
  byte-based per-query memory budget.
- **Row size limit (16 MiB per WAL record)** — a row's WAL record (table
  name, key and encoded row) may be up to `storage.WALMaxRecordDataSize`
  (16 MiB, less the AEAD overhead when encrypted). Records past 64 KiB use
  the flagged long-length header (`walLongRecordFlag`, `pkg/storage/wal.go`).
- **Transaction size limit** — a transaction's buffered writes live in memory
  until they pass `pendingSpillBytes` (64 MiB; `COBALTDB_SPILL_BYTES`,
  `catalog.SetPendingSpillBytes`), then spill into private paged trees
  (`catalog_pending_spill.go`: `btree.NewPrivateBTree`, in a scratch
  file next to a disk database's file, `storage.ScratchFile` with its own
  pool, `Catalog.SetScratchPrefix` from `DB.setScratchPrefix`, which also
  removes files a crash left; in-memory databases use their pool,
  registered and freed by `btree.DiscardTree`; never seen by replication; a log by
  position with each key's previous position, an index by tree and key,
  and an index overlay; positions stay global, so marks, savepoints and
  `truncatePending` reach into them, `truncateSpill`; a Bloom filter of
  the index's keys, `spillFilter`, one part per spill with its key
  range, answers lookups of keys never spilled without a descent; a spill
  writes its log and index `spillPutChunk` writes at a time,
  `TestSpillChunksMatchUnspilled`); COMMIT of a spilled
  transaction is `commitSpilled` (every commit lock, the batch path's
  validation, writes applied per tree in key order in chunks of
  `spilledApplyChunk`). Test spilling with `COBALTDB_SPILL_BYTES=1`, which
  spills at every write. `ConnectionPool.MaxTransactionWriteBytes`
  (default 512 MiB, negative = unlimited) caps the writes held in memory
  (`memPendingBytes`), and a write past the cap fails with
  `catalog.ErrTransactionTooLarge` (`appendPendingWriteTs`); only a
  transaction that cannot spill (`spillOff`) reaches it. INSERT
  encodes buffered rows into 64 KiB arena blocks
  (`catalogTxnState.encodeRowInArena`): a full block is replaced, never
  copied and grown, since buffered rows keep slices of it (growing it by
  copy held O(n^2) bytes; `TestTransactionInsertMemoryIsLinear`).
  The transaction manager reads a catalog transaction's writes at COMMIT
  from its pending writes (`txn.WriteSource`, `Transaction.SetWriteSource`
  before `CommitDeferred`; `catalogTxnState.WriteCount`/`EachWrite`)
  instead of a WriteSet copy, so arena bytes must never be rewritten
  while a transaction holds them, and a truncated pending write is never
  logged (no WriteSet to resync after a failed statement or savepoint). AUTO_INCREMENT changes record no undo
  entry (never given back); undo entries are 712 bytes, so avoid one per
  row or statement on hot paths. Row locks make their wake-up channel on
  the first wait (`rowLock.done`), and `putTxnState` drops slices and maps
  past `maxReusedTxnEntries` instead of pooling them
  (`TestLargeTransactionMemoryPerRow`). A commit of `walStreamMinWrites`
  or more writes publishes no versions into the manager's version shards
  unless another transaction is active (`othersActive`; the catalog's
  value validation covers a reader that begins meanwhile), and
  `pruneVersions` remakes a shard's map once it holds under a quarter of
  its peak. `pendingWriteMap` holds, per tree,
  each key's position among the buffered writes (`pendingTreeWrites`,
  `catalog_pending_writes.go`; read it with get/has/all). The writes
  themselves are read and changed only through `pendingLen`, `pendingAt`,
  `pendingFrom`, `appendPending`, `truncatePending` and `clearPending`
  (the slice `pendingMem` is private to that file), and entries are
  never rewritten in place. `readValues` holds a signature
  of each value read (`readSig`, `sigOf`: 64-bit maphash, length,
  presence; `catalog_read_sig.go`), compared with `readSig.same` by
  COMMIT and `lockRowForWrite`, and the manager version read with it
  (`readSig.ver`; COMMIT checks the values with `validateReadValues`,
    in key order through GetMany past 1,024 reads), which the manager validates at COMMIT through
  `txn.ReadSource` (`ReadCount`/`EachRead`, `SetReadSource`) instead of
  its own ReadSet. An INSERT that finds its key
  absent and unknown to the transaction sets `PendingWrite.readAbsent`
  (`absentReadOnWrite`) instead of recording a read, and a buffered
  UPDATE or DELETE gives the row it read to the row's write
  (`PendingWrite.read`/`hasRead`, `readOnWrite`; entries carry it from
  the scan, a skipped row records the read as before, and the ordered
  SET path records reads) unless the transaction read the key before, so
  the read spills with the write; COMMIT checks both
  (`validateWriteReads`, every write in position order, row reads a
  batch at a time in key order, next to the readValues validation), and
  `lockRowForWrite` treats them as the statement's own read. Such reads
  carry no manager version (not in `EachRead`): the value check covers
  them (`TestUpdateDeleteReadsRideOnWrites`).
- **Transaction handles and goroutines** — catalog transaction state is keyed
  by goroutine; every `Tx` method rebinds it to the calling goroutine
  (`Catalog.BindTransactionToCurrentGoroutine`), so a `Tx` may be handed
  between goroutines (not used concurrently). A read-only `Tx` refuses
  mutating statements when issued.
- **Streamed INSERT ... SELECT** — `insertBufferedLocked`'s row loop is
  a closure (`runRows`, called per batch); when the query reads no table
  the INSERT writes (`ReadTables`, views expanded) and the target has no
  triggers or RETURNING (`insertSelectStreams`), `streamInsertSelect`
  binds a row sink to the query and inserts each batch as it is read
  (`insertSelectRows.base` numbers the rows); a query the sink does not
  serve returns its rows, inserted at the end. `SetInsertSelectStreaming`
  turns it off (`TestInsertSelectStreamingMatchesFullRead`).
- **Chunked UPDATE** — a buffered single-table UPDATE hands its entries to
  `bufferUpdateEntries` every `updateChunkRows` (4096) matched rows while
  it scans (`scanUpdateEntries`' flush) when `updateStreams` allows it
  (`catalog_update_stream.go`: no triggers, RETURNING, ORDER BY,
  partitions, subqueries, stored functions or RLS; no changed column -
  SET, generated, ON UPDATE - in a primary, unique or foreign key, as
  their checks read the statement's other rows). The scan then reads the
  transaction's pending keys as they were before its chunks
  (`pendingBefore`), and a failure truncates the chunks written.
  `SetUpdateStreaming` turns it off (`TestChunkedUpdateMatchesCollectedUpdate`).
  DELETE does the same (`deleteStreams`, `catalog_delete_stream.go`:
  no DELETE triggers, RETURNING, ORDER BY, partitions, subqueries,
  stored functions or RLS, and no foreign key referencing the table;
  `SetDeleteStreaming`, `TestChunkedDeleteMatchesCollectedDelete`).
- **Streamed results** — the MySQL text protocol passes a RowStreamer
  (`engine.WithRowStreamer`, `textRowStreamer`/`textResultWriter` in
  `pkg/protocol/mysql.go`); `DB.query` claims it once for the top-level
  SELECT (`claimRowStreamer`, `pkg/engine/row_stream.go`): a probe read
  collects up to `streamFirstRows` (4096) rows through a catalog sink
  (`catalog.BindRowSink`, `catalog_row_stream.go`, matched to the
  statement before `selectLockedInternal`'s rewrites, used only by the
  outermost call's plain scan (or a nested statement the catalog binds
  a sink for itself, scanned with the lock held: a derived UNION's
  right side, `unionDistinct`, `catalog_union_stream.go`, which keeps a
  hashed row set, `rowDedupe`, and holds right rows only until each
  text/number column's right kind is known; `SetUnionStreaming`,
  `TestDerivedUnionStreamsRightSide`): no ORDER BY/windows/hidden
  columns/subqueries/RLS, DISTINCT only when the scan applies it,
  OFFSET/LIMIT applied by `rowStream`; with ORDER BY, no DISTINCT and a
  page past `maxStreamTopNRows`, the rows go through `sortedScan`,
  `catalog_order_spill.go`: up to `sortSpillBytes` (32 MiB,
  `COBALTDB_SORT_SPILL_BYTES`) held, sorted by `rowOrder` with ties by
  scan position, written as runs to a scratch file and merged (ties by
  run), a value type its codec lacks keeping the sort in memory; the
  probe binds `BindRowSinkProbe`, which stops such a sort past
  `streamFirstRows`; `TestStreamedOrderBySortsExternally`); past them
  it reruns on a read snapshot and streams (`streamSink`). Rows reach the
  client while the statement runs, so the scan must not hold c.mu (one
  with subqueries scans holding it: a client sink takes its rows through
  a `rowSpool` replayed by Select, `lockedScanSink`,
  `catalog_subquery_stream.go`; `SetSubqueryStreaming`,
  `TestSubqueryResultsStream`), and a
  statement that already sent rows is never rerun. A top-level UNION
  [ALL] chain (no ORDER BY below; at the top only with a LIMIT, whose
  LIMIT + OFFSET rows, up to `maxUnionTopNRows`, a heap keeps and sends
  sorted at the end, `unionTopN`, `union_topn.go`, sharing
  `unionOrder` with `applyUnionOrderBy`), or an INTERSECT/EXCEPT
  [ALL] of such chains at the top, streams the same way (`executeUnionStreamed`, `union_stream.go`):
  branch probes, then every branch on one snapshot, each row converted
  by its path's nodes (`unionBranch.convert`: `setOpConv` text
  conversions and `widenSetOpDates`; a branch under a UNION (distinct)
  passes the topmost one's key set, `catalog.RowKeySet` over
  `keyDedupe` with `normalizeRowKey` of the folded row, after that node's
  conversions and before its widening, where `unionOf` de-duplicates),
  only when every node's sides are typed by declared
  types (`unionStreamMeta`); small ones are combined from the probes
  (`unionOf`, which `executeUnionOnce` shares; `SetUnionAllStreaming`,
  `TestUnionAllStreamsLargeResults`). At a top INTERSECT/EXCEPT
  (`setOpStream`) `convert` stops after that node's conversions: the
  right side's branches run first and leave a `RowKeySet` with a count
  per key (`Index`/`Find`), and the left rows are looked up as read and
  sent, or for the ALL forms held once per distinct row
  (`catalog.RowHold`) and sent at the end in MySQL's order
  (`TestTopLevelSetOpsStream`). Joins stream too
  (`streamJoin`, `catalog_join_stream.go`: no ORDER BY, DISTINCT,
  aggregates, windows or RLS; each `eachJoinedBatch` batch projected):
  a client sink (`BindClientRowSink`, the engine's) gets the rows through
  a scratch-file spool replayed by `Catalog.Select` after the read lock
  is released (`replayRowSpool`), a probe or a nested catalog sink
  directly, and another top-level sink (INSERT ... SELECT's) not at all;
  a join without WHERE or LIMIT skips the probe (`joinExport`)
  (`TestJoinResultsStream`, `TestJoinStreamSendsWithoutCatalogLock`).
  Windows stream too (`windowStream`,
  `catalog_window_stream.go`: ROW_NUMBER/RANK/DENSE_RANK and frame-less
  COUNT/SUM/AVG/MIN/MAX over one window whose keys and arguments are
  columns or deterministic expressions naming no window result,
  `streamableWindowExpr`; no DISTINCT or RLS): each row is
  extended with its window keys (folded as `evaluateWindowFunctions`
  folds them, plus the partition's `rowKeyForDedup` key, compared
  bytewise, `rowOrder.keyStrings`) and its aggregates' arguments, sorted
  by `sortedScan` (`newWindowSortedScan`; an ORDER BY sorts the windowed
  rows again in a second `sortedScan`, hidden ORDER BY columns dropped
  there, `windowOrdered` in `scanTableRows`); `windowStream.push` counts
  the ranks and holds each peer group (the partition without ORDER BY)
  until it ends, in a scratch-file `rowSpool` past `sortSpillBytes`
  (`WindowGroupSpillCount`), giving its rows the aggregates' values as
  `evalWindowAggFunc` computes them. LAG/LEAD (offset an integer literal
  up to `maxWindowStreamShift`, any frame) and frame-less
  FIRST_VALUE/LAST_VALUE/NTH_VALUE (literal row number) stream too: the
  row also carries each one's argument and LAG/LEAD's default, evaluated
  on the row itself (`windowStreamShift.at`); FIRST_VALUE and LAG
  (a ring of n+1 values) are set in `push`, LAST_VALUE and NTH_VALUE
  ride the peer group hold as aggregates, and LEAD rows wait in
  `windowStream.leadQ` (`emit`, n rows) for the row n ahead, taking the
  default when their partition ends (`drainLead`; `flush` at the end of
  the rows, `flushGroup` per peer group). NTILE (literal count),
  PERCENT_RANK and CUME_DIST hold the partition (`windowStream.partRows`,
  a `windowHold` like the peer group's, spooled past `sortSpillBytes`),
  each row with its position, rank or rows through its peer group in the
  function's column, turned into the value when the partition ends
  (`toPart`, `flushPart`, `windowStreamPart.value`); a query with several windows is a chain of
  such stages, one per run of functions over the same window (each stage a
  `sortedScan` fed by the one before, `extendWindows`, `windowStream.base`);
  a ROWS frame from UNBOUNDED PRECEDING to the current row (`runningRowsFrame`) streams its COUNT/SUM/AVG/MIN/MAX per row, set in `push` as the row is added instead of at the end of its peer group; so does a ROWS frame whose bounds are row counts (n PRECEDING, CURRENT ROW, m FOLLOWING, each at most `maxWindowStreamShift`, `slidingRowsFrame`): a ring of the partition's argument values, each row's frame added from it in row order (`windowStreamAgg.frameAt`); a frame ending after the row waits in `windowStream.leadQ` like LEAD, set when the row `delay` ahead is read (`emit`) or, at the partition's end, clipped (`drainLead`); framed FIRST_VALUE/LAST_VALUE/NTH_VALUE use the same frames (`windowStream.setFrame`; `add` keeps the frame's first, last or nth value); a RANGE frame from UNBOUNDED PRECEDING to the current row is the default frame and is planned as no frame (`defaultRangeFrame`); a frame of the whole partition (UNBOUNDED PRECEDING to UNBOUNDED FOLLOWING, ROWS or RANGE, `wholeFrame`) accumulates like the default one but its rows are held until the partition ends and take the final value (`windowStreamAgg.whole`, `final`; `holdsPartition` shares NTILE's `partRows` hold); a ROWS frame from a row-counted start to UNBOUNDED FOLLOWING (`suffixRowsFrame`) keeps the partition's argument values (in memory, one per row) and holds its rows; at its end each row's value is worked out from the last row back (`finishSuffix`: COUNT, SUM/AVG only of exact columns, `exactSumArg`, since a float sum depends on its order; MIN/MAX keep the earliest of equal values; FIRST/LAST/NTH_VALUE by position), linear where the in-memory path sums each frame; other RANGE and GROUPS frames stay in memory; `SetWindowStreaming`,
  `TestRankingWindowsStream`.
  `Rows.Streamed`
  results carry only a count (`rowCount`: FOUND_ROWS, audit).
  COM_STMT_EXECUTE without a cursor passes `binaryRowStreamer`, which
  returns `engine.ErrStreamDeclined` from StartRows unless every
  fixed-width binary column (`binaryFixedType`) is typed by its declared
  type (`Rows.ColumnTypeHintsDeclared`); the sink then collects every row
  instead (`streamSink.declined`). Streamed binary rows are checked
  against their types (`binaryValueFits`; a misfit ends the result with
  `errResultValueMisfit`).
- **RLS identity is per goroutine** — Row-level security policies filter rows by the
  per-query user: `Catalog.SelectWithContext` and `ExecuteCTEWithContext` bind the
  query context to the executing goroutine (`bindRLSCtx`, read by `currentRLSCtx`) and
  run under the shared lock, so RLS-enabled reads by different users overlap (older
  notes said they took the exclusive lock).
  - **Not a limitation (previously mis-documented):** policies are evaluated against
    *full* rows before projection, so a policy column does **not** need to appear in the
    `SELECT` list. `SELECT title FROM docs` with a policy on `owner` filters correctly,
    and `LIMIT`/`OFFSET`/`COUNT(*)` all count only visible rows. Verified by
    `integration/rls_projection_test.go`. An earlier version of this document claimed
    RLS was fail-closed and over-restrictive in this case; that is not the current
    behavior.
- **Checkpoints** — the scheduler checkpoints every
  `Maintenance.CheckpointInterval` (5 min; server `-checkpoint-interval`,
  `[storage] checkpoint_interval`) and whenever the WAL file passes
  `Maintenance.CheckpointWALBytes` (256 MiB; job `wal-size-checkpoint`,
  every 15 s). COMMIT never writes pages. A checkpoint is fuzzy
  (`DB.Checkpoint`): `flushMu` is held exclusively only around `WAL.Mark`,
  the trees flush while commits continue, and `WAL.CheckpointBefore`
  keeps the log's records after the mark (tail file renamed over the
  log; skipped if the log was truncated since the mark, e.g. by a DDL's
  `persistSchema`). This relies on WAL replay being idempotent: a new
  record type must replay safely over a data file that already holds it.
  Programs that build
  `engine.Options` by hand must start from `engine.DefaultOptions()`:
  the bool switches (scheduler, auto-checkpoint, auto-vacuum) are false
  otherwise, which is how `cobaltdb-server` ran without checkpoints
  (`serverEngineOptions`); the Go SDK's `Open` and the CLI did
  the same until they started from it. A deprecated flat field (`Options.CacheSize`)
  set on `DefaultOptions()` overrides a nested field still at its default
  (`normalizeOptions`).
- **Crash recovery** — Committed writes to a disk database survive an unclean shutdown and
  are replayed from the WAL on reopen (verified end-to-end, including brand-new databases).
  The catalog schema is flushed to disk after each DDL (`DB.persistSchema`, called from
  `execute`, for every statement `isSchemaDDL` lists - add new catalog objects there),
  which then truncates the WAL like a checkpoint, so no record written before a DDL
  is replayed over the rows it rewrote; replay raises AUTO_INCREMENT counters past the
  largest key (`raiseAutoIncrementToKeysLocked`; keyless tables' row ids
  and omitted INTEGER primary keys use the same counter; an AUTO_INCREMENT
  column outside a single-column primary key, `nonKeyAutoIncrement`, is
  numbered like a composite key's, `compositeAutoIncrement`, and raised from
  its values). `integration/crash_recovery_differential_test.go`
  compares a crash with a clean reopen per scenario; extend it with new write paths, so a database that performs DDL+DML and then crashes before its first
  checkpoint is still recoverable; WAL logical replay is idempotent against already-flushed
  data pages (no double-apply). Schema-flush is skipped for `:memory:` databases.
  A brand-new database is fully persisted (catalog tree, meta page, fsync) before
  `Open` returns, so a process that dies right after creating it leaves an
  openable file.
  Related invariants: `DB.Close` never checkpoints (truncates) the WAL after a
  failed catalog save, so data that did not reach the data file is replayed on
  the next open; `DB.Checkpoint` flushes index trees as well as table trees
  before truncating; a checksum failure in the WAL's final append (a torn,
  never-acknowledged record within the last 4 MiB, with no intact record after
  it) is truncated on open, while damage followed by intact records still fails
  recovery. Recovery buffers each transaction's records until its commit
  with no record count limit and a byte budget of the WAL file's size
  (`walRecoveryBufferTracker`): a fixed 100,000-record cap made a database
  that crashed after a large committed transaction unopenable.
  **Torn page writes:** pages are rewritten in place, so `storage.DiskBackend`
  keeps a rollback journal (`<db>-journal`, `pkg/storage/journal.go`): before
  an epoch's first write to a byte range that existed at the epoch start, the
  original bytes are journaled and the journal is fsynced before the data
  write reaches the file (writes are held back and batched until then). An
  epoch ends (`storage.CommitJournal`) only on a consistent image — in
  `WAL.Checkpoint` after the page flush and *before* the WAL is truncated, in
  `persistSchema` (which therefore flushes every tree under `flushMu`; nested
  DDL in a procedure body defers it to the outermost `execute` via
  `schemaChangeKey`), after `createNew`, a clean `Close` and a replication
  snapshot apply. `OpenDisk` rolls a non-empty journal back before anything
  reads the file, then the WAL replays. Backup restore deletes the replaced
  database's journal.
- **Foreign key lookups** — a child write finds its parent by a primary-key
  point lookup (`referencedRowFoundByPK`; a miss falls back to scanning
  the parent table, so only failing statements pay for it) and a parent
  DELETE/UPDATE finds its children through an active index on exactly the
  FK columns (`ForeignKeyEnforcer.referencingKeysFromIndex`), otherwise by
  scanning the child table. As in InnoDB, a foreign key no index or
  primary key starts with gets an index (`DB.indexForeignKeys`,
  `pkg/engine/foreign_key_index.go`, `Catalog.ForeignKeysWithoutIndex`;
  named after the constraint, else its `FOREIGN KEY index_name`, else its
  first column, `ForeignKeyDef.generatedIndexName`; of foreign keys over
  the same columns the last gets it, placed there, and none goes to one
  whose columns start another foreign key's, as MySQL prepares the
  generated keys; a DROP COLUMN narrowing a key drops the generated
  indexes it then covers; on
  CREATE TABLE, ADD FOREIGN KEY, ADD COLUMN and on open; a CREATE TABLE
  name clash with a later key, or a constraint name's with any, is 1061,
  `foreignKeyIndexNameClash`; marked
  `IndexDef.Implicit`), and DROP INDEX of one a key needs fails with 1553
  (`Catalog.IndexNeededByForeignKey`). Statement-created indexes go
  through `DB.createUserIndex`, which replaces an implicit index of the
  same name and drops implicit ones another key covers, whether or not a
  foreign key still uses them (`RedundantImplicitIndexes`, one at a time;
  as MySQL does; CLI dumps write the implicit index as a CREATE INDEX).
  ALTER TABLE ADD FOREIGN KEY validates live rows only (tombstones skipped)
  and reports a violation as a `ForeignKeyError`. ALTER TABLE ADD FOREIGN KEY served only by implicit indexes gets its own
  one named after it and the covered ones go (`indexAddedForeignKey`,
  `Catalog.NewForeignKeyIndexNeed`), as InnoDB never reuses a generated
  index for a new constraint; one served by the implicit index of its own
  name moves it after the other keys (`MoveServingImplicitIndexLast`), and
  an unnamed key serving an implicit index takes its name
  (`implicitIndexCoveredBy` in `newIndex`).
  The two sides of a foreign key must have types InnoDB compares
  (`catalog_fk_types.go`, `fkTypeOf`: integers by size and sign, CHAR/
  VARCHAR by collation, DATETIME = TIMESTAMP, lengths and fsp ignored;
  undeclared types skipped): CREATE TABLE (also a parent created after
  its children under FOREIGN_KEY_CHECKS=0), ADD FOREIGN KEY and
  MODIFY/CHANGE of either side fail with 3780 otherwise. A SET NULL action on a NOT NULL
  column is 1830 at the same points (`foreignKeySetNullError`, checked
  first).
- **Index selection** — equalities (and `IS NULL`, for indexes with
  `NullEntries`) on two or more leading columns of a composite index are
  served first, with the whole prefix (`compositePrefixIndex` /
  `compositePrefixLookup`, `catalog_index_composite.go`; EXPLAIN reports
  it); a primary key equality or IN list wins over every other conjunct
  (`primaryKeyConjunct`); equalities on leading columns of a composite
  primary key read one row or a table key range (`compositePKKeys`);
  equalities on leading columns plus a string range
  on the next one read that range (`compositeRangeKeys`), and an ORDER BY of
  the next column with LIMIT walks it in order
  (`compositeOrderedCandidates`, `catalog_order_composite.go`; candidates
  returned in row-key order). ORDER BY sorts are stable (`applyOrderBy`,
  grouped paths): tie order is key order, reversed by `indexBackwardTies`.
  Otherwise `findUsableIndexWithArgs` serves one equality on a
  column (`lookupIndexFor`): a single-column index, or a composite index
  starting with the column that holds rows with NULL values
  (`IndexDef.NullEntries`: non-unique composite indexes store NULL parts as
  `typeTaggedKey(nil)`; set at creation and by REINDEX, which open runs for
  older ones) or whose other columns are all NOT NULL (older indexes and
  unique ones have no entry for a row with a NULL).
  Otherwise `indexCandidateKeys` serves `col IN (literals)`, an OR whose
  every side is indexable (an AND side with equalities fixing a composite
  index's prefix is one, so `(a, b) IN ((1, 2), ...)`, rewritten to OR-ed
  ANDs, reads each pair through the index), and `BETWEEN` on an INTEGER column spanning at
  most 1,024 values, as one lookup per value; the keys are deduplicated and
  sorted (table order). Callers re-evaluate the whole WHERE on each row, so
  candidates only need to be a superset. On a single INTEGER primary key,
  `>`/`>=`/wide `BETWEEN` with a lower bound >= 0 read the table tree's
  sorted keys (`pkRangeKeys`; zero-padded integer keys sort numerically
  only when non-negative) unless the range holds over a quarter of the
  table (a partitioned table read in order, `BindOrderedPartitionReads`:
  unless it holds every row). Other ranges scan: secondary index keys of integers ("I:10") are
  not order-preserving.
  While a transaction has buffered writes to the table, index trees do
  not hold its rows (they learn them at COMMIT): a primary-key point
  lookup needs none of them, an index point lookup adds the
  transaction's rows for the value from `pendingIndexRows`
  (`catalog_pending_index.go`, built from `ts.pendingWrites`' index
  updates and reset wherever the pending-write map is rebuilt or
  dropped; a new truncation site must do the same). Text ranges, LIKE
  prefixes and integer primary-key ranges add the transaction's rows in
  the range from the overlay's sorted keys (`pendingIndexRangeRows`,
  `pendingTreeRangeKeys`, `pendingKeySet`), an uncorrelated `col IN
  (SELECT ...)` looks its values up like an IN list, and other shapes
  (`indexCandidateKeys` reports completeness per shape) add every key the
  transaction wrote. The overlay lists each (index key, row) pair once
  (`pendingIndexOverlay.listed`), however often the row is rewritten. Callers
  read candidates through the pending writes. Scans that merge the
  transaction's pending rows keep key order (rows it inserted are sorted
  in, not appended in map order), as InnoDB returns an unordered scan. A DELETE
  by key records a missing row as a nil read, so a concurrent insert of
  it fails the transaction (`txn.ErrConflict`), not with a duplicate key.
  LIMIT 0 reads no table (`limitIsZero`: `scanTableRows`, the
  aggregate path and `joinMainRowsByIndex`; a COM_STMT_PREPARE probe runs
  with NULL parameters, so no index applies), and `joinRowsByIndex`
  answers an INNER/LEFT join of no left rows without reading the table.
  An equality lookup on a single-column non-unique index takes its row
  keys from the index's sorted key set (the key is `value\x00rowKey`;
  `useIndexForExactMatch`), not a copying, sorting `Scan`. When such an
  equality has at least sqrt(4 * LIMIT * rows) entries under an ORDER BY
  ... LIMIT the ordered walks below serve the query instead
  (`orderedWalkBeforeLookup`, counting entries with `KeysInRange` up to
  that bound; `preferOrderedWalk` after other lookups).
  `ORDER BY <integer PK> [DESC] LIMIT n` (no GROUP BY, DISTINCT,
  windows, aggregates, joins or RLS) walks the table tree's sorted keys
  (`orderedPKCandidates`, `BTree.KeysPage`) until n+offset rows pass the
  WHERE, unless a key is negative or the transaction has writes to it.
  `useIndexForQueryWithArgs` unqualifies references to the scanned table
  (its name or the alias callers pass, `unqualifyIndexExpr`) before
  selection, since the selectors match bare `*query.Identifier`s only.
  A column without an index that one top-level catalog call looks up by
  equality 16+ times (a correlated subquery: `UPDATE c SET total =
  (SELECT SUM(..) FROM o WHERE o.cid = c.id)`, `NOT EXISTS (...)`) gets a
  statement index (`adhocIndexKeys`, `catalog_adhoc_index.go`, kept in
  the goroutine's subquery cache): a hash of the column's `inValueKeys` to
  row keys, built from what the transaction sees and synced with the
  writes it buffers afterwards. It is used only in a buffering
  transaction (`isBufferedMode`'s condition: a trigger body outside a
  transaction writes trees directly) or a read-only call
  (`bindReadOnlySubqueryCache`, SELECT), and dropped when the
  transaction, its undo log (direct writes) or a savepoint rollback
  changes what it describes (`adhocIndex.current`).
  Comma and ON-less joins get the WHERE conjuncts they can evaluate as
  join conditions (`whereConditionsIntoJoins`, `catalog_join_where.go`, in
  `selectLockedInternal`; only joins without their own condition, only
  conjuncts that cannot fail - comparisons, IS NULL, IN lists, BETWEEN,
  LIKE over qualified columns of the tables joined so far, with
  AND/OR/NOT - since the join evaluates them on pairs the WHERE never
  sees; no RIGHT/FULL joins in the statement): without it `FROM a, b, c
  WHERE ...` built the cartesian product.
  Joins (`catalog_join_index.go`): the main table's rows come from its
  indexes when the WHERE allows (`joinMainRowsByIndex`), or, for a page of
  INNER/LEFT joins ordered by one main-table column (primary key or an
  indexed column) with LIMIT, from batches of the first k main rows in
  that order (`batchedOrderedJoin` runs the join with a goroutine-bound
  budget k growing fourfold until the page is full or every main row was
  taken; `joinMainKeysOrderedWalk` walks with the WHERE's main-table
  conjuncts), or, in a
  statement of inner joins only, through an inner-joined table the WHERE
  narrows with conditions qualified by its alias alone (or naming, unqualified,
  columns no other table of the statement has: `unqualifiedColumnsOnly`), looked up by its
  rows' ON-equality values in the main column's index
  (`joinMainKeysThroughJoined`; EXPLAIN: `JoinMainAccess`) - or through
  an inner-joined CTE or derived result of up to 20,000 rows held in memory,
  with or without a WHERE (`joinMainKeysThroughResult`: a recursive CTE's
  step reads only the rows it reaches), and an INNER/LEFT
  JOIN of a base table reads only the rows an ON equality
  `alias.col = <left column or literal>` finds through the PK or an index
  for the left rows' values (`joinRowsByIndex`, up to 20,000 left rows;
  several equalities fixing a composite index's prefix look up each left
  row's tuple, `joinRowsByCompositeIndex`, and the hash join keys on the
  equality whose right column has the most distinct values,
  `distinctColumnValues`);
  the join passes then run unchanged. RIGHT/FULL joins read the whole
  table. Uncorrelated expression subqueries run once per top-level catalog
  call (`runSubquery`, cache bound per goroutine by `bindSubqueryCache`;
  correlation = `resolveOuterRefsForSubquery` changed something,
  `subqueryChanged`; parallel workers borrow the cache,
  `lendSubqueryCache`; a correlated EXISTS of one numeric equality
  `inner.col = outer.col` plus outer-free conditions runs as a semi-join
  in SELECT calls, `catalog_exists_semijoin.go`: the rest once, keeping
  its values only as an IN subquery does, `runInSubquery`, then a
  value-set lookup per row), an IN list of 32+ literals/placeholders is a value
  set built once per call (`EvalInList` through `query.InListEvaluator`,
  keyed by the InExpr and the args slice), and `col IN (SELECT ...)` is served by col's index
  (`inSubqueryIndexKeys`); otherwise a cached result of 32+ rows is
  probed through `inValueSet` (values kept under `inValueKeys` and
  looked up by `inLookupKeys`, which share a key for every way
  `predicateCompare`/`compareValues` can find two values equal: "s:",
  "n:", "v:", "w:" for dates against date-times and TIME texts,
  `stringEqualityKey`, and "t:" for a non-numeric string's leading
  number, looked up by numbers only, since strings starting with a
  letter all lead with 0; `TestInValueKeysFindEveryEqualValue`;
  candidates are confirmed; an all-int64 result is `inValueSet.ints`,
  sorted, searched for an int64, the keys built on the first other
  lookup, `keyedIndex`; the keys are not held: each is hashed into a
  (hash, position) entry, sorted by hash, `inValueSet.idx`, and every
  value under a looked-up key's hash is confirmed; an IN subquery's result is read through a row
  sink and keeps only its first column's values, `runInSubquery`,
  `catalog_in_subquery.go`, `TestInSubqueryValuesStream`; a table scan
  whose projection is not the identity keeps only the projected values,
  detached, reusing the decoded row and string slots: `narrow` in
  `scanTableRows`' fast path; with window functions and no RLS the rows
  kept for them hold only the columns the statement names,
  `joinReadColumns`, `windowKeep`, `TestWindowRowsKeepReadColumns`). `pkLowerBoundKeys` also serves `id < n`/`<= n`
  when the smallest key is not negative. Text columns (storage class TEXT:
  VARCHAR, DATETIME, ...) get index ranges from string bounds
  (`textRangeKeys`, `catalog_index_range.go`: "S:" keys sort like the
  values; every non-string key, which sorts before "S:", is a candidate;
  `LIKE 'prefix%'` is the range up to the folded prefix + "\xff",
  `likePrefixKeys`)
  and `ORDER BY <indexed text column> [DESC] LIMIT n` walks the index
  (`orderedIndexCandidates`, sharing `orderedLimitShape` with the PK walk;
  candidates returned in row-key order, like every candidate list: the
  scan reverses them for `indexBackwardTies`, so walk order reversed ties;
  ASC only when the column has no NULLs, since NULLs have no index entry and sort first,
  or when the WHERE compares the column; a WHERE bound on the column in the walk's
  direction, `col >= v` / `col < v`, starts the walk there and is tried before the range
  lookup, `orderedWalkStart`, `rangeOnOrderColumn`).
  `Select_scan`/`Select_full_join`
  (`Catalog.ScanCounts`) count full reads; `integration/indexed_join_test.go`
  asserts ORM-shaped queries do none.
  EXPLAIN (`pkg/engine/explain.go`) reports these choices through
  `Catalog.TableAccess`/`JoinAccess`; keep them in step with new paths.
  MySQL protocol sessions (`Session.SetMySQLExplain`) get MySQL's
  traditional twelve columns from the same calls (`explain_mysql.go`);
  FORMAT=JSON / TREE and EXPLAIN ANALYZE (`ExplainStmt.Format`) are built
  from those rows (`explainAsJSON`, `explainAsTreeWithActual`, `explain_formats.go`;
  costs estimated from the row counts). Keys are shown by their in-table
  names (`explainKeyName`); an index read's leftover conjuncts give
  Extra and filtered as MySQL's (`explainConditions`,
  `explain_conditions.go`: conjuncts over a secondary index's columns
  and the primary key's are "Using index condition", others "Using
  where", filtered the product of MySQL's default selectivities over
  columns no index starts with, at least one row).
  Candidates of a lookup of several values or a range of a secondary
  index (one value too for a composite index) are put in the index's
  order before the scan reads them (`orderIndexCandidates`,
  `catalog_index_candidate_order.go`: by the index columns' folded
  values, DESC key parts descending, then row key; with ORDER BY only
  for MySQL's filesort of them, `mysqlIndexFilesortPlan`: the sort's
  ties and bounded queue follow that order, the range's rows its
  estimate, so UPDATE/DELETE ... ORDER BY ... LIMIT pick MySQL's rows; a DELETE's
  pick, `BindDeleteRowPick`, plans the sort of the range even when
  another index serves the ORDER BY, with no bounded queue,
  `mysqlFilesortPlanRead`'s rangeRead; integer ranges a secondary index
  is scanned for still reach it in key order;
  past `maxOrderedCandidates`,
  for ENUM/SET key parts, when MySQL's hints keep the read off the
  index, `TableRef.IndexHints`, or when a primary key range reads no
  more rows, `primaryKeyRangeCheaper`; LIKE prefixes,
  `likeLookupColumn`, and ORs bounding one column, `orLookupColumn`,
  count), as MySQL's range read meets them: unordered results, LIMIT
  without ORDER BY, GROUP_CONCAT and DOUBLE sums follow it (the
  aggregate path and the SUM/AVG fast path through
  `orderIndexCandidatesBy`); MySQL protocol sessions only
  (`updateSetSequential`); `SetIndexOrderedCandidates`.
  Composite indexes are searched by prefix, unique ones too. AS OF queries
  never use indexes (they hold live rows only). Any change here should be
  run against `integration/index_differential_test.go`.
- **Covering index scans, prefix lookups, partition pruning** — a
  single-table SELECT, simple aggregate or GROUP BY with a WHERE whose
  columns an index holds whole is answered from the index tree alone
  (`catalog_covering_index.go`: `planCoveringIndex`, `tryCoveringIndexScan`,
  `tryCoveringAggregateRows`, `tryCoveringGroupByRows`; ordered
  `ORDER BY <indexed text column> LIMIT n`, text ranges and IN lists have
  their own planners; keys decode back to values only for columns whose
  keys round-trip, `canDecodeIndexColumn`). Not with joins, HAVING, AS OF,
  subqueries, partitioned/foreign tables, RLS needing full rows, or while
  the transaction has buffered writes to the table (index trees do not
  hold them); counted by `CoveringIndexScans`, reported as Using index.
  A prefix-keyed index (`UNIQUE KEY u (s(3))`, also non-unique) never
  covers or walks in order, but narrows `=`, IN and LIKE 'prefix%' (also
  shorter than the prefix, and ranges) to candidate rows that the WHERE
  rechecks (`catalog_prefix_lookup.go`, `prefixKeyedIndexCandidates`;
  only when truncating the literal commutes with the column's folding,
  `prefixLookupCollationSafe`; EXPLAIN `PrefixRecheck`). Partitioned
  tables read only the partitions a WHERE over the partitioning column
  (or KEY ()'s first primary key column) can match
  (`catalog_partition_pruning.go`, `prunePartitionTreeNames`: comparisons,
  IN, BETWEEN, IS NULL, AND/OR against the bounds, and through monotonic
  YEAR/TO_DAYS/UNIX_TIMESTAMP expressions, `pruneMonotonicExpr`, where
  `col < v` stays below v's value when v is that value's first instant,
  `startsValue`; and by
  points, `prunePartitionsByPoints`, `catalog_partition_points.go`: the
  values equalities, IN lists, IS NULL and integer ranges of at most 32
  values, MySQL's MAX_RANGE_TO_WALK, leave the column, each converted as
  index lookups convert it, `partitionPointValue`, and routed as INSERT
  routes a row, so LIST (MONTH(d)), HASH (YEAR(d)), RANGE (id DIV 10)
  and short HASH/KEY/LIST ranges prune; INTEGER and DATE/DATETIME/
  TIMESTAMP columns only, expressions of one column through
  `partitionPointFunctions`, nothing when a conversion or routing warns,
  `quietly`; `TestPartitionPointsMatchUnpartitioned` compares pruned reads
  with an unpartitioned copy); SELECT, UPDATE and DELETE use it, EXPLAIN
  lists the surviving partitions and `PartitionPrunes` counts it. RANGE
  COLUMNS over several columns prunes by conditions on its first column
  (`pruneRangeColumnsPrefix`: a partition may hold first values from its
  lower bound's first value to its upper bound's, compared folded as
  routing compares them); LIST COLUMNS and KEY over several columns (KEY
  () over a composite primary key too) route every tuple of the points
  the WHERE leaves each column, up to `maxPartitionTuples` (256)
  (`prunePartitionTuples`; text columns only for LIST COLUMNS, whose
  routing folds them, and no CHAR, whose written values lose trailing
  spaces).
- **Tree range scans** — `btree.BTree` keeps its data in hash shards. A
  `Scan` with a start key (index lookups) builds the tree's sorted key set
  on first use (`keyOrder`, `pkg/btree/key_order.go`; every shard locked
  while it is built) and every write keeps it current afterwards; a range
  covering under a quarter of the tree reads only its keys, a full scan
  reads them all in order, anything else (and every scan of a tree
  without the set) walks all shards and sorts.
  A table tree builds it on its first primary-key range query
  (`BTree.KeysInRange`).
  A flush serializes the whole tree into `flushBuf`, which is dropped
  afterwards when over 256 KiB (`maxRetainedFlushBuf`; `lastFlushLen`
  sizes the next one), or every tree held a second copy of itself.
  Statements longer than 32 KiB (`maxCachedStatementBytes`, bulk INSERTs)
  bypass the statement and plan caches.
  Scans copy values into shared 16 KiB blocks (`valueArena`, capacity ==
  length per value so a caller's append cannot clobber a neighbor) and
  sort large results in parallel runs (`sortPairs`,
  `pkg/btree/scan_buffers.go`).
  Any new code path that adds or removes a key in a shard must update
  `sortedKeys` under the shard lock, or range scans miss rows. Shard maps
  are made without size hints: 256 shards x 64-entry maps made an empty
  tree ~2 MB (`TestEmptyTreesAreSmall`).
- **Spatial values** (`catalog_spatial.go`, functions in
  `catalog_spatial_funcs.go`) — POINT/GEOMETRY/... columns are BLOBs holding
  MySQL's internal format: a little-endian SRID and the WKB. A geographic
  SRS (`spatialReferenceSystems`, 4326 and other geographic EPSG codes)
  keeps longitude as X internally while WKT/WKB input and output and ST_X
  use latitude first (`toSRSOrder`), and GeoJSON is longitude first.
  Relations, ST_Distance and ST_Area are planar (ST_Area takes only
  (multi)polygons, 3516; ST_Length of a non-linear geometry is NULL); ST_Distance/ST_Length of
  geographic points use Andoyer's ellipsoidal formula (`andoyerDistance`,
  MySQL's: degrees to radians by EPSG's degree, 0.017453292519943278, and
  correctly rounded trig), as do the discrete ST_FrechetDistance/
  ST_HausdorffDistance (`pointDistanceFor`); their unit argument names any
  row of information_schema.ST_UNITS_OF_MEASURE (`spatialUnits`, in
  MySQL's row order; the result times 1 / its length, NULL for a NULL
  unit, 3902 for an unknown one), and ST_Distance_Sphere a sphere (6370986 m, or the ellipsoid's
  mean radius for a geographic SRS). Other geographic measurements return
  `errSpatialNotSupported`. `catalog_spatial_more.go` has ST_SwapXY,
  ST_Validate, ST_ConvexHull, ST_Simplify (Boost's ring rotation),
  ST_IsSimple and point ST_Buffer (Boost's clockwise circle reversed, unit
  circles with correctly rounded trig, `preciseCosSin`, cached per count);
  MBROverlaps, ST_LineInterpolatePoint(s)/ST_PointAtDistance (Boost's walk,
  `interpolateAlong`: each repeated point placed from the previous one as
  p0*(1-t) + p1*t) are Cartesian only, and ST_FrechetDistance/
  ST_HausdorffDistance follow Boost's pair rules (3704 otherwise);
  the ST_Collect aggregate is `stCollect` (`catalog_spatial_collect.go`;
  its errors travel through the value-only reduce functions as an
  `aggregateFailure`, which callers that can fail turn back into the
  error with `aggregateFailureErr`; windows give NULL and a warning);
  ST_Crosses/ST_Overlaps are `catalog_spatial_crosses.go` (dimension
  rules, `lineBoundary` for a line's odd endpoints, line pieces against
  an area split at its edges, `linePiecesAgainstArea`); relations with an
  empty argument are NULL (`geomRelation`), and points touch by their
  OGC location (`pointLocationOGC`);
  ST_Union/ST_Intersection/ST_Difference/ST_SymDifference are Cartesian
  only (`catalog_spatial_union.go`): polygons go through a boolean
  overlay (`overlayPolygons`, `catalog_spatial_overlay.go`: edges split
  where they meet the other operand, pieces classified inside/outside/
  shared, rings traced taking the sharpest left turn and cut at repeated
  vertices, shells counterclockwise and holes clockwise as MySQL prints
  them), lines lose the parts a polygon covers (`lineMinus`, pieces
  joined back), and collections list polygons, then lines, then points.
  The point sets are MySQL's; Boost's vertex order and the last digit of
  crossing points are not always (`TestSpatialOverlayEqualsMySQL`), and
  where a hole touches the other operand at a point MySQL 8.4 itself
  drops whole pieces (its ST_Difference of such a case is empty) while
  the overlay does not (`TestSpatialOverlayPointMembership`).
  ST_Buffer of lines, polygons and collections is Cartesian only
  (`catalog_spatial_buffer.go`, Boost's buffer: the input simplified by
  Douglas-Peucker at a thousandth of the distance, `simplifyForBuffer`;
  each segment's rectangle, round or miter joins, round or flat ends, an
  end cap where a line turns back, point circles or squares, merged with
  the polygons by the overlay, `unionPieces`; a negative distance keeps a
  polygon less the inner side pieces of its rings). The strategy rules
  and errors are MySQL's (`readBufferStrategies`,
  `checkBufferArguments`); areas match MySQL, vertex order not always
  (`TestSTBufferMatchesMySQL`). The overlay locates pieces through
  `regionIndex` (edges in bands), or a buffer's merges were quadratic.
  WKT writes a coordinate below 1 with an exponent when its fixed form
  passes 25 characters (`wktNumber`, unlike SELECT's doubles). Result
  types: `spatialFunctionTypes`
  (`pkg/engine/result_types.go`, MySQL 8.4's CTAS types: WKT longtext,
  predicates and counts int, the overlays and the two-argument setters
  ST_SRID/ST_X/... geometry, `spatialFunctionType`).
  Writes to a spatial column are checked by `checkGeometryColumnValue`
  (kind 1416, `ColumnDef.SRID` 3643); SPATIAL KEYs are ordinary indexes
  over the bytes flagged `IndexDef.Spatial` for display
  (`checkSpatialIndexColumns`: one NOT NULL geometry column).
- **SELECT ... INTO OUTFILE / DUMPFILE** (`SelectStmt.Outfile`,
  `parseSelectInto`; `pkg/engine/select_outfile.go`) writes inside
  `Security.FDWAllowedDirs` (`DB.allowedServerFile`, shared with LOAD
  DATA; @@secure_file_priv, `catalog.SetSecureFilePriv`), never over an
  existing file (1086); FIELDS/LINES are `query.FileFormat`
  (`parseFileFormat`, shared with LOAD DATA). It is admin-only
  (`RequiredTableAccess`); the query path returns a column-less Rows whose
  `AffectedRows` the protocol's OK packet carries.
- **LOAD DATA** (`pkg/engine/load_data.go`, parsed in
  `pkg/query/load_data.go`) — the content comes from the client for LOCAL
  over the MySQL protocol (`handleLoadDataLocal`, 0xFB request, its packets
  piped to the engine by a reader goroutine that drains the rest if the
  statement stops, `engine.WithLoadDataReader`), from the local file for
  LOCAL through the embedded API, else from a file inside
  `Security.FDWAllowedDirs` (1290 otherwise), always streamed: rows are
  parsed by `loadDataReader` over a window refilled from the input
  (`fill`; a row that reaches the window's end before the input's is
  parsed again, `short`), and inserted in batches
  of `loadDataBatchRows` through `DB.execute` inside the statement's
  implicit transaction (atomic on a WAL database). Refused on a
  replication master. The SET clause parses with session variable
  substitution off (`@v` are the row's fields).
- **NULL primary keys** — only an INTEGER (or AUTO_INCREMENT) primary key
  left out or given NULL takes a generated value (`buildInsertRow`); the
  INTEGER one only through the embedded API (SQLite's row id,
  `rowidPrimaryKey`): MySQL protocol sessions (`updateSetIsSequential`)
  refuse it like MySQL (1364 left out, 1048 NULL; non-strict 0); a key
  of another type is NOT NULL like every key column (1048, 1364 when left
  out; non-strict: the implicit default '', re-keyed after validation by
  `defaultPrimaryKeyKey`). Rows earlier versions stored under a generated
  number key with the number as their text value are found by CHECK TABLE
  and moved by REINDEX (`misplacedTextPrimaryKey`, catalog_pk_rekey.go).
- **Numeric primary key values** — a non-deterministic primary key value
  (RAND(), UUID()) is evaluated once per row (`pinPrimaryKeyValue`), or
  the key and the stored row differ. A single INTEGER/REAL primary key is
  keyed by the value the column stores (`numericPrimaryKeyValue` in both
  INSERT paths; integers keyed exactly, `numericPKKey`, never through a
  float64, which keyed ids past 2^53 given as strings under a
  neighbour's key); rows not stored under their value's key by earlier versions (text keys
  of numbers, generated keys of a defaulted key, `defaultPrimaryKeyKey`,
  float-rounded big integers) are
  reported by CHECK TABLE and moved by REINDEX (`catalog_pk_rekey.go`).
- **REINDEX** — `REINDEX [table | index]` (`Catalog.Reindex`,
  `rebuildTableIndexesLocked`) rewrites a table's secondary indexes in place
  from its rows (every partition tree for a partitioned table) and persists
  them like DDL (`isSchemaDDL`). Use it to repair indexes damaged before the
  PK-update index fix (`ROUND-3.md` T9).
- **Trigger bodies** — besides INSERT/UPDATE/DELETE a body may hold
  `SET NEW.col = expr`, `IF ... END IF` and `SIGNAL` (`parser_trigger_body.go`;
  `executeTriggerStatements`, `catalog_trigger_body.go`), which resolve
  NEW/OLD when each statement runs (`resolveTriggerRefs`; inside
  subqueries and INSERT ... SELECT through `resolveTriggerQuery`, which
  substitutes qualified NEW.x/OLD.x only, as MySQL scopes them). Row
  triggers fire per row as in MySQL: AFTER INSERT runs right after each
  row of a multi-row INSERT (in the insert loops; `fireAfterInsertTriggers`
  on the direct path), AFTER UPDATE right after each row's write (the
  `after` hook of `bufferUpdateEntries`/`applyUpdateEntries`), DELETE
  triggers around each row. Unlike MySQL, every BEFORE UPDATE trigger
  of a statement runs before its first row is written (the rows are
  validated after their triggers, before any write). BEFORE INSERT triggers run right
  after `buildInsertRow`, before validation and encoding, on a copy of the
  row (a generated AUTO_INCREMENT key reads 0 there,
  `autoIncrementTriggerSlot`, and a key the trigger sets keys the row and
  raises the counter, `autoIncrementAfterTriggers`,
  `singlePrimaryKeyChanged`) (trigger bodies reuse `ts.rowBuf`, the transaction's scratch row,
  which `buildInsertRow` clears first: omitted columns kept the previous
  INSERT's values); BEFORE UPDATE triggers run after
  the scan, which then skips the row's NOT NULL/type/CHECK checks
  (`hasBeforeTrigger`); `runBeforeUpdateTriggers` makes them after the
  trigger, with foreign keys too when it changed the row (UNIQUE only at
  COMMIT). INSERT IGNORE skips rows failing CHECK or FOREIGN KEY
  (`ignoresViolations`). A body's `SET @v` and `@v` reach the firing session's user variables
  (`catalog.BindUserVariableStore`, bound with the statement clock;
  stored program definitions are parsed without `@v` substitution,
  `query.DefinesStoredProgram`). SIGNAL returns `*catalog.SignalError`, which the
  MySQL protocol sends with its own code and SQLSTATE. `CreateTriggerSQL`
  rejects SET NEW outside BEFORE INSERT/UPDATE (`validateTriggerBody`).
- **Temporary tables** (`pkg/engine/temp_tables.go`) — in a session,
  CREATE TEMPORARY TABLE t creates the catalog table
  `__tmp<session id>__t` (`TableDef.Temporary`, not persisted) and
  `bindTemporaryTables` (after `parseForSession` in `runStatement`) binds
  the session's statements to it on a copy of the AST: table references
  (aliased by their old name), DML/DDL/SHOW targets (`visitTableNames`;
  add new statement kinds there), CTE names shadowing. DROP TEMPORARY TABLE
  drops temporary tables only (`DropTableStmt.Temporary`);
  `ReleaseSessionLocks` drops the session's temporary tables. A
  temporary table's DDL skips `persistSchema` (`onTemporaryTable` in
  `execute`: nothing of it is persisted, and the journal rolls its pages
  back after a crash), and DROP frees its trees' pages at once
  (`discardTemporaryTreesLocked`, `catalog_temp_table_pages.go`) unless
  the session's transaction holds buffered writes or undo entries. SHOW
  CREATE and error messages show the given name, and so do generated CHECK names
  (`catalog.GivenTableName`, `checkTableName`). `query.CloneStatement`
  keeps shared nodes shared (`astCloner`): a multi-table DELETE pairs its
  JOIN tables and USING list by pointer.
- **Stored program definitions** are checked at CREATE PROCEDURE/
  FUNCTION/TRIGGER by `query.RoutineDefinitionError`
  (`pkg/query/routine_validate.go`, MySQL's sp_head checks: duplicate
  declarations per block, declaration order, labels, RETURN, cursors,
  SQLSTATE '00', result sets in functions and triggers); a DECLARE ...
  CONDITION parses to a `BlockStmt` with `Condition` set, kept for the
  order checks. Statements a stored program may not hold are refused
  there too (`routineValidator.restricted`: 1314 anywhere, and in
  functions and triggers 1422 for `routineImplicitCommit`, 1336, 1445,
  1415). A session's CALL refuses a non-variable OUT/INOUT
  argument (1414, `runCallProcedure`). Each statement of a procedure body
  starts a new diagnostics area (`routineExec.run` resets the warnings),
  and EXECUTE of a prepared SELECT there is a result set of the CALL.
  CREATE TRIGGER checks NEW/OLD references against the event, timing
  and table columns (`validateTriggerBody`, a reflection walk: 1362,
  1363, 1054). Triggers fire by `triggerOrderKey` (creation time, or the
  key FOLLOWS/PRECEDES gave, `newTriggerOrderKey`, persisted as
  `persistedSQLDef.Order`), which ACTION_ORDER counts. A trigger body
  statement writing a table whose statement fired it is 1442 in MySQL
  sessions (`triggerTableInUse`, tables carried in the context by
  `withTriggerTable`); the embedded API keeps SQLite's recursive
  triggers. Stored functions refuse recursion (1424,
  `EvalContext.routineStack`) and fit RETURN values to RETURNS
  (`FitToDeclaredType`; ENUM non-members 1265); routine type texts keep
  ENUM/SET members quoted (`typeTokenText`). Procedure variables whose
  type a literal loses are bound as CAST(value AS type)
  (`catalog.RoutineTyped`, `RoutineCastType`: DATE/TIME/DATETIME,
  DOUBLE, FLOAT, UNSIGNED; DECIMAL keeps `RoutineDecimal`; ENUM/SET/BIT
  variables still bind as plain values). SHOW CREATE PROCEDURE/FUNCTION
  print MySQL's form from `CreateProcedureStmt.ParamText`/`BodyText`
  (the parser's input text, `inputBetween`/`inputFrom`) by
  `mysqlRoutineCreateSQL`; ALTER PROCEDURE/FUNCTION rewrites the stored
  definition in that layout with the new characteristics
  (`Catalog.AlterRoutineCharacteristics`; characteristics are read back
  from the stored text). Views, triggers and routines keep the creating
  session's character_set_client/collation_connection
  (`Catalog.SetCreationCharset`, keyed "view:"/"trg:"/"proc:" like their
  catalog tree entries, `catalog_creation_charset.go`; events on
  `EventDef`), and SHOW CREATE rewrites backquoted identifiers for
  ANSI_QUOTES and sql_quote_show_create (`requoteShowCreate`,
  `show_create_quotes.go`: headers only for routines, triggers and
  events; CHECKs verbatim and stored expressions backquoted in tables).
  ROW_COUNT() lives in the session's system
  variables (`Session.rowCount`), -1 after a failed statement
  (`recordFailedLocked`, from `RecordError` and failed body statements).
- **Stored programs** — compound statements (`pkg/query/routine.go`:
  DeclareVar/Cursor/Handler, Open/Fetch/Close, Block, While, Repeat, Loop,
  Leave, Iterate, Return, the CASE statement; `SelectStmt.Into`; labels
  lex as `TokenColon`) parse in every body through
  `parseTriggerStatement`/`parseTriggerStatementList`. Procedures run in
  the engine (`routineExec`, `pkg/engine/routine_exec.go`): scopes of
  variables (parameters outermost), handlers per block (EXIT leaves the
  declaring block, `routineExitTo`), cursors materialized at OPEN;
  expressions are evaluated as a SELECT of the expression and other
  statements run through `DB.execute`/`DB.query` with the variables bound
  as literals (`catalog.BindRoutineVariables`). Parameters have their declared types (`routineVar.typ`,
  `fitRoutineValue`; OUT starts NULL; function arguments are fitted in
  `callStoredFunction`). OUT/INOUT parameters write
  to the `@var` given in CALL (`CallArg.Var`; a DECIMAL keeps its scale,
  `Session.SetUserVariableScaled`, read back through `query.ScaledNumber`
  by `Session.parseVariable`, the parser's substitution only, as `SET @v = 7.50` is; a SET
  value keeps a quotient's digits past its scale, `setAssignmentValue`,
  and as an operand such a literal has scale 30, `query.UserDecimalOperand`; a DOUBLE assigned by SET is
  substituted in exponent form, `Session.userVarDoubles`); a session's CALL returns no
  OUT row. Every SELECT a procedure runs is a result set of the CALL, in
  order (`Rows.NextResultSet`, `Rows.FromCall`); the MySQL protocol sends
  them with SERVER_MORE_RESULTS_EXISTS and ends the CALL with an OK packet
  (`sendCallResults`, for clients with CLIENT_MULTI_RESULTS); a CALL
  failing after its body produced result sets returns
  `*engine.CallResultsError`, whose result sets the protocol sends
  before the error (`sendCallResultsThenError`). Statements a body runs record
  ROW_COUNT()/LAST_INSERT_ID() in the session, and the catalog's
  niladic session functions read it through the bound user variable
  store (`catalog.SessionValues`), since bodies are parsed at CREATE. A nested
  CALL writes OUT/INOUT values back to the caller's variables
  (`routineExec.call`); GET [CURRENT|STACKED] DIAGNOSTICS
  (`pkg/engine/get_diagnostics.go`, which also builds SIGNAL/RESIGNAL
  conditions, `signalError`; class 01 SQLSTATEs are warnings) reads the condition that activated
  the running handler (`routineExec.handling`; CURRENT is cleared by the
  handler's first other statement) or, outside programs, the session's
  conditions (`Diagnostic.State`). An EXIT handler always unwinds with
  `routineExitTo` to `runBlock` of its declaring block (IF/CASE/loop
  bodies run their lists in that block's scope, so returning nil there
  continued after the IF); procedure names resolve case-insensitively
  (`Catalog.procedureKeyLocked`). While a handler runs, the handlers
  of its declaring block are inactive (`routineExec.running`) and what
  its body raises leaves that block first (`handlerRaised`): a failing
  BEGIN ... END handler body re-ran itself forever. Handlers match errors by the MySQL codes the
  protocol registers (`SetRoutineErrorMapper`). Stored functions (`CREATE FUNCTION ... RETURNS type ...`) are a
  `CreateProcedureStmt` with `IsFunction`, kept under `RoutineKey`
  ("function:" + lower name) and published by `refreshStoredFunctions`
  (call it after every change to `c.procedures`); `EvalFunctionCall` falls
  back to `callStoredFunction` (results are typed by RETURNS,
  `Catalog.StoredFunctionReturnType` in `declaredResultTypes`), which evaluates `Return` or runs a compound
  body (`runFunctionBody`, `catalog_routine_function.go`: variables are
  columns of a one-row context, SELECT ... INTO runs as a subquery; no
  writes), fits the result to RETURNS and caps nesting (`maxRoutineDepth`).
  SHOW CREATE FUNCTION/PROCEDURE/TRIGGER and information_schema report
  `catalog.DefaultSQLMode` as the routines' sql_mode (mysqldump restores
  them under it). ROUTINES reads characteristics back from the stored
  text (`routineCharacteristics`, `routineCommentSecurity`).
  information_schema.PARAMETERS lists routine parameters from
  `ParamDef.TypeText` (a function's RETURNS at position 0). Trigger bodies run in a `triggerFrame` (`catalog_trigger_body.go`) with
  local variables and handlers too (`catalog_trigger_handlers.go`'s
  `handlerStack`, shared with stored function bodies' `fnFrame`; the
  same activation rules; SELECT ... INTO of no rows raises NOT FOUND,
  `errNoData`, silently ignored without a handler; errors map to MySQL codes through
  `catalog.ErrorCode`, which the engine's `SetRoutineErrorMapper` feeds). `SELECT ... INTO @v` outside a program is
  `selectIntoUserVariables`; `Parser.placeInto` (`into_placement.go`)
  moves a parenthesized query's, WITH query's or set operation's INTO
  onto SELECT * FROM (statement) and refuses others (3954). Loops stop after 10M iterations; a CALL of a
  procedure already running (the context's `procedureCallStackKey`) fails
  with 1456 past the session's max_sp_recursion_depth
  (`Session.maxSPRecursionDepth`), and calls nest at most 300 deep (unbounded recursion overflowed
  the Go stack and killed the process).
- **Events** — `pkg/query/event.go` parses CREATE/ALTER/DROP EVENT; the
  catalog stores `EventDef` (times resolved to UTC at creation, body text)
  under "event:" (`catalog_events.go`, saved/loaded with the catalog); the
  engine's `eventScheduler` (`pkg/engine/events.go`, started with the job
  scheduler, stopped in Close before db.mu) runs due bodies every second
  like a procedure body in a session of the creator's zone
  (`eventDue`, `latestEventSlot`); last runs persist with the next save.
  A run records its time on the current definition
  (`Catalog.RecordEventRun`), never by writing back the copy it read: an
  ALTER EVENT made while the body ran was undone.
- **Stored procedures** — a body is BEGIN ... END or one statement, after
  optional characteristics (`skipRoutineCharacteristics`). Parameters and
  variables are substituted as literals into a deep copy of each
  statement (`catalog.BindRoutineVariables`: every unqualified Identifier
  in an Expression slot naming one is replaced, reflection walk), so
  subqueries, derived tables, JOIN conditions and INSERT ... SELECT see
  them too. Names are case-insensitive and win over same-named columns,
  as in MySQL; qualified references stay columns.
- **Multi-table DELETE/UPDATE** — `DeleteStmt.Joins` keeps each JOIN's
  type and ON condition (the joined tables are also in `Using`). The join
  only finds the target rows: `joinedDeleteAsSingle` and
  `updateWithJoinLocked` run it as a SELECT of the target's columns (plus
  the sources' for SET), then hand a single-table DELETE/UPDATE to
  `deleteLocked`/`updateLocked` whose WHERE (and SET values) are
  `query.PredicateFunc`s matching rows by their full values
  (`rowKeyForDedup`), with `pk IN (...)` added for a single-column PK.
  A multi-table UPDATE (`SetClause.Table` names another joined table) and
  DELETE (`DeleteStmt.ExtraTargets`) build one single-table statement per
  table from the same join result (`joinedUpdateAsSingle`,
  `joinedDeleteFor`) before running any of them. The targets may name
  any FROM table; when the first FROM table is only joined
  (`DELETE b FROM a, b`), `DeleteStmt.KeepFrom` is set and only
  `ExtraTargets` are deleted from. Every target needs the DELETE privilege
  (`query.RequiredTableAccess`).
  Never write rows from a join path directly: the single-table paths own
  buffering, undo, constraints, triggers and RLS. After the join, a SET
  target qualified by a table lacking it is 1054 'tbl.col' and a SET
  value's bare name two tables have 1052 'field list'
  (`checkAmbiguousSetValues`). A SET value or INSERT ... SELECT item
  that is a plain VARCHAR (or VARBINARY) column of the target's kind and
  character set is MySQL's field-to-field copy: too long, it is 1265
  "Data truncated" rather than 1406 (`catalog_field_copy.go`,
  `bindFieldCopies` from `updateLocked`, `scanUpdateEntries`,
  `updateWithJoinLocked` and both INSERT paths, read in
  `enforceColumnTypes`).
- **UPDATE SET order and DEFAULT** — in a session with
  `SetSequentialUpdateSet` (the MySQL protocol's; bound per statement by
  `catalog.BindSequentialUpdateSet`) a single-table UPDATE evaluates its
  SET items over the row being updated, earlier assignments applied
  (`sequentialSetRow`, MySQL's left-to-right rule); the engine API keeps
  the standard rule (SET a = b, b = a swaps), and a multi-table UPDATE's
  `PredicateFunc` values read the stored row. `SET c = DEFAULT`,
  `DEFAULT(col)` (also inside INSERT VALUES expressions,
  `valuesUseDefaultCall`) and ODKU `c = DEFAULT` are replaced by the column's
  default expression before execution (`resolveDefaultValues`,
  `pkg/engine/default_values.go`; 1364 for NOT NULL without one; a NOT
  NULL ENUM's is its first member, `catalog.EnumImplicitDefault`), and
  DEFAULT(col) in a single-table SELECT by `resolveSelectDefaults` (from
  `executeSelect`; 3773 for an expression default).
  Expression defaults naming columns are evaluated over the row after the
  INSERT's explicit values (`defaultReadsColumns`) and per row in the ADD
  COLUMN backfill; CTAS copies plain columns' defaults
  (`ctasColumnDefault`).
- **Huge LIMIT/OFFSET literals** — an integer literal past 2^62
  (`LIMIT 18446744073709551615`) is capped by the parser
  (`capRowCountLiteral`), so sums of LIMIT and OFFSET stay in range; a
  negative literal is a parse error (`Parser.rowCount`, MySQL's 1064).
- **UPDATE/DELETE ORDER BY and LIMIT** — `resolveDMLOrderLimit` turns
  LIMIT into a WHERE naming the picked rows (primary key values, or for a
  keyless table `LimitedRowsPredicate`, a counting `query.PredicateFunc`
  with `Stateful` set: probes that only look at a row, such as
  `storedRowMatches`, must skip it, `hasStatefulPredicate`). An UPDATE's
  ORDER BY stays on the statement and orders its rows before they are
  written (`orderUpdateEntries`; DELETE: `orderDeleteEntries`, so a
  self-referencing foreign key sees children deleted first); a UNIQUE value whose holder the WHERE
  also matches is checked at write time (`uniqueHolderUpdated`; the
  holder is the row the transaction's own writes left there,
  `uniqueKeyHolder`), where a
  pending delete of the key frees it. Without ORDER BY (and BEFORE UPDATE
  triggers) the scan checks unique index keys as each row's write will,
  in scan order (`updateSnapshot.scanOrder`, `statementRows`): a key an
  earlier row took or a later row still holds fails the row, as MySQL
  writes rows one by one. In MySQL sessions an UPDATE changing a
  primary or unique key reads and writes its rows in MySQL's index range
  order (`updateInReadOrder`: `rowPickOrder` as an ORDER BY marked
  `UpdateStmt.ReadOrder`, evaluated row by row in that order with the
  scan-order key checks, `orderedSetEvaluation`); MySQL's choice of a
  table scan for a range holding most rows is not followed.
- **Objects that depend on a table by name** — triggers, RLS state and
  policies, indexes, full-text indexes and foreign keys name their table.
  DROP TABLE/VIEW drops the triggers (`dropTriggersOnLocked`); RENAME
  TABLE moves triggers (rewriting the name after ON in their stored text,
  `renameTriggerTableSQL`), RLS (`renameRLSTableLocked`) and partition
  trees and tuple counters (`renamePartitionTreesLocked`); the rename undo
  calls the last two in reverse. RENAME TABLE of a view, as MySQL
  allows it (ALTER TABLE v RENAME stays 1347), is `Catalog.RenameView`
  (`executeRenameWithViews` runs a statement's renames in order, tables'
  as their own RENAME TABLE): the stored text's name is rewritten
  (`renameViewSQL`), and the creation time (`viewCreated`, TABLES'
  CREATE_TIME, kept by CREATE OR REPLACE and ALTER VIEW as in MySQL),
  creation character sets and INSTEAD OF triggers move with it. Loading
  skips a trigger whose table is missing rather than failing the open. A new object keyed by table name
  must be handled in all three places.
- **Histograms** — `ANALYZE TABLE t UPDATE|DROP HISTOGRAM ON ...`
  (`TableMaintenanceStmt.Histogram`, `parseHistogramClause`;
  `DB.histogramStatement`, `pkg/engine/table_maintenance.go`) build
  MySQL 8.4's histograms from the column's values
  (`catalog_histogram.go`: `BuildHistogram`, singleton when the buckets
  hold every distinct value, else equi-height by MySQL's
  FindBucketMaxValues port, `equiHeightBuckets`; strings base64 of their
  first 42 characters, `HistogramColumn` for the per-column refusals)
  and keep the JSON in `TableDef.Histograms`, persisted like DDL and read
  by information_schema.COLUMN_STATISTICS; MODIFY/CHANGE, RENAME COLUMN,
  DROP COLUMN and a single-column UNIQUE index drop it
  (`dropColumnHistogram`). The optimizer does not read them.
- **Table maintenance statements** — `ANALYZE/OPTIMIZE/CHECK/CHECKSUM/
  REPAIR TABLE` parse to `query.TableMaintenanceStmt` and run in
  `executeTableMaintenance` (`pkg/engine/table_maintenance.go`), which
  returns MySQL's result set (a missing table is reported in rows, not
  as an error). `Catalog.CheckTable` (`catalog_check_table.go`) rebuilds
  each index's expected entries (`collectIndexEntries`, shared with
  REINDEX, spilled past `indexEntryMemBytes`) with the table marked
  (`beginTableDDL`) under the shared catalog lock and compares them with
  the index tree, both read in key order (`compareIndexEntries`: +51 MB
  for 1M rows, was +307 MB; `TestCheckTableCountsDamageSpilled`); REPAIR goes through `execute` as REINDEX so it persists
  (answered with InnoDB's "doesn't support repair" note). CHECKSUM TABLE
  is MySQL's (`catalog_checksum.go`, `newChecksumLayout`): per row a
  CRC-32 of the null bytes (a deleted-row bit first unless a VARCHAR,
  BLOB-like column or ROW_FORMAT=DYNAMIC packs the record, unused bits
  set) and of each column in InnoDB's record format (integers and floats
  little-endian, DECIMAL as decimal2bin, DATETIME2/TIME2/TIMESTAMP2,
  CHAR padded to n * mbmaxlen bytes) or as its string (VARCHAR, TEXT/BLOB,
  JSON, spatial, BIT); a NULL column hashes its literal DEFAULT or the
  type's zero value; the table's checksum is the rows' 32-bit sum.
- **Single-process ownership** — `storage.OpenDisk` takes an exclusive lock
  (`flock` / `LockFileEx`) on the data file for the life of the handle; a
  second opener, in this or another process, fails with "database file is
  locked by another process". Tools must go through the running server rather
  than open its files.
- **Tree checksums** — every table/index tree root carries a CRC-32C of the
  tree's serialized entries (root formats v1c and v2, `treeChecksum`,
  `pkg/btree/btree.go`), verified on every load, so damaged data pages fail
  with `btree.ErrTreeChecksum` instead of returning changed rows. Roots
  written before checksums (legacy v1) still open and are upgraded on their
  next flush. The meta page and WAL records have their own CRCs.
- **Free pages** — the buffer pool keeps a free list that `NewPage` uses
  before growing the file: a tree releases the overflow/directory pages a
  successful flush stopped referencing (`releaseUnusedPagesLocked`), and on
  open `DB.reclaimUnreferencedPages` frees every page no loaded tree
  references (`Catalog.ReferencedPages`). A committed DROP TABLE/INDEX
  frees its paged trees once every statement and transaction that may
  still hold them has ended (`catalog_dropped_tree_pages.go`: readers
  counted in two phases, `EnterTreeReader`/`ExitTreeReader`; the engine
  counts every `Exec`/`Query`/`execute`/`query` (`tree_readers.go`),
  catalog transactions count from BEGIN to `putTxnState`, and catalog
  code that reads trees without c.mu outside a statement (VACUUM,
  ANALYZE, the tombstone count) counts itself: a new such path must too).
  A DROP in a transaction queues them at COMMIT from its undo entry
  (`undoEntry.freesTrees`; a rename's undoDropIndex keeps a live tree;
  a partitioned table's partition trees leave `tableTrees` with it,
  `undoEntry.partTrees`, as they do when its CREATE is rolled back);
  temporary tables are freed at DROP. The file never
  shrinks. Reusing a page before the next checkpoint is crash-safe because
  the rollback journal restores the last consistent image.
- **VACUUM deletes in place** — it removes expired tombstones from the
  existing tree (`vacuumTree`, each key under its commit lock and only
  if unchanged), holding `c.mu` shared. Autovacuum picks tables by dead
  tuples over the trees' key counts (`deadTupleRatioLocked`); commits count
  the tombstones they write (`noteCommittedTombstones`), the direct DELETE
  path counts its own, and `CountDeadTuples` recounts them on open; the
  counts are keyed by table name and reset at CREATE TABLE
  (`resetTupleCounts`). A new
  path that writes tombstones must count them, or they are never vacuumed. Never swap a table or index tree for a new one while
  transactions may hold it: their COMMIT applies to the tree they cached.
- **Paged trees (the default)** — `NewBTree` creates a B+tree of node
  pages unless `COBALTDB_PAGED_TREES=0` / `btree.SetPagedTrees(false)`; a
  legacy tree opened with paged trees on is converted in place
  (`convertLegacyTree`: entries read, root page rewritten as the paged
  header, old pages freed, entries bulk-inserted) and `ensureRegistry`
  then creates the registry (pkg/btree's TestMain keeps the in-memory
  implementation for its own tests). Paged trees
  (`pkg/btree/paged_node.go`, `paged_tree.go`, `paged_api.go`;
  docs/PAGED_STORAGE_PLAN.md): every `BTree` method dispatches to it when
  `BTree.paged` is set (`btree_paged.go`, which also holds its snapshot
  history `phist` and the batch iterator of `ScanUnordered`), and a tree
  whose header page has the paged magic opens as one. A delete rebalances
  an underfull node by merging it with a sibling or, when the two do not
  fit one page, by sharing their cells (`mergeStep`, `redistribute`);
  first() and last() still step over empty leaves
  (`TestPagedTreeScansSkipEmptyEdgeLeaves`). Snapshot reads of a paged tree (Scan, ScanUnordered,
  CopyUnordered, ForEachLocked) go through `pagedSnapshotIterator`, a batch
  at a time with `phist` overrides and the snapshot's deleted keys; never
  copy a whole range for a snapshot. Its pages set
  `storage.PageFlagChecksum` (the buffer pool seals and verifies a CRC-32C
  trailer, `page_checksum.go`). Writes hold `storage.HoldPageWrites`;
  `flushConsistentImage` (WAL checkpoints, WAL-less DDL) holds
  `PausePageWrites` around FlushDirty + CommitJournal. Every read or write
  error but ErrKeyNotFound is counted on the pool
  (`storage.BufferPool.NoteFault`, `pool_faults.go`), and
  `DB.execute`/`DB.query` fail a statement during which the count changed
  (`failOnStorageFault`): catalog code often reads any Get error as a
  missing key. Code run at open must not read table data (an open of a
  large database would read all of it): the tombstone count runs in the
  background (`CountDeadTuplesUntil`, `waitDeadTupleCount`). A paged
  tree's `Scan` is a batch iterator (`pagedBatchIterator`, re-seeking
  after the last key: no copy, so `atomicScanTree` marks such reads raw);
  a value kept from it must be copied (values share 16 KiB arena blocks).
  Grouped aggregates prefilter by a WHERE that is safe to evaluate twice
  (`wherePrefilterSafe`, `effectiveTableDataWhere`,
  `catalog_where_prefilter.go`) and build groups from a copy of the
  statement without it. Streamable GROUP BYs (`groupByStreamable`:
  plain COUNT/SUM/AVG/MIN/MAX and first-row values, also inside select
  item expressions: each call is a folder column of its own after the
  select columns, `withEmbeddedAggregates`, `catalog_group_embedded.go`,
  replaced by its result and evaluated over the first row,
  `embeddedAggregateValue`, on the table and join paths; not partitioned,
  foreign or AS OF; read backward, `groupsReadBackward`, only when
  `backwardFoldable`: the rows are fed forward, the last one met is the
  first row, a later equal MIN/MAX value wins, in memory and in
  `mergeState`, and held rows are reversed, `groupFolder.backward`)
  accumulate instead
  (`catalog_group_stream.go`: `streamTableValues` merges the
  transaction's writes in key order, each batch goes through
  `buildGroupByGroups`, `groupState` keeps of the first row only the
  columns read, `firstRowColumns`, packed in column order
  (`groupFolder.kept`; read it through `groupFolder.firstRow`, which puts
  them back in place), detached from the scan's bytes,
  `detachValue`; a text value the group's key holds takes the key's
  bytes, `detachValueWithin`; `TestGroupFirstRowHoldsKeptColumns`); `TestGroupStreamingMatchesFullPass` compares it with
  the full pass. DISTINCT aggregates keep a set of value keys per group
  (`groupAccMore.seen`, first value met counts) and GROUP_CONCAT without
  DISTINCT/ORDER BY its parts, none after the one passing the bound
  group_concat_max_len (`groupAccMore.cut`; SUM/AVG state is
  `groupAcc.sum`, both behind pointers, and accumulators are found by
  `aggregateIndexes`); a single-table GROUP_CONCAT with ORDER BY or
  DISTINCT (`heldAggregate`; inside select items too, not in grouped
  joins: `streamableAggregates`' held) holds per group, in one flat slice, only the
  columns its argument, ORDER BY and separator read
  (`groupFolder.heldCols`, `appendHeld`), and its value is computed from
  them by the full pass's code (`finishHeld`, `groupAggregateValue`) when
  the group's row is made (`HeldGroupValues`; spilled with their group
  and appended in run order by `mergeState`, not DISTINCT-spilled,
  `distinctAccs`); single-table streamed groups get first-row groups
  only for `groupsSortedByKey` (`firstRowGroups`), and
  `groupStateResultRows` drops each state as it makes its row. When
  every aggregate merges exactly (COUNT, MIN/MAX, GROUP_CONCAT, SUM/AVG
  of an integer or DECIMAL scale <= 15 column, `exactSumColumn`;
  DISTINCT ones but GROUP_CONCAT too: their value sets go with each run
  as a run of (group, accumulator, value key, value) sorted, the groups'
  DISTINCT counts are dropped and counted again from the merged value
  runs as the group merge reaches each group, `distinctSets`,
  `foldDistinct`, `catalog_group_distinct_spill.go`; with a spill DISTINCT
  SUM/AVG keep values by key, `groupAccMore.vals`) the groups held past
  `groupSpillBytes` (32 MiB,
  `COBALTDB_GROUP_SPILL_BYTES`) go to a scratch file as a run sorted by
  key (`groupSpill`, `catalog_group_spill.go`), merged at the end
  (`spilledGroupResultRows`: the earliest run's state keeps the first
  row and MIN/MAX ties, later ones merge in run order,
  `groupFolder.mergeState`, `sumAccumulator.merge`; result rows put back
  in first-appearance order, `groupState.seq`, or by key for
  `groupsSortedByKey`; with LIMIT and no DISTINCT only the first LIMIT +
  OFFSET rows by ORDER BY, ties by group order, are kept, `groupTopN`,
  ordered by `groupRowOrder`, which `applyGroupByOrderBy` uses too);
  `TestGroupBySpillsToScratch`. A nested statement's bound sink (an
  outer query reading a derived table row by row) takes streamed groups'
  result rows a batch at a time when nothing processes them afterwards
  (no ORDER BY, DISTINCT, LIMIT/OFFSET, windows or hidden columns;
  `emit` in selectLockedInternal, `computeAggregatesOrdered`,
  `catalog_group_emit.go`; grouped joins too, through
  `executeSelectWithJoinAndGroupBy`'s emit into `streamedJoinGroupResult`): spilled groups are put in their order by an
  external sort of each row plus its placement keys (`placementSort`;
  not for groups sorted by expression key values, whose error falls back
  to first appearance); `TestDerivedGroupedRowsStream`. A top-level
  statement's client sink takes them the same way through a `rowSpool`
  replayed after the lock is released (`groupEmitTarget`,
  `keepGroupSpool`; `SetGroupResultStreaming`), and the engine reads such
  a statement without WHERE once on a snapshot, no probe (`groupExport`,
  like `joinExport`); with a WHERE the probe keeps the grouped rows in
  a spool (`BindRowSinkProbeKeeping`, `catalog.KeptRows`, handed over by
  `replayRowSpool` instead of replayed) and the engine sends them once
  `consistentRead` accepts the probe (`streamSink.sendKept`; a rerun
  drops them; only the top-level probe keeps, `streamSink.keep`, not a
  UNION's branch probes); `TestGroupedResultsStream`,
  `TestGroupProbeKeptRows`. A `rowSpool` holds its
  first `spoolMemRows` rows in memory and makes its file only past them. An outer query over a derived table or
  a view evaluated as one (no joins) reads the derived rows a batch at a
  time when it takes them row by row (`streamOuterQuery`,
  `catalog_derived_stream.go`, `outerStreamShape`: no HAVING, DISTINCT,
  ORDER BY or windows, and aggregates only as plain COUNT/SUM/AVG/MIN/MAX
  items without DISTINCT/FILTER): the derived SELECT runs with a row sink
  (`eachSelectBatch`), aggregates (grouped or not) fold the rows passing
  the WHERE into their groups by `computeViewAggregateValue`'s rules
  (`outerFolder`, `catalog_derived_aggregate.go`: a first row per group
  for the other items, groups in first-appearance order, keys by
  `outerGroupKey`, shared with `applyOuterQueryAggregates`), a projection runs `applyOuterQuery`
  per batch with OFFSET/LIMIT across batches (`errDerivedEnough` stops the
  derived statement) and forwards to the outer statement's sink
  (`sinkTarget`, shared with `streamJoin`: direct, or a client's spool).
  Sink bindings put back the binding they replaced (`bindRowSink`), or a
  nested binding lost the outer one's spool; `TestDerivedResultsStream`
  (`SetDerivedStreaming`, `DerivedStreamedBatches`). A derived UNION
  [ALL] without its own ORDER BY/LIMIT/OFFSET (`unionStreamable`) is read
  so too (`eachUnionBatch`, `catalog_union_spill.go`): `unionMerge`
  (`catalog_union_stream.go`, shared with the held `unionDistinct`)
  holds the left rows (`unionHold`: memory, then a scratch-file
  `rowSpool` past `unionSpillBytes`, 32 MiB, `COBALTDB_UNION_SPILL_BYTES`)
  until the right side's first rows settle `textSetOpSides`'
  conversions, and UNION drops repeats by key (`keyDedupe`: a hash per
  key in memory, the keys in a log moved to a scratch file past the
  budget, read back to confirm); `TestDerivedUnionStreams`
  (`SetUnionSpillBytes`, `UnionSpillCount`). INTERSECT and EXCEPT [ALL]
  (derived, held or read a batch at a time) go through `eachSetOpBatch`
  (`catalog_set_op_stream.go`): the left rows are held the same way, the
  right rows only as `keyDedupe` keys with a count each, and the left
  rows then go out in their order, looked up by key (a passed EXCEPT
  row's key enters the set; `TestDerivedSetOpsStream`). The ALL forms
  follow MySQL 8.4's order instead: each distinct left key's first row,
  in first-appearance order, min(left, right) or left - right times
  (`allCounts`; held derived ones in `executeCTEUnion`, top-level ones
  `allSetOpRows`, `pkg/engine/set_op_dedupe.go`;
  `TestSetOpAllOrderMatchesMySQL`). Join reads screen each base table by the conditions
  over it alone (`joinTableFilters`, `catalog_join_pushdown.go`: WHERE
  conjuncts over the main or an inner-joined table, ON conjuncts over the
  join's own table; no RIGHT/FULL joins or AS OF), quietly
  (`quietRowFilter`: a row raising an error, warning or conversion error is
  kept; the WHERE and ON keep every conjunct), in the scan
  (`loadMainTableRowsFiltered`, `resolveJoinTable` streaming
  `streamTableValues`) and on the index paths (`joinedRows`,
  `joinTableRows`). A plain main table is read in batches of 4096 rows
  (`joinedRows`, `catalog_join_batch.go`: each batch through the join
  chain, `joinChainRows` / `executeJoinChainForGroupBy`, and the WHERE;
  tables read whole are kept in `joinRightCache`, only the columns the
  statement names anywhere (`joinReadColumns`, `catalog_join_columns.go`:
  a star outside subqueries, NATURAL/USING or a PredicateFunc keeps all),
  with their hash table, joined-side values and distinct counts
  (`joinHashMemo`, keyed by `joinHashSpec`; buckets are 64-bit key hashes
  chained per row, `joinHashTable`, every pair confirmed by value); a
  batch is joined in parts of about `joinPartRows` joined rows
  (`joinSplit`, by the rows per main row so far); LIMIT + OFFSET stops it,
  `joinRowsWanted`; no RIGHT/FULL joins or AS OF); a table read whole
  past `joinSpillBytes` (64 MiB, `COBALTDB_JOIN_SPILL_BYTES`, 0 = never)
  goes to a scratch file (`catalog_join_spill.go`: `joinHold`, base
  tables of INNER/LEFT/CROSS joins only), and each pass joins the left
  rows to it a part at a time as INNER joins recording each row's left
  row (`executeJoinPassTracked`), merged in left row order with LEFT
  padding (`executeSpilledJoinPass`); the main table is then joined in
  blocks of its read columns sized by bytes, joined rows included
  (`outPerMain`; at least a `joinSplit` part, and parts hold at least
  `joinSpillMinPart` rows: one-row blocks or parts made it quadratic),
  so the file is read once per block: a join of two tables both past the
  budget reads it several times (1M x 1M: 438 -> 367 MB, 5.9 -> 8.3 s;
  `TestJoinSpillMatchesHeldJoin`, `SetJoinSpillBytes`, `JoinSpillCount`;
  `COBALTDB_JOIN_SPILL_BYTES=1` spills every such join): every join pass must
  emit rows left row by left row, or batching changes row order.
  Grouped joins with streamable aggregates fold each batch into their
  groups (`streamJoinGroups`, `catalog_join_group_stream.go`, on
  `eachJoinedBatch`; `groupFolder` is shared with single-table
  streaming; each group keeps its first joined row, detached, with only
  the columns whose names the non-aggregate items, HAVING or GROUP BY
  mention, the others NULL: `joinFirstRowColumns`, which keeps all for a
  star, NATURAL/USING or a name it cannot place; `JoinGroupsPruned`,
  `TestGroupStreamingMatchesFullPass`). The streamed branch of
  `executeSelectWithJoinAndGroupBy` is `streamedJoinGroupResult` (group
  order, HAVING, the empty-input row, `joinEmptyAggregateRows`), and its
  groups spill like single-table ones (`newGroupSpillFor`, exact sums of
  the joined column; merged by `mergeSpilledGroups`, shared with
  `spilledGroupResultRows`; no top-N cut with windows over the groups,
  `hasGroupWindows`). Hidden ORDER BY expressions of grouped queries are
  flagged `hasEmbeddedAgg` aggregate or not; one without aggregates,
  windows, subqueries or assignments (`plainGroupItem`) streams, read
  from the first row (`withEmbeddedAggregates`).
  `TestJoinPushdownMatchesUnscreenedJoin` compares both with
  `SetJoinPushdown(false)` and `SetJoinBatching(false)`. `BTree.GetMany` reads
  keys the same way (`getMany`, also as of a bound snapshot, `pagedGetMany`: keys a later write replaced come from the history, the rest through the leaf cursor; scanTableRows' index candidates, a chunk
  at a time through `multiGetter`). `PutBatch` writes
  through a leaf cursor (`putCursor`, `descendBounded`): a key at or past
  the one its leaf was found for and below the leaf's bound goes there
  without a descent; a split drops the cursor. An append
  to the rightmost leaf splits off only the new entry (`put`'s
  appending, and the matching internal split). A new database of paged trees keeps a tree registry (a
  paged tree named by the meta page's `RegistryID`, `btree/registry.go`:
  `NewBTree` registers each paged tree of its pool) and a persistent free
  list (`storage/free_list.go`: written into the image by
  `flushConsistentImage`, or `PersistFreeList` when a WAL-less database
  closes; any code that ends a journal epoch must write it too). Open
  (`reclaimWithRegistry`) reads the list and frees registered trees the
  catalog does not reference (`Catalog.ReferencedRoots`: a new kind of
  persistent tree must be listed there and in `ReferencedPages`, or it is
  freed as dropped); databases with legacy trees still walk every tree.
  Transient trees (`btree.NewTransientBTree`, FDW scans) take no page.
- **Legacy in-memory trees (`COBALTDB_PAGED_TREES=0`, pkg/btree's own
  tests)** — the notes below describe only this implementation; paged
  trees (the default, above) have no such limits. Each
  tree is persisted as one blob. Small trees list their data pages in the root
  page (format v1c, up to ~4 MiB); larger trees switch to root format v2, where
  the root lists directory pages that list the data pages (`writeV2Locked`,
  `readSerialized`, `pkg/btree/btree.go`). Every flush still rewrites the
  whole tree and the tree lives in memory, so very large tables are slow to
  checkpoint/COMMIT; a real paged storage engine is the long-term fix
  (`security-report/ROUND-3.md` §7). Trees have no memory limit by
  default (`btree.DefaultMemoryLimit` 0): eviction reloads the whole tree
  to read or flush evicted keys, so a limit on a large tree is a
  performance cliff, not a memory bound. LRU lists exist only on trees
  with a limit (`BTree.lruOn`, `enableLRU`). Measured: 1M rows of ~150
  bytes take ~500 MB of heap, 2M insert in 40 s, a checkpoint rewrites
  each tree (~5 s at 2M rows, without stopping writes). A flush
  serializes shard by shard under each shard's read lock (`flushLocked`).
- **Hot backup defers schema DDL** — while a hot backup copies the file,
  schema DDL waits for the copy to end (`waitForHotBackup`,
  `hot_backup_wait.go`; up to `hotBackupDDLWait`, then
  `ErrHotBackupInProgress`, sent as 1205, or the statement's context ends
  it), as MySQL's DDL waits for its backup lock, and `persistSchema` takes
  `backupMu`, so a DDL that began before the backup waits there instead of
  failing with "page flushing is suspended" after its change went live.
  Explicit pool flushes return `storage.ErrFlushSuspended` meanwhile,
  because persisting the schema mid-copy produced backups that verified but
  could not be opened. Encrypted backups carry the
  KDF salt in their metadata and restore it alongside the data file.

## Security Features
- TLS support for connections: the native wire protocol and the MySQL
  protocol (`MySQLServer.SetTLSConfig`; `CLIENT_SSL` upgrade in
  `readHandshakeResponse`). With `-tls`, MySQL clients must upgrade unless
  `-allow-cleartext-auth` is set. Without `-tls` the MySQL protocol offers optional TLS
  with a self-signed certificate in the data directory
  (`-mysql-auto-tls`, `MySQLServerComponent.autoTLSConfig`), like MySQL's
  auto_generate_certs.
- Failed database: a failed WAL (`WAL.Failure`, reported by
  `DB.HealthCheck`) makes `/health`, `/ready` and `/healthz` answer 503,
  and `ProductionServer.watchDatabase` stops the server so `main` exits 1
  for its supervisor (`ProductionConfig.KeepRunningOnDatabaseFailure`
  keeps it up); failing checkpoints are a `/healthz` warning
  (`DB.CheckpointWarning`).
- Shutdown: `Lifecycle.Stop` drains components implementing
  `server.Drainer` up to `-drain-timeout` (waiting the timeout out only
  when none does). `MySQLServer.Drain` (`mysql_drain.go`) closes the
  listener and idle connections (`drainState`: a command is entered after
  its packet is read and left after the response is flushed) and waits for
  busy ones; `MySQLServer.Close` cancels statements still running.
- Idle MySQL connections are closed after wait_timeout
  (`MySQLServer.SetWaitTimeout`, `-mysql-wait-timeout`, default 8 hours like
  MySQL; reported as `@@wait_timeout`). Pools keep idle connections, so do
  not shorten the default.
- Server logging: the standard library log goes through the "stdlib"
  component (`configureServerLogging`), whose writer logs a line starting
  with WARNING/[SECURITY WARNING] at WARN and ERROR/FATAL at ERROR
  (`stdlibLineLevel`, `pkg/logger`); startup failures use `fatalf`
  (`cmd/cobaltdb-server/fatal_log.go`: ERROR, exit 1), never log.Fatalf,
  which logged them at INFO.
- `-pprof-addr` (`cmd/cobaltdb-server/pprof.go`) serves runtime profiles
  on a loopback address only; use it for heap profiles under load.
- `-memory-limit` / `[server] memory_limit` (`memory_limit.go`,
  `parseMemoryLimit`: bytes or K/M/G/T, 1024-based, at least 64M) sets
  `debug.SetMemoryLimit`; peak RSS of a large query is otherwise about
  twice its live heap (GOGC 100). Compare memory work by live heap
  (pprof inuse) as well as VmHWM. Without either (or GOMEMLIMIT) a
  server in a cgroup with a memory limit takes 90% of the smallest limit
  of its cgroup and its ancestors (`cgroup_memory_limit.go`,
  `cgroupMemoryLimit`; `configFileValues.MemoryLimitSet` tells
  memory_limit = 0, which turns it off, from an absent key).
- `-memory-return` / `[server] memory_return` (`memory_return.go`, on by
  default): every 10 s, when no GC ran since the last check and the heap
  grew past 1.5x its size after the last return plus 64 MiB, the server
  calls `debug.FreeOSMemory`, so an idle server gives back what a large
  statement left (without it RSS stayed up until the runtime's
  two-minute forced GC).
- Prepared statements (MySQL protocol): up to 65,535 placeholders each
  (1390 past it) and 16,382 per connection (`maxMySQLPreparedParams`,
  `maxMySQLPreparedStmts`; 1461).
- MySQL statement size: `MySQLServer.SetMaxAllowedPacket`
  (`-mysql-max-allowed-packet`, `[mysql] max_allowed_packet`, default 64
  MiB) bounds COM_QUERY/PREPARE/EXECUTE; a larger command is drained and
  answered with error 1153. The parser has its own caps
  (`maxSQLInputBytes` 64 MiB, `maxSQLTokens` 4M, `maxParserListItems`
  1M). A result row must fit one 16 MiB packet: row writers number one
  packet per row (`mysqlRowValueTooLarge`).
- `COM_CHANGE_USER` (`mysql_change_user.go`) re-runs `authenticate` with
  the connection's original scramble, then resets the session like
  COM_RESET_CONNECTION; `setSessionUser` gives the session `@@current_user`
  and `@@session_user`, which `CURRENT_USER`/`USER()` read at parse time.
  `COM_SET_OPTION` toggles the connection's multi-statement capability.
- Affected rows: `Result.RowsAffected` of an UPDATE counts matched rows;
  the catalog adds changed rows to a counter passed with
  `catalog.WithChangedRowsCounter` (`Result.ChangedRows()`). The MySQL
  protocol sends changed rows to clients without CLIENT_FOUND_ROWS
  (`affectedRows`; `Session.SetReportChangedRows` for ROW_COUNT()) and the
  UPDATE info "Rows matched: m  Changed: c  Warnings: 0", always as a
  length-encoded string (MySQL's net_send_ok; Connector/J fails on an EOF
  string).
  Multi-row INSERT/REPLACE, INSERT ... SELECT and DDL that copies or
  indexes rows send "Records: n  Duplicates: d  Warnings: w"
  (`Result.RecordsInfo`; INSERTs from `setInsertInfo` with the rows
  `catalog.WithInsertRecords` counts, DDL from `recordsInfoFor`,
  `records_info.go`: an ALTER `alterCopies` decides copies the table
  reports its rows as affected).
- MySQL `SHOW GRANTS [FOR user]` and `SHOW CREATE USER` (no password
  hash: accounts keep Argon2id hashes) are answered by the protocol from
  the authenticator's accounts (`mysql_show_grants.go`; the engine's answer,
  full privileges, serves servers without authentication).
- MySQL `KILL [QUERY | CONNECTION] id` and `SHOW [FULL] PROCESSLIST` are
  answered by the protocol (`pkg/protocol/mysql_kill.go`) from the
  server's authenticated connections (`MySQLServer.sessions`,
  `clientActivity`); `queryContext` records each statement's cancel
  function. Non-admins see and kill only their own connections.
- DECIMAL results: `declaredHint` maps DECIMAL(p,s) to a `DECIMAL(p,s)`
  hint, the MySQL protocol declares NEWDECIMAL with scale s and
  `formatDecimals` (`mysql_decimal.go`) writes each value with s digits,
  in text and binary results (cursor scales in `stmtCursor.scales`):
  a float64's shortest text padded or rounded half away from zero
  (`query.DecimalFloatText`; `query.RoundFloatDecimal` for values). Never
  round f * 10^s: past ~2^50 the product carries f's binary error (4288.1
  at DECIMAL(32,12) printed 4288.100000000001).
  Expressions get a DECIMAL hint too (`decimalScale`, `result_types.go`):
  MySQL's result scale for + - * / (division adds 4, even of integers),
  SUM (also of integers), AVG (+4), MIN/MAX/ABS, ROUND(x, n), COALESCE,
  window aggregates and scalar subqueries (also as operands,
  `scalarSubqueryType`), when an operand is a DECIMAL
  column or a literal with a decimal point; IF/CASE are left alone (MySQL
  prints each row's branch with its own scale: a select-item IF/CASE,
  marked `ScaledResult` by the parser, `markScaledResult`, returns a
  DECIMAL branch's float as a Decimal with the branch's scale,
  `scaledBranchValue`, unless a branch is DOUBLE; in a set operation
  branch IFNULL/COALESCE items are marked too and every such item is
  `SetOpItem`, `markSetOpBranchItems`: a DECIMAL of its widest branch
  (`sameScaleBranches`), its values written into a string column as
  they are and taken back as numbers in other columns,
  `catalog.SetOpScaledItem`/`UnscaledBranchValue`, or a UNION kept
  -3.50 and -3.5 apart; an IF/CASE argument of
  a string function in `decimalTextFunctions` is marked too and keeps its
  branch's scale next to a DOUBLE branch, `markBranchText`, as MySQL's
  val_str reads the branch) unless every non-NULL
  branch has one DECIMAL scale (`sameScaleBranches`), and as the argument
  of SUM/AVG/MIN/MAX the widest branch gives the scale
  (`aggregateArgScale`). A DECIMAL branch of an IF/CASE/COALESCE/IFNULL with a
  string literal branch evaluates to its text with its scale
  (`stringTypedBranchValue`, `pkg/query/decimal_text.go`): the result is a
  string in MySQL. A string function or a nested IF/IFNULL/COALESCE/
  NULLIF/CASE with a string branch counts as a string branch
  (`textTypedBranch`), and so does a CHAR/VARCHAR/TEXT/ENUM/SET column
  (`query.TextColumnEvaluator`, `stringTypedBranch`).
  JSON results (JSON columns, JSON-returning functions, `->`) are typed
  JSON and their values rewritten to MySQL's canonical text
  (`formatJSONValues`, `pkg/protocol/mysql_json.go`); the engine keeps JSON
  as stored, so the embedded API is unchanged.
  JSON column values are stored in MySQL's canonical form
  (`canonicalJSONText`, `normalizeJSONNumbers`, in `checkJSONColumnValue`).
  In MySQL sessions a number written to one is 3140 ("not a JSON text,
  may need CAST") when its expression is numeric by syntax
  (`refuseJSONNumber`, `catalog_json_number_write.go`: literals, numeric
  columns, arithmetic, non-JSON functions; IF/COALESCE/MIN/CASE/... pass
  their value arguments' type, `numericResultArgs`, placeholders by their bound value's Go type: numbers and booleans refused, strings accepted; a scalar subquery by its
  item, `subqueryItemColumn`), and so is a temporal function's value or
  a subquery of a temporal column (a temporal column itself is its text,
  parsed); a binary string (hex literal, _binary, CAST AS BINARY, binary
  column, `binarySyntax`) is 3144; INSERT ... SELECT rows wrap accepted
  numbers in CAST AS JSON and write refused values as literals the VALUES
  path refuses again (`insertSelectRows.row`, `refusedJSONExpr`).
  JSON-returning functions give MySQL's layout too (`query.MySQLJSONLayout`
  over `jsonLayoutFunctions` in `FunctionCall.Evaluate`, and the JSON
  aggregates): separators and key order only, numbers as written.
  JSON_VALUE's path is a string literal (1064 otherwise, as MySQL's
  grammar has it); its RETURNING/ON EMPTY/ON ERROR clauses parse into a
  seven-argument call (`pkg/query/json_value_clauses.go`, evaluated by
  `evalJSONValueClauses`; typed through `query.JSONValueReturning`), so
  walkers and stored text treat it as an ordinary call. JSON functions
  that read a document get extracted strings as JSON text
  (`jsonDocumentArguments`); in MySQL sessions a document argument
  typed a number or date by its syntax is 3146 and JSON_QUOTE/UNQUOTE
  of one 3064 (`CheckJSONArguments`, `query.JSONArgumentChecker`).
  `->`/`->>` follow any column reference, qualified ones too
  (`Parser.jsonPathAfter`). An extraction written to a DATE/DATETIME/
  TIME column is its string's text, else 3156 (`jsonTemporalColumnValue`,
  from `hexForColumn` and the INSERT ... SELECT conversion); one written to
  a numeric column is its number, true/false 1/0, else 3156
  (`jsonNumericColumnValue`; JSON text decoded by `decodedJSONValue`).
  JSON extractions (`->`, JSON_EXTRACT) are declared `jsonExtractDecl`:
  their Go string values are JSON strings, which the protocol quotes
  (`Rows.JSONStringColumns`, `formatJSONValues`); the canonical writer is
  `query.WriteMySQLJSON`. String functions (`jsonTextStringFunctions`) read
  such extractions as their JSON text (`jsonExtractionsAsText`: strings
  quoted, as MySQL's CONCAT(j->'$.k') gives '"v"'; HEX a number's text
  too, HEX(j->'$.k') of 1 is '31'). Comparisons, IN lists, conditions and ORDER BY
  of JSON operands the syntax shows (`->`, JSON_EXTRACT, JSON functions,
  CAST AS JSON; `query.JSONOperandKind`, `pkg/query/json_compare.go`)
  follow MySQL's JSON order; a JSON column counts next to another JSON
  operand, under NOT/AND/OR/XOR (`jsonColumnKind`) and, once some table
  has a JSON column (`Catalog.jsonColumns`, `JSONColumnsInUse`), next to
  any value in comparisons and IN lists (an IN list with a JSON column
  item compares every item as JSON, TRUE as JSON true: 1 IN (j, TRUE) is
  false, `jsonColumnListItem`, `jsonCompareKinds`; a DATE/DATETIME/TIME
  operand is a JSON temporal value ranked after every document,
  `jsonTemporal`: d >= j holds, and a binary string an opaque one ranked
  last, 0x41 >= j; also between the non-JSON items of a JSON IN list,
  `jsonTemporalOperand`: d IN (j, '2024-02-29 10:00:00') is false); MIN/MAX and hash-join keys do not.
  A JSON aggregate's result substitutes as CAST(text AS JSON)
  (`aggregateLiteral`; other values keep the call as their literal's
  `Source`, so MIN/MAX of a TIME column stay TIME-typed,
  `temporalExprBase`, `typedTemporalOperand`). An IN list with a JSON item compares each item as
  JSON (`jsonListItem`). ORDER BY and window ORDER BY of JSON values use
  MySQL's sort keys (`query.CompareJSONOperands`, `sortJSONValues`: arrays
  and objects by size only; base JSON columns via `columnJSONKind`, window
  peers by `query.JSONSortPeerKey`), while comparisons order objects by
  size, then members in MySQL's key order (`compareJSONObjects`);
  numbers compare as doubles except integers past 2^53, kept exact
  (`jsonBigInt`, `decodeJSONForCompare`);
  GROUP_CONCAT ORDER BY and MIN/MAX of whole documents do not follow it
  (MySQL sorts GROUP_CONCAT by the binary JSON). Derived/view/CTE columns that are JSON (base JSON
  columns, `query.JSONTypedSyntax` items) carry the `jsonResultMarker`
  collation, which `columnsWithCollations` turns into a JSON column, and
  JSON window functions and JSON scalar subqueries count as JSON-typed
  (`jsonTypedExpr`). A derived column of extractions (`j->'$.k'`,
  JSON_EXTRACT) carries `jsonExtractMarker` instead: a JSON column whose
  values are extracted ones (`ColumnDef.jsonExtracted`; a plain
  reference to a DECIMAL column carries `decimalMarker` + its declared
  type instead, so the derived column keeps its scale, and one to an
  UNSIGNED integer column `unsignedMarker`, so it stays unsigned, and one
  to a FLOAT/DOUBLE/REAL column or a DOUBLE expression `approxMarker`
  (a REAL column with the declared type: sums stay floating, FLOAT prints
  as a float); every marker
  starts with "\x00", `isResultMarker`;
  `query.JSONColumnKindEvaluator` reports kind 2), so the outer query
  compares it as JSON, and ORDER BY of such columns sorts in JSON order
  (`markOrderByJSON`, `selectColInfo.jsonKind`). JSON_STORAGE_SIZE follows MySQL's binary layout
  (`catalog_json_storage_size.go`).
  `->>` and JSON_UNQUOTE(JSON_EXTRACT()) (`FunctionCall.unquoteExtract`)
  return a number's written JSON text (`jsonExtractNumberText`); JSON
  values do not record MySQL's DECIMAL/DOUBLE number types.
  CAST(temporal AS JSON) is the value's JSON text (`temporalJSONText`,
  dates as is, times with six fractional digits; JSON_TYPE still reads
  them as STRING, JSON values carry no temporal types).
  JSON text nested past 100 arrays/objects is 3157 (`jsonTextTooDeep`,
  `json_depth_limit.go`: before JSON function dispatch on
  `jsonDocumentArgs` and JSON_VALID, in CAST AS JSON and JSON column
  writes; a syntax error before the limit wins).
  JSON text that does not parse gets RapidJSON's reason and position
  (`jsonSyntaxError`, `json_syntax_error.go`): JSON function errors are
  reworded at dispatch by function name (`jsonDocumentArgumentError`,
  `jsonDocumentArgs` lists each function's document arguments; add new
  JSON functions there), JSON columns through `jsonColumnTextError`
  (3140). JSON_VALUE without clauses is NULL ON ERROR; the clause form
  calls `JSON_VALUE_STRICT` so its ON ERROR clause sees the error.
  JSON_PRETTY writes MySQL's layout (`mysqlPrettyJSON`: keys by length
  then bytes, numbers as the document holds them; a JSON-typed argument
  arrives as `query.JSONText` and keeps DECIMAL scales, text is parsed
  first). A JSON aggregate substituted into its expression is
  `CastExpr.KeepJSON`, returned as written rather than parsed again.
  JSON_SCHEMA_VALID/VALIDATION_REPORT validate draft 4 schemas
  (`catalog_json_schema.go`, numbers kept as json.Number so 1.0 is no
  integer).
  JSON_SET/INSERT/REPLACE/ARRAY_APPEND/ARRAY_INSERT share `jsonModify`
  (MySQL's path rules; the document decoded by `jsonDocNumbers`, numbers
  kept as json.Number) and read their values like JSON_OBJECT's: a string
  is a JSON string (`jsonValueOf`), only JSON-typed values are documents.
  JSON_OBJECT/JSON_ARRAY (`embedJSONArguments`) and JSON_ARRAYAGG/
  JSON_OBJECTAGG (`evaluateJSONValueArg`) embed a JSON-typed argument
  (`query.jsonTypedExpr`: JSON-text functions, CAST AS JSON, JSON columns
  via `query.JSONColumnEvaluator`) as `query.JSONText`; other strings stay
  JSON strings, and DECIMAL-typed values keep their scale
  (`decimalJSONValue`, through `query.DecimalText`; not AVG; a DECIMAL
  division is evaluated again over exact decimals with MySQL's nine-digit
  words, truncated, `jsonExactDecimal` in `json_decimal_exact.go`:
  JSON_ARRAY(1/3) is [0.333333333]; integer columns and COUNT have scale
  0 next to a DECIMAL, `integerOperand`, so p * qty keeps p's scale), and
  DATETIME/TIMESTAMP/TIME-typed values get six fractional digits
  (`EvalContext.TemporalJSONValue`, typed by `temporalExprBase`, which
  `TemporalNumber` shares; aggregates substituted in grouped rows are
  not typed; GREATEST/LEAST with a non-temporal argument keep their own
  digits, JSON_ARRAY(GREATEST(d, 0)) has none); a Go bool from CASE/IF/IFNULL/COALESCE/
  NULLIF/GREATEST/LEAST is 1/0 there, `choosesValue`, as they are no
  boolean functions; an IF/CASE value takes its chosen
  DECIMAL branch's scale, `chosenBranchDecimalJSON`, and an IF/CASE/
  IFNULL/COALESCE of JSON values is JSON-typed, `jsonTypedExpr`). Scanned text is `catalog.StringBox`, so anything passed to
  json.Marshal must handle it (it has MarshalJSON).
- Column types: `ColumnDef.Type` is the storage class (INTEGER, TEXT, REAL,
  ...); `ColumnDef.SQLType` keeps the declared type (DATETIME(6),
  VARCHAR(255)), empty for older tables. information_schema reports it
  (`mysqlDeclaredColumnType`), and `DB.declaredResultTypes` attaches it to
  result columns that are plain column references (also through derived
  tables, CTEs and views with plain SELECT bodies, typed by their own result
  columns: `derivedResultSource`, `cteResultSources`; `SELECT *` of a
  derived table, the inlined form of a derived WITH body, or of a
  derived set operation through `starOfOneTable`; sources of unknown
  columns leave column references untyped but still type the rest,
  COUNT(*) included; views nest to depth
  16, `withViewDepth`); `*` over USING/NATURAL joins in MySQL's column order,
  `coalescedStarTypes`, to MIN/MAX of
  such a column (`minMaxColumnType`) and to CAST AS DATE/DATETIME/TIME;
  temporal functions, `d +/- INTERVAL` and COALESCE/IFNULL/IF/CASE over
  temporal values are declared `temporalDecl` (in number contexts IF/CASE
  read a temporal branch's number, IFNULL/COALESCE only without number
  branches, `branchTemporalBase`; over columns of one
  temporal type that type, ENUM/SET VARCHAR(n), `branchColumnType`, so a
  column of NULLs stays typed), and `ColumnTypeHints` picks
  DATE, DATETIME(fsp) or TIME(fsp) from their values (`temporalHint`), or,
  without values (views, empty CTAS, prepare probes), from MySQL's static
  type carried in the declaration (`temporalDeclFor`, `staticTemporalType`,
  `temporal_static_type.go`; test it with `isTemporalDecl`, never `==`);
  FLOAT(M,D)/DOUBLE(M,D) get a fixed-decimals hint, written with D digits
  in text results only (`textFloatScales`; go-sql-driver parses numeric
  text back into floats, so test the wire text at the protocol level);
  other FLOAT/DOUBLE columns are DOUBLE (also when NULL), BIGINT UNSIGNED
  carries the UNSIGNED flag (uint64 values past 2^63), and integer-bound
  placeholders count as integer operands for DECIMAL scales
  (`declaredResultTypesForArgs`; string arguments of placeholders in
  arithmetic with integer text become integers first, in `DB.execute`/
  `DB.query`, `numericStringParams`, as MySQL derives a parameter's type: other
  numeric texts, and any text next to a decimal literal or in ROUND/
  TRUNCATE/CAST AS SIGNED, become a query.Decimal typed DECIMAL(65,30),
  ABS/CEIL/FLOOR arguments a float64);
  spatial columns (POINT, GEOMETRY, ...) are binary (BLOB hint);
  YEAR columns get a YEAR hint (MYSQL_TYPE_YEAR, zero-filled to four
  digits in text results, `formatYears`; MIN/MAX only with GROUP BY,
  since MySQL's ungrouped MIN(y) has no ZEROFILL; YEAR() and CRC32 are
  INT UNSIGNED (MIN/MAX of YEAR() a YEAR without ZEROFILL on the wire,
  `yearAggDecl`, bigint unsigned in CTAS; LONGLONG when MySQL groups
  through a temporary table, `Catalog.GroupsThroughTemporaryTable`), `unsignedBranchesType`: DECIMAL(10,0) next to a signed
  branch for CRC32, int for YEAR(), bigint in IFNULL; MIN/MAX of an int
  expression is bigint);
  doubles convert to text through `query.MySQLDoubleText` (exponent form
  from 1e15 up unless digits follow the point, as MySQL; JSON doubles with `MySQLJSONDoubleText`,
  also for small and whole approximate values in `JSONArgument`; row
  decoders turn whole doubles into int64 only strictly inside +-1e15), while
  an integer literal past BIGINT is a DECIMAL (`query.BigIntegerLiteral`)
  and keeps its digits;
  derived set operations (and CTE set operation bodies,
  `cteResultSources`) are typed by `setOpResultSource` (branches'
  common type, `commonSetOpType`: CHAR/VARCHAR the longer length, NULL
  branches match any, an integer literal is BIGINT, so next to a DECIMAL
  the column is DECIMAL, counting the literal's own digits there and its
  text length beside a character type, `literalDigitsBesideDecimal`;
  a TIME beside a date DATETIME(fsp), FLOAT/DOUBLE by MySQL's merge,
  TEXT types beside character types the text type of the longest
  length at four bytes a character, temporal types beside character
  types strings of their display length (`temporalAsCharacter`), and
  numbers beside them too (`numberAsCharacter`), YEAR a four-digit
  integer (`yearBesideInteger`),
  integers of different signedness the smallest signed type holding
  both, `integerTypeLevel`; a TEXT column's wire length is its leaves'
  longest length in characters, `setOpTextChars` in
  `ColumnWireTypeHints`, a MEDIUM_BLOB in a prepare beside a string
  function's LONGTEXT(n), `setOpLongTextLeaf`; top-level ones read untyped
  integer values the same way, `integerValues`); BIT(n) columns are sent as
  MYSQL_TYPE_BIT with big-endian bytes (`bitWidthScale` in the protocol's
  scales); `Rows.ColumnTypeHints`
  uses it for DATE/DATETIME/TIMESTAMP/TIME/JSON and INT/MEDIUMINT (INT24)/SMALLINT/TINYINT
  (signed or UNSIGNED, with the UNSIGNED flag; every value in range;
  BOOLEAN/TINYINT(1) as TINY of length 1, unsigned lengths one shorter;
  predicate results, Go bools, as LONGLONG like MySQL's) when every value has that form, so the MySQL protocol declares those types (and packs temporal
  values in binary results). COM_FIELD_LIST still widens integer and float
  types to LONGLONG/DOUBLE because sizes are not enforced.
- Connection character sets: the session keeps character_set_client and
  character_set_results (handshake collation, SET NAMES / CHARACTER SET,
  `engine/session_charset.go`; SET NAMES cs sets collation_connection to
  cs's default collation, `connectionCollationOf`, utf8 is utf8mb3, and
  the bound connection collation's name is COLLATION() of a literal,
  `Catalog.literalCollation`; an unknown set is 1115 and ucs2/utf16/
  utf16le/utf32 as the client set 1231, `CharsetStatementError`,
  `CharsetVariableError`); the handshake's collation is also
  collation_connection (`collationNameForID`, `Session.SetConnectionCollation`:
  go-sql-driver's utf8mb4_general_ci makes literals compare under it). The
  session's codecs (`Session.ClientCodec`/`ResultsCodec`, `pkg/charset`:
  every MySQL 8.4 set but utf8mb4/utf8mb3/binary, converted with MySQL's
  own tables, extracted from a MySQL server by `pkg/charset/mkdata` and
  packed into `tables.bin`; sjis writes '\' as 0x815F as MySQL does, a
  missing character is '?', bytes that are no character stay as they are
  and fail as invalid UTF-8 when written to text columns) convert
  COM_QUERY/PREPARE text, VARCHAR/STRING execute parameters, text result
  values (columns whose charset is 45, `resultConversionFor`, which
  rewrites their charset id and lengths), column names and error messages
  (`pkg/protocol/mysql_charset.go`). Storage is always UTF-8. An
  introduced hex literal (`_utf8mb4 0xC3A7`, `_latin1 x'E7'`) and
  `CONVERT(0x.. USING cs)` of a constant are text decoded from that set
  (`introducedHexText`, lexer; the CONVERT a charset cast of the literal,
  `parseConvert`, so it keeps cs's collation), not binary strings; `_binary` and the
  wide sets stay binary.
- Text result columns are utf8mb4, sent with character_set_results'
  collation as it was set (`Session.ResultsCollationID`: the handshake's,
  SET NAMES cs COLLATE c, else the set's default, utf8mb4 255; 45 inside
  the engine until `resultConversionFor` rewrites it); declared VARCHAR/CHAR/
  TEXT/ENUM/SET columns get typed hints (`declaredHint`: VARCHAR(n),
  CHAR(n), DECLTEXT for a declared TEXT, TINY/MEDIUM/LONGTEXT, ENUM(n)/
  SET(n) with their display length) that `mysqlColumnTypeForSQL` maps to
  MySQL's types and byte lengths. information_schema view columns that
  read a table column take its values (`viewColumnOrigins`,
  `columnInfo`; SELECT * views too); other view columns take the types
  the engine binds before a query reads information_schema.COLUMNS
  (`DB.bindViewColumnTypes`, `catalog.BindViewColumnTypes`: typing a
  view takes c.mu, which the build already holds).
- System variable select items (`@@v`, or the literal a session value
  was substituted as, `NumberLiteral.SysVar`/`StringLiteral.SysVar`)
  are typed by `catalog.SystemVariableKind` (`mysqlVariableKinds`,
  generated from a MySQL server; `systemVariableDecl`: hints BIGINT(1),
  BIGINT(21) [UNSIGNED], DOUBLE(23,6), VARCHAR(21845)) and nullable; a
  computed string (`ColumnOrigin.ExprItem`) goes out with decimals 31,
  and a SELECT's truth-valued items with MySQL's display length 1
  (`predicateDisplayLength`, `Rows.lengths`, set by `selectResult` only,
  so set operations and CTAS still read `intDecl`).
- Prepare-only types: `declaredResult.holders` (`Rows.holderTypes`,
  read by `ColumnWireTypeHints` for a prepare probe) give a window value
  function of an integer/YEAR column its column's type
  (`windowValueHolderType`), as MySQL's prepare response does.
- Integer display lengths: `declaredResult.lengths`
  (`integerDisplayLength`, `integerPrecision`, `functionDisplayLengths`,
  `integer_result_type.go`) gives integer expression items MySQL's
  display length (`Rows.displayLengths`, a derived table's column
  keeping its item's, `derivedColumnLength`), written into the integer
  hints as `BIGINT(n)`/`INT(n)` only by `Rows.ColumnWireTypeHints`, which
  the MySQL protocol reads; `ColumnTypeHints` keeps the plain names
  (predicates aside, BIGINT(1)); columns keep their type's length
  (declared display widths are not reported).
- TEXT/BLOB result metadata: only fields carry BLOB_FLAG (table columns,
  temporary-table fields: `ColumnOrigin.Computed` false), not items;
  MIN/MAX/ANY_VALUE and scalar subqueries of a column keep its BLOB type
  (`ColumnOrigin.ColumnExtreme`), four times as long when hybrid; a
  scalar subquery takes its item's GROUP_CONCAT LONG_BLOB; JSON
  functions' text results carry BINARY (`ColumnOrigin.BinText`). CTAS
  widens ANY_VALUE and scalar subqueries of TEXT columns
  (`ctasHybridTextType`). LAG/LEAD with a default are typed by
  `lagDefaultType` (in `windowValueColumnType`).
- Result column metadata: `DB.resultColumnOrigins` (`result_origin.go`)
  gives result columns that read a base table's column (plain references
  and `*`) their table, original name and key flags
  (`Catalog.ColumnKeyInfos`); `MySQLClient.applyColumnOrigins` writes
  them into column definitions (schema = the session database), text and
  binary. Outer-joined tables' columns lose NOT NULL. The BINARY flag
  follows MySQL: computed numbers and non-hybrid temporal results
  (`ColumnOrigin.Computed`, `Hybrid`), none for numbers read back from a
  temporary table (`storesInTemporaryTable`); hybrid temporal results
  (MIN/MAX, IFNULL, ANY_VALUE, scalar subqueries) go out with the result
  character set and four bytes a character. A COM_STMT_PREPARE probe's
  Rows (`Rows.prepareProbe`) compute origins before the temporary table
  (`resultColumnOriginsPlanned(..., false)`), as MySQL's prepare
  metadata does: windows and grouped items stay computed or hybrid. A WITH query
  reads a plain CTE (not recursive, one SELECT) as a derived table of
  its query (`cteOriginStatement`; a set operation body as SELECT * of
  it), and a derived query's one star takes the inner query's column
  names (`derivedColumnOrigins`). A UNION column is NOT NULL when both
  sides' are, an INTERSECT column when either side's is, an EXCEPT
  column when its left side's is, except a top-level result's own
  operator chain, NOT NULL where every operand is, and below a
  top-level INTERSECT/EXCEPT every nested operation too (`flat`), as
  MySQL's result metadata (`setOpColumnOrigins`' topLevel; top-level results
  through `withSetOpOrigins`, held and streamed, derived ones as a
  source).
- Status variables (`SHOW STATUS`, `information_schema.GLOBAL_STATUS`)
  are MySQL 8.4's list in its order (`mysqlStatusVariables`,
  `status_mysql_vars.go`, generated from a server without the X plugin;
  session-only ones left out of GLOBAL, `statusRows(global)`), with the
  values the engine computes from `DB.StatusVariables` (`pkg/engine/status.go`, wired into the
  catalog with `SetStatusProvider`; Com_* by statement kind,
  `comCounterFor`): `Exec` counts each statement, `Query`
  counts before it runs and takes the count back when it returns
  `errNotAQuery` (the caller falls back to Exec), so a statement is
  counted once; sessions keep their own Questions and Com_* counts
  (`Session.SessionStatus`, read through `catalog.SessionStatusReader`
  for SESSION_STATUS); protocol servers add their connection
  counters with `DB.AddStatusSource` (`pkg/protocol/mysql_status.go`;
  Aborted_clients counts connections that end without COM_QUIT,
  `MySQLClient.quit`); the catalog reports Innodb_row_lock_* and
  Innodb_deadlocks from row lock waits (`Catalog.RowLockStats`), and
  `serverStatus.countRows` Innodb_rows_inserted/updated/deleted.
- MySQL error codes: engine errors go out through `sendEngineError`, which
  maps them to MySQL codes (`mysqlErrorCode`, `mysql_errors.go`; e.g. 1062
  duplicate key, 1213/40001 commit conflict) with the SQLSTATE of the code
  (`mysqlSQLStates`). Add a case there when adding an error clients should
  recognize; messages pass `sanitizeMySQLError`, which redacts paths only,
  and 1062 messages are MySQL 8's `Duplicate entry 'v' for key 't.k'`
  (composite values joined with '-'): engine duplicate errors are
  `*catalog.DuplicateKeyError` (`catalog_duplicate_key.go`; build them
  with `duplicatePrimaryKeyError`/`duplicateColumnError`/
  `duplicateIndexError`, never with fmt.Errorf), and
  `mysqlDuplicateEntryMessage` rewords other texts; a folded
  (case-insensitive) index reports the value written, not its key, and a
  DECIMAL one at its column's scale (`duplicateIndexRowError`,
  `decimalKeyText`). 1048 messages read
  `Column 'c' cannot be null` (`mysqlNotNullMessage`); a NOT NULL column
  without a default that an INSERT leaves out is 1364
  (`catalog.ErrNoDefaultValue`, checked in `buildInsertRow` when the table
  has no INSERT triggers), and a row refused by its column checks or a BEFORE INSERT
  trigger gives its AUTO_INCREMENT value back (`releaseAutoIncrementOnCheck`; the counter stops at the int64 maximum,
  `nextAutoIncrement`: a BIGINT key then repeats it, 1062, and a BIGINT
  UNSIGNED one, raised there by a value past it, fails with 1467;
  auto_increment_increment/_offset bound in `SQLModeFlags` give the
  series, `autoIncrementAfter`, and the counter holds InnoDB's next value
  less one, `autoIncrementCounterAfter`, `autoIncrementRaiseTarget`:
  compare a counter with a generated value through them, never v - 1; duplicate keys
  and foreign keys keep it, as in InnoDB; an explicit value raises the
  counter only for a row that is stored, `explicitAutoRaise`; a row INSERT IGNORE skips gives
  it to the statement's next row, and the statement uses up one value per
  row, `ignoredAutoIncrements`, which also follows InnoDB's reservations:
  a failed multi-row VALUES uses up one value per row, INSERT/REPLACE ...
  SELECT batches of 1, 2, 4, ..., `newAutoIncrementReservation`, covering
  the values used, `maxGen`: a skipped row's value goes to the next row;
  the engine's INSERT ... SELECT ... ON DUPLICATE KEY UPDATE does the
  same, `upsertAutoIncReservation`); 1054, 1061, 1136,
  1146, 1264, 1265, 1406 and 3730 (DROP TABLE of a referenced table) get
  MySQL 8's wording from `mysqlStandardMessage` (schema changes repeated
  by upgrade scripts: 1060, 1054, 1072, 1091, 1826, 3822, which they
  skip as already applied) (bare "table/index not
  found" errors get the statement's name, `nameMissingObject`), which keeps the engine's
  text when it has an unexpected shape. CHECK names are unique in the
  schema, case ignored (`duplicateCheckNameLocked`,
  `checkNameTakenLocked`: 3822; temporary tables aside). Unnamed CHECKs are t_chk_N
  among unnamed ones only, numbered in definition order and fixed at
  CREATE TABLE (`nameChecksInDefinitionOrder`, from
  `ColumnDef.CheckSeq`/`CheckConstraintDef.Seq`; `tableChecks` still
  generates names for older tables); DROP CHECK finds them by that
  name (`unnamedTableCheck`) and freezes the others' names
  (`freezeCheckNames`); a column-level check is moved to `TableDef.Checks`
  first (`detachColumnCheck`, `catalog_check_enforced.go`; the column keeps
  the check its type implies; a column's CHECKs after its first are
  `ColumnDef.ExtraChecks`, table checks in CREATE TABLE and ADD CHECK
  actions in ALTER, `columnCheckActions`); an unnamed ALTER TABLE ADD CHECK takes the
  next t_chk_N past the highest in use (`AlterTableAddCheckConstraint`).
  RENAME TABLE renames old_chk_ names (`renameGeneratedCheckNames`) and
  CREATE TABLE LIKE renames every copied CHECK, named ones too, t_chk_N in
  display order (`renumberCopiedChecks`; key part options are copied). `CHECK ...
  NOT ENFORCED` is kept unchecked (`CheckDef.NotEnforced`; a column's goes
  to the table checks, `ColumnDef.UnenforcedCheck`); `ALTER CHECK x [NOT]
  ENFORCED` is `Catalog.AlterCheckEnforcement`, which validates rows when
  enforcing. CHECK and generated column expressions are refused when MySQL
  refuses them (`catalog_expr_restrictions.go`: non-deterministic
  builtins, stored functions, subqueries, aggregates, windows), and a
  stored CHECK or DEFAULT text holding Go's printing of a node ("&{",
  how exprToSQL wrote subqueries before they were refused,
  `legacyUnreadableExpr`) loads with the check unenforced
  (`unreadableCheck`) or the default dropped (`unreadableDefault`)
  instead of failing the open; DEFAULT expressions are checked by
  `defaultExprAllowed`, and CHECK/DEFAULT texts must parse back before
  they are stored (`storableExprText`). CHECK and generated column
  expressions must name existing columns (`unknownColumnIn`: 3820 for a
  table CHECK of CREATE TABLE, 3813 for a column CHECK naming another
  column, 1054 for ADD CHECK and generated columns). A failed column check whose type-implied part fails reports
  the type's 1264/1265 (`impliedCheckFails`).
  Foreign key violations are
  `catalog.ForeignKeyError` (constraint, columns, tables), worded as
  MySQL's 1451/1452 by `ForeignKeyError.MySQLMessage` (actions as SHOW
  CREATE TABLE writes them, `referentialRule`). A row referencing itself
  satisfies its key on INSERT and UPDATE
  (`selfUpdatedRowSatisfiesForeignKey`), while a self-referential ON
  UPDATE CASCADE/SET NULL acts as RESTRICT, as InnoDB never cascades an
  update into the table being updated (`selfReferentialUpdateRefused`,
  `ForeignKeyEnforcer.selfCascadeRefused`); REFERENTIAL_CONSTRAINTS names the
  parent key the columns use (`referencedKeyName`). CHECK violations are
  `catalog.CheckError` (named like `tableChecks`), sent as 3819 "Check
  constraint 'n' is violated." ON DUPLICATE KEY
  UPDATE (`OnConflictClause.DuplicateKey`; the row alias `AS new[(a, b)]`
  after VALUES or SET is `RowAlias`/`RowColumns`, substituted by
  `upsertAlias` in `database_dml.go`; row values with a non-deterministic
  function, and any non-literal or fractional value for an integer
  column, are evaluated once and converted as stored first,
  `DB.upsertRowValues`, so the conflict lookup finds the row; a UNIQUE key
  over a generated column is matched by its expression,
  `upsertFunctionalKeyValue`; VALUES(c) of an omitted column is its default,
  `upsertAlias.defaults`, and `new.c` of one 1054, checked before the first
  row) counts an
  updated row twice (a row the update left unchanged: 0 changed rows, 1
  found row; `Result.upsert`),
  REPLACE counts deleted plus inserted rows (`countReplaceEvictions` on the
  direct path); `GROUP_CONCAT(DISTINCT x)` gets an implicit `ORDER BY x`
  from the parser, since MySQL returns the values sorted; several
  expressions before ORDER BY/SEPARATOR (or three or more) are wrapped in
  CONCAT (`parseGroupConcatCall`), while `GROUP_CONCAT(x, sep)` alone keeps
  SQLite's separator meaning;
  TRUNCATE (`DeleteStmt.Truncate`) restarts AUTO_INCREMENT after an
  autocommitted delete (`Catalog.RestartAutoIncrement`) and is refused
  (1701) for a table another table's foreign key references, unless
  FOREIGN_KEY_CHECKS=0 (`ensureTruncatableLocked`).
- MySQL authentication plugins (`pkg/protocol/mysql_auth.go`): clients may
  answer with `mysql_native_password` or `caching_sha2_password` (MySQL 9
  clients ship only the latter); another plugin gets an AuthSwitchRequest
  for the announced one (`-mysql-auth-plugin` / `[mysql] mysql_auth_plugin`,
  default caching_sha2_password). libmysqlclient names its own plugin with
  no answer when another was announced and waits for a switch to it
  (sysbench, 5.7 clients, `--default-auth`): an empty answer for the other
  supported plugin gets that switch. caching_sha2's fast path checks a SHA256(SHA256(password))
  digest the authenticator keeps in memory only, filled by a full
  authentication (cleartext over TLS, else RSA-OAEP with a per-process
  2048-bit key the client fetches) that is verified against the Argon2id
  hash (`pkg/auth/caching_sha2.go`). The database name is read from the
  handshake only with CLIENT_CONNECT_WITH_DB.
- Row-Level Security (RLS) with policies
- Audit logging for compliance
- SQL injection protection via prepared statements
- Encryption at rest
- MySQL prepared statement protocol support (COM_STMT_PREPARE/EXECUTE/CLOSE/RESET)
- csv foreign data wrapper confined to `Options.Security.FDWAllowedDirs`
  (server flag `-fdw-allowed-dir`, repeatable); empty = csv file access
  disabled, like MySQL's `secure_file_priv`. `fdw.CSVWrapper{}` itself stays
  unrestricted for direct library use — register `fdw.NewRestrictedCSVWrapper`
  anywhere SQL can reach it.
- Protocol authorization (MySQL `authorizeStatement`, native `checkPermission`)
  parses each statement and checks every table it touches via
  `query.RequiredTableAccess`: table-scoped grants work, global grants cover
  all tables, and policy/foreign-table/procedure/trigger/maintenance
  statements are admin-only. CREATE/ALTER/DROP DATABASE need the global
  CREATE/ALTER/DROP grant, as in MySQL (`requireDatabasePrivilege` in
  multi-database mode). Stored program statements (and CALL) are also
  allowed to a user holding "*" on every table when the body needs no
  administrator (`query.RoutineAccess`): bodies run unchecked. Add new statement types there (unknown types
  are admin-only).
- SQL user management (`pkg/auth/usersql.go`): `CREATE USER … IDENTIFIED BY
  '…' [ADMIN]`, `DROP USER`, `RENAME USER`, `ALTER USER … IDENTIFIED BY`,
  `SET PASSWORD [FOR …] = '…'` (own password: no privilege needed,
  `UserStatement.BindCurrentUser`), `GRANT/REVOKE
  privs ON table|* TO|FROM user` are intercepted by both protocols before the
  engine, are admin-only, and persist through `Authenticator.OpenUserStore`
  (`<data>/users.json`, hashes only). The `-admin-user` account is created
  only when the store does not already contain it.
- Server config file (`-config`, `cmd/cobaltdb-server/config.go`) is strict:
  `knownConfigKeys` lists every supported setting; an unknown key, an
  unparsable value or a missing file stops startup. Engine settings from the
  file (`sync_mode`, `encryption_key_file`, `rls_enabled`, audit log, slow
  query log) are applied by `applyConfigEngineOptions`. Add a key to both
  `knownConfigKeys` and `config/cobaltdb.conf` when wiring a new setting.
- Every login attempt on both protocols is reported through
  `Authenticator.SetAuthEventHook`; cobaltdb-server forwards it to
  `DB.LogAuthEvent`, which writes it to the audit log when one is configured
  (`LOGIN <mechanism> [FAILED]`, with the client address).
- Login brute-force lockout is keyed by (user, client source), so a remote
  client cannot lock other clients out of an account; Argon2id hashing is
  limited to 4 concurrent computations to bound pre-auth memory.

## Integrated Features (v2.2.0+)
The following features are fully implemented and integrated in the engine:
- **Query Plan Cache** (`pkg/engine/query_plan_cache.go`) - LRU cache for parsed statements
- **Query Result Cache** (`pkg/cache/`) - TTL-based query result caching
- **Query Optimizer** (`pkg/optimizer/`) - Cost-based optimizer with join reordering
- **Replication** (`pkg/replication/`, `pkg/engine/replication_master.go`, `pkg/engine/replication_snapshot.go`, `pkg/catalog/catalog_replication_rows.go`) - Master-slave replication, exposed by the server (`-replication-role master|slave`, `-replication-listen`, `-replication-master`, `-replication-mode`, `-replication-token-file` or `COBALTDB_REPLICATION_TOKEN` (required, 16+ characters), `-replication-tls-*`; config `[replication]`; disk databases only; `cmd/cobaltdb-server/replication.go`). A master with a WAL is row-based (`DB.replRowMode`): every tree write a transaction makes (rows and index entries, buffered writes applied at COMMIT, foreign key actions, undo) is recorded through `btree.SetWriteObserver` into its catalog transaction state (`ts.replOps`), stashed at COMMIT (`stashCommittedReplication`, dropped on rollback) and shipped by the engine (`TakeCommittedReplication`, `replicateCommittedRows`) as binary row payloads (`replication.EncodeRowsPayloads`, chunks of 8 MiB) with the written tables' AUTO_INCREMENT counters; DDL and TRUNCATE ship by their text (`replicatedByText`; capture suspended meanwhile, `SuspendReplicationCapture`), and temporary tables are never shipped (`onTemporaryTable`). A slave applies a row payload with `Catalog.ApplyReplicatedCommit` (table rows logged to its WAL as one batch, `AppendBatch`, and synced first: record-by-record appends each waited a group-commit fsync, every commit lock and the tables' apply guards held, then the trees written), so the master's session (user variables, time_zone, sql_mode, LAST_INSERT_ID, temporary tables) and NOW()/UUID()/RAND() no longer diverge. A master without a WAL (`:memory:`) keeps statement payloads (`{SQL, args, timestamp}`, which ignore the session). Slaves refuse their sessions' writes (1290, `errReadOnlyReplica`; temporary tables allowed), report @@read_only/@@super_read_only 1 (`SetServerReadOnly`) and run no events (the master's event writes replicate; `runEvent` ships them under `replOrderMu`). Entries carry a monotonic replication LSN; slaves track the applied position in a state file (`<data>/replication-state.json` on the server). Explicit transactions replicate on COMMIT (`replTxnFlush`). Modes: `async` (default), `sync`, `full_sync` — sync modes push entries immediately and wait for slave ACKs up to `Options.Replication.SyncTimeout` (default 5s); on timeout `full_sync` returns an error, `sync` degrades to async with a warning unless `Options.Replication.SyncStrict` is set. Slaves auto-reconnect with capped, jittered exponential backoff and resume from the last applied LSN (or request a snapshot resync); an entry that fails to apply is retried on every reconnect, the delay growing while a connection applies nothing. A replicated DDL saves its entry's LSN in the catalog tree with the schema (`replAppliedKey` in the context, `DB.persistSchemaAt`, `Catalog.ReplicationPosition`, "repl:applied_lsn"), and a slave skips entries at or before it (`replicatedAlready`): the state file is written after the DDL is durable, and a slave stopped between the two applied it again (1061 on every reconnect) or wrote earlier row entries over the new column layout. A snapshot sets the position to its LSN, a master clears it. Background jobs read `db.wal`/`db.catalog`/`db.pool` under `db.mu` (`Checkpoint`, vacuum, analyze), since a snapshot swaps them under it. The master sends each entry once per connection (`SlaveConnection.SentLSN`; resending the unacknowledged backlog every tick filled the socket until the write deadline dropped a slave catching up) in frames of at most 8 MiB (`limitWALBatch`) and closes a connection whose write failed (a frame may be half written); a slave makes a frame's applied rows durable once, before it records and acknowledges them (`Manager.OnApplyDurable`, `Catalog.WaitReplicatedDurable`; the rows are appended with `AppendBatchDeferred`). The master's replication log is in-memory, so a master restart may force slaves onto a fresh snapshot. A transaction past 8 MiB of rows travels as several entries flagged `RowsPayload.More`/`Continued`; the slave holds them (`DB.replChunks`; OnApply returns `replication.ErrApplyDeferred`, which leaves the applied position before them, so a reconnect resends them) and applies the transaction with its last chunk. While a master is running every replicated write holds `DB.replOrderMu` across execution + commit + log append, so log order equals commit order (writes are serialized while replication is on); the commit's fsync wait runs after the lock is released (`Catalog.CommitTransactionDeferred` on the autocommit, SQL COMMIT and `Tx.Commit` paths), so concurrent commits still share fsyncs: holding it across the wait cut sysbench to a third.
- **Backup/Restore** (`pkg/backup/`) - Full, incremental, differential backups with compression
- **Slow Query Log** (`pkg/metrics/slow_query.go`) - Threshold-based slow query tracking
- **Query Timeout** - Configurable per-database timeout enforcement
- **Table Partitioning** - Partition definitions in DDL
- **Deadlock Detection** (`pkg/txn/manager.go`) - Wait-for graph with cycle detection **implemented but not wired into the execution path** (the lock manager has no production callers; see the Deadlock Detection note above). Present as a library, not an active runtime guarantee.
- **Transaction Timeout** - Per-transaction and lock wait timeouts
- **Transaction Metrics** - Real-time monitoring via HTTP endpoint
- **AutoVacuum** (`pkg/catalog/catalog_maintenance.go`, `pkg/engine/database.go`) - Automatic dead tuple cleanup with configurable interval and threshold
- **Group Commit** (`pkg/storage/wal.go`) - WAL-level batching of fsyncs; `SyncMode` controls behavior (SyncFull=fsync per append under the WAL lock, SyncNormal=leader-based group commit, SyncOff=async). SyncNormal uses `EnableAdaptiveGroupCommit`: a commit that finds no sync running starts one (`syncRounds`), commits arriving meanwhile share the next; it used the 5 ms ticker mode (`EnableGroupCommit(0, interval)`, still available), which made a lone client wait 5 ms per write. Commits do not hold locks through the fsync: `txn.Transaction.CommitDeferred` logs with `WAL.AppendBatchDeferred` under the version-shard and commit locks, the catalog applies, unlocks (forUpdateMu too) and only then waits (`CommitTransaction` wraps `commitTransaction`). A rollback waits for no fsync (`RollbackTransaction` logs its advisory record with `AppendWithoutSync`, and only when the commit would have logged one under that ID: direct writes or no manager transaction); every rollback, including an autocommit statement's before a row lock wait, used to queue behind other commits' fsyncs (`TestRollbackDoesNotWaitForFsync`). Never make a non-commit path wait for a sync. A commit past `walStreamMinWrites` (4096) writes streams its records through `WAL.AppendStreamDeferred` (formatted and written in 1 MiB chunks under the WAL lock, still one contiguous batch; sizes checked first, since a failure after a chunk was written fails the WAL). This relies on the WAL being append-ordered and on a failed flush/fsync failing it for good (`WAL.failure`, `ErrWALFailed`; a not-durable commit returns `catalog.ErrCommitNotDurable` and must not be rolled back). Tests that wrap the WAL file of an engine-opened database use `storage.SetWALOpenFileForTest` (`export_test.go`, `storage_test` package).
- **MySQL response batching** (`pkg/protocol/mysql.go`) - `handleCommand` collects a command's response packets in `MySQLClient.out` (`batchPacket`) and writes them at once (`flushOutput`; also at 64 KiB and before every read, `readHandshakePacket`, since COM_CHANGE_USER waits for the client mid-command). Code that writes to the connection must go through `writePacket`/`writeEmptyPacket`.
- **JobScheduler** (`pkg/scheduler/`) - Background job scheduler with worker pool, retry logic, and panic recovery. Runs AutoVacuum and AutoAnalyze by default. Supports custom user jobs via `DB.GetScheduler().Register()`.
- **Page-level Storage Compression** (`pkg/storage/compression.go`) - Optional zlib-based per-page compression. Stores compressed pages with inline header at logical `pageID * PageSize` offsets, creating sparse-file holes on supported filesystems. Falls back to raw storage when compression doesn't meet the configured `MinRatio` threshold. Configurable via `Options.CompressionConfig`.
- **Index Advisor** (`pkg/advisor/`) - AST-based query analyzer that tracks column usage in WHERE, JOIN, ORDER BY, and GROUP BY clauses. Recommends single-column and composite indexes, suppressing suggestions already covered by existing indexes or primary keys. Accessible via `DB.GetIndexRecommendations()`.
- **Parallel Query Execution** (`pkg/parallel/`, `pkg/catalog/catalog_core.go`, `pkg/catalog/catalog_aggregate.go`) - Chunk-based parallel processing for simple SELECT scans and GROUP BY queries. Splits materialized row data across worker goroutines for CPU-bound work (row decoding, WHERE evaluation, projection, grouping). Enabled by default with `runtime.NumCPU()` workers and a threshold of 1000 rows. Configurable via `Options.ParallelWorkers` and `Options.ParallelThreshold`.
- **Foreign Data Wrappers (FDW)** (`pkg/fdw/`, `pkg/catalog/catalog_fdw.go`, `pkg/engine/database.go`) - Lightweight FDW framework for querying external data sources via SQL. Supports `CREATE FOREIGN TABLE ... WRAPPER ... OPTIONS (...)`. Built-in CSV wrapper reads local CSV files. Foreign tables are materialized into temporary B-trees at scan time, enabling full query engine features (JOIN, GROUP BY, ORDER BY) without changes to scan loops. Foreign tables are read-only in this version.

## Features Not Implemented / Not Production-Grade

- **Automatic HA failover / clustering** — No built-in sharding, Raft/Paxos, leader election, or split-brain-safe failover.
- **Broad production certification** — Crash-recovery fault injection and long-running soak tests remain active hardening work. (A per-package coverage gate now exists — see Testing above — but it is a covered-count floor, not a crash or soak certification.)
- **Audit log external trust root** — Audit logs are encrypted, hash-chained, and offline-verifiable, but external signing/HSM-backed anchoring is not yet implemented.
- **Encryption key rotation workflow** — Storage encryption exists, but operational key rotation is not yet exposed as a production workflow.

**Note:** The deadlock detector in `pkg/txn/manager.go` is implemented but not
wired into the execution path (see Deadlock Detection above).
Alert system is implemented in `pkg/metrics/alerting.go` (AlertManager with rules, handlers, severity levels).

**Full-text search (FTS):** partitioned tables take no FULLTEXT index
(`catalog.ErrFullTextPartitioned`, MySQL's 1214, also when partitioning a
table that has one). A FULLTEXT key `WITH PARSER ngram`
(`FTSIndexDef.Parser`, `Catalog.SetFullTextOptions`, with the key's
COMMENT) tokenizes into two-character n-grams (`ftsParser`): the parser
travels with the statement's statistics (`ftsStats.parser`), so MATCH
uses it when `prepareFullTextStats` found the covering index.
`CAST(expr AS type ARRAY)` (`CastExpr.Array`) is accepted as a
multi-valued index key part; its hidden column holds the cast JSON array
and MEMBER OF / JSON_CONTAINS / JSON_OVERLAPS evaluate the document.
`MATCH ... AGAINST` evaluates against each row's *live*
column text on every query (`evaluateMatchExprLocked` calling
`fullTextMatches`, `catalog_fulltext_match.go`: InnoDB's rules - whole
folded words of letters, digits and '_', min token size 3, default
stopwords, natural language mode = any word, BOOLEAN MODE operators
+ - ~ < > * "phrase" (group)); MATCH's value is InnoDB's relevance when a
FULLTEXT index covers its columns: `prepareFullTextStats` (start of
`selectLockedInternal`, under the lock) counts rows and per-term rows with
nested SELECTs (`fullTextStatsByWord`: COUNT(*) and one boolean MATCH per
word, which the postings narrow, when every term is one indexed word of
the default parser and the postings serve with no word on over half the
rows; else `fullTextStatsByScan` reads every row once: a
relevance query of a rare word fell from 620 to 20 ms at 100k rows;
`TestFullTextStatsByWordMatchScan`) and keeps them in the statement's subquery cache
(`subqueryCache.fts`, keyed by columns + search + mode), which
`fullTextRelevance` reads per row; without them MATCH is true/false. The inverted index stored by `CREATE FULLTEXT INDEX`
is still not maintained on writes. Candidate pruning uses in-memory
postings instead (`catalog_fts_postings.go`): `withFTSPostings` builds
them from a full scan of the table once (`FTSPostingsBuilds`), and a
write observer on the table's tree (`btree.AddWriteObserver`, called by
every Put/Delete of the tree after the write) records each stored row's
words, folded into the postings by the next MATCH, so a write costs
O(row), not a rebuild. The postings are a superset: deleted and changed
rows keep their old words until a rebuild, which comes once the writes
since the build pass the rows it counted plus `ftsChurnSlack`, or when
the tree or the indexed columns change. None are used while an apply
runs, under a bound snapshot, or for partitioned/foreign tables. When
building, the observer records before the scan starts, so a write the
scan misses is folded afterwards. Words become map keys only as clones
held by pointer or position: assigning a map's string key again stores
the new string, and words alias tree buffers that are recycled.
`ftsCandidateKeys` turns a MATCH (or `MATCH > c`, `>= c`, `!= 0`; natural
mode, or BOOLEAN MODE with required or plain optional words) into
candidate row keys, which `indexCandidateKeys` reports incomplete so the
transaction's own writes are added and every row is still checked by the
WHERE. The postings are not persisted; one index's are bounded by
`SetFTSPostingsMaxBytes` (256 MiB by default, an estimate; past it MATCH
scans, and no build is tried for a minute); counted by `FTSIndexPrunes`.
A build reads the tree once and splits rows into words on up to eight
workers, which also sort the merged lists (`scanFTSPostings`: 1.1 s ->
0.2 s at 100k rows). A posting entry is a uint32 position into the row
keys (`ftsPostingsCache.keys`: the build's keys in key order, keys folded
in later appended and found through `extra`, `positionLocked`; candidates
go back to sorted keys through `ftsPostingsView.rowKeys`), four bytes
where a key string was sixteen: 1M rows of 25 words fit the bound (a
rare word's relevance query 13 s -> 0.3 s;
`TestFTSPostingsPositionsStaySortedAndUnique`).

## RAM and /tmp discipline while testing

On some development machines `/tmp` is RAM-backed (tmpfs); tests that leave
large files there use up RAM and swap. When running tests:

- Do not write large output, fixtures, build caches or repro/benchmark data to
  `/tmp` or the scratchpad. Use a gitignored directory in the project if needed.
- Delete temporary files when a test ends (`t.TempDir()`, `afterAll` cleanup,
  `trap ... EXIT`). Remove `/tmp/...` directories you created by hand.
- Do not run tests with unbounded parallelism: limit it (`go test -p 2
  -parallel 4`, `vitest --pool=forks --poolOptions.forks.maxForks=2`,
  `pytest -n 2`, `cargo test -j 2`). Run the relevant package or file rather
  than every package at once.
- Bound memory-hungry work (fuzzing, benchmarks, load tests, large data
  generation) with `ulimit -v` or `systemd-run --user --scope -p
  MemoryMax=4G`, and keep its size small.
- Check `free -h; df -h /tmp` before starting. If `/tmp` is over 50% full or
  less than 4 GB of RAM is free, clean up first.
- Stop background test, server and watch processes you started when done.

<!-- selfdrive:docs:start -->
<!-- Managed by SelfDrive (Docs panel). Edits inside this block are overwritten; write your own rules outside it. -->
## Project documents for agents
These documents are part of this project's rules. Read each one before the work it covers, and follow it.
Subagents you start must be told about the ones relevant to their task.

- `docs/agents/mysql-8.x-compatibility-roadmap.md` — MySQL 8.x compatibility roadmap
<!-- selfdrive:docs:end -->
