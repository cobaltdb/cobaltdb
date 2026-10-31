# CobaltDB production review — Round 3 (whole project)

**October 27, 2026 · Commit `e8bff15` · Read-only review; the product code was not changed during the review.**

Scope: storage/WAL/B-tree, SQL semantic correctness, transactions/concurrency, server/protocol/authorization, and operations (backup, replication, migrate, observability, release, documentation). Five areas were audited in parallel. Every finding comes with a runnable proof. Most Critical/High findings were **independently re-run** in the main session (marked ✔).

Baseline: `go build ./...`, `go vet ./...` and the full `go test ./...` **pass**. None of the defects below is caught by the existing test suite, so a green suite does not mean these guarantees hold.

Proofs: `.temp_files/audit_20261026/{storage,sql,txn,server,ops}/` (gitignored). Earlier rounds' proofs: `.temp_files/production_audit_20261023/`, `.temp_files/production_round2/`.

## Verdict

**As it stands, CobaltDB cannot be used to hold data in production.** The problem is architectural more than a list of individual bugs: `pkg/btree` is not a real paged B-tree.
- Each table and index is a Go map held in memory.
- The whole tree is loaded on open.
- Every flush rewrites it in place as a single serialized blob.

Direct consequences:

- A table larger than ~4 MiB **silently loses** every acknowledged write at close.
- A crash during a checkpoint leaves the database **unopenable**.
- The database cannot be larger than RAM, the file never shrinks, and every COMMIT rewrites whole tables.

In addition:
- UNIQUE is not enforced under concurrency (and, on disk, not even for autocommit).
- There is no query timeout or memory limit once a query runs, so a single SELECT can OOM the server.
- Server files can be read through SQL.

| | Critical | High | Medium | Low | Total |
|---|---|---|---|---|---|
| New in this round | 3 | 13 | 15 | 5 | **36** |
| Earlier rounds (F01–F17), still open | — | 12 | 4 | 1 | 17 |

Of the 17 earlier findings, the 10 with proofs were re-run today and **all 10 still reproduce**: F01, F02, F03, F04, F12, F13, F14, F15, F16 and F17. Only coverage commits have landed since October 23.

## Phase 0 status (October 27, 2026, branch `fix/phase0-data-loss`)

Each fix's proof was turned into a regression test. Every test was checked to fail without the fix and pass with it.

| Finding | Status | Fix | Regression test |
|---|---|---|---|
| P1 | **Closed** | Close no longer truncates the WAL after a failed save; the server exits non-zero. Trees past the root page's overflow list are written in root format v2 (data pages listed in directory pages), so the per-tree ceiling is ~4 GiB instead of ~4 MiB | `TestCloseKeepsWALWhenCatalogSaveFails`, `TestLargeTablePersistsThroughCheckpointAndClose`, `TestFlushPersistsTreeBeyondRootOverflowList` |
| P3 | **Closed** | Checkpoint also flushes index trees | `TestCheckpointFlushesIndexTreesBeforeTruncatingWAL` |
| T1 | **Closed** | UNIQUE re-validated at commit, under commit locks | `TestUniqueHeldAcrossConcurrentTransactions`, `TestUniqueConstraintUnderConcurrencyOnDisk` |
| T2 | **Closed** | Without a WAL, commit takes `autocommitWriteMu` | `TestNoLostUpdatesMixingAutocommitAndTransactions` |
| F01 | **Closed** | Exclusive lock for the life of the process (`flock` / `LockFileEx`) | `TestOpenDiskRefusesSecondOwner` |
| O2 | **Closed** | Schema DDL during a hot backup returns `ErrHotBackupInProgress`; explicit flushes return `ErrFlushSuspended` | `TestHotBackupRefusesSchemaDDLAndStaysRestorable` |
| F02 | **Closed** | Salt stored in backup metadata and installed on restore | `TestEncryptedBackupRestoresWithoutSourceSalt` |
| S3 | **Closed** | csv FDW only reads inside `Security.FDWAllowedDirs` (`-fdw-allowed-dir`); disabled by default | `TestRestrictedCSVWrapperConfinesPaths` |
| S1 | **Closed** | Lockout keyed by (user, source IP) | `TestMySQLChallengeLockoutIsPerSource`, `TestPasswordLockoutIsPerSource` |
| S2 | **Closed** | Argon2 concurrency bounded to 4 | `TestPasswordHashingConcurrencyIsBounded` |
| P5 | **Closed** | A torn tail in the last 4 MiB is truncated; damage followed by an intact record still fails | `TestWALRecoveryTornTail` |

**Remaining after P1:** the ~4 MiB ceiling is gone (v2 root format, ~4 GiB per tree), but each flush still rewrites the whole tree and the tree must fit in RAM (P6); in-session reuse of dropped tables' pages (P7) still needs the Phase 1 storage engine.

**Behavior changes:**
- The csv FDW no longer works unless a directory is explicitly allowed.
- Opening the same database a second time, even in the same process, now fails.
- Schema DDL is refused during a hot backup.
- A lone corrupt final WAL record no longer prevents opening.

**Known side effect:** eviction is paused during a hot backup, so writes with a small `CacheSize` can hit "buffer pool is full". This existed before.

## Phase 2 status (non-storage items, same branch)

| Finding | Status | Fix | Regression test |
|---|---|---|---|
| Q1 | **Closed** | `x [NOT] IN (empty set)` is FALSE/TRUE even for NULL `x` | `TestSQLSilentWrongResultRegressions` |
| Q2 | **Closed** | BETWEEN evaluated as `(v >= lo AND v <= hi)` under three-valued logic | same |
| Q3 | **Closed** | Windows over grouped rows read the group's aggregate (hidden aggregate columns added when needed) | same |
| Q4 | **Closed** | `EXCLUDED.col` in ON CONFLICT DO UPDATE names the proposed row | `TestOnConflictExcludedReadsProposedRow` |
| Q9 | **Closed** | Multi-column IN subquery is an error | `TestSQLSilentWrongResultRegressions` |
| New | **Closed** | An unknown column in a single-table SELECT list is an error (it was silently dropped from the projection, so `SELECT id, typo FROM t` returned only `id`) | same |
| T3 | **Partial** | Scan, both join implementations and framed window aggregates poll the query context; a canceled or timed-out query never returns its partial result as success. A join step that materializes more than `ConnectionPool.MaxIntermediateRows` rows (default 10,000,000; 9 million joined rows took about 2 GB) fails with `catalog.ErrQueryTooLarge`, and join pre-allocation is capped at 2^20 slots (a cross join allocated left x right slots up front). Sorting and grouping a scan result are bounded by the table size, not limited | `TestJoinIntermediateRowLimit`, `TestQueryTimeoutStopsRunningJoin`, `TestQueryTimeoutStopsWindowFrameAggregate` |
| F04 | **Partial** | `Serializable` is refused with `ErrIsolationNotSupported`; `SnapshotIsolation` documented as read committed + lost-update prevention | `TestBeginWithRejectsUnsupportedSerializable` |
| F16 | **Closed** | A read-only transaction refuses every mutating statement when issued | `TestReadOnlyTransactionRefusesMutations` |
| F17 | **Closed** | A Tx rebinds its catalog state to the calling goroutine on every call | `TestTxUsedFromAnotherGoroutineStaysInTransaction` |
| F12 | **Closed** | CTE execution runs under the caller's RLS identity (`ExecuteCTEWithContext`) | `TestCTERespectsRowLevelSecurity` |
| F03 | **Closed** | REPLACE in a transaction runs as buffered DELETE of conflicting rows + buffered INSERT, including `REPLACE ... SELECT` (evaluated up front) and `REPLACE ... RETURNING` | `TestReplaceInTransactionIsIsolatedUntilCommit` |
| F13 | **Closed** | Pending replication statements are buffered per transaction ID | `TestReplicationPendingStatementsArePerTransaction` |
| F15 | **Closed** | With a replication master running, commit + log append are one ordered unit (`replOrderMu`) | `TestReplicationLogFollowsCommitOrder` |
| Q6/Q7 | **Closed** (INTEGER/REAL) | Writes coerce INTEGER/REAL columns like MySQL strict mode: fractions round for INTEGER; non-numeric, NaN/Inf and out-of-int64-range values are errors. DECIMAL is still float64 | `TestNumericColumnTypesAreEnforced` |
| S6 | **Closed** (config file) | Unknown keys, unparsable values and a missing `-config` file stop startup; `sync_mode`, `encryption_key_file`, `rls_enabled`, audit log and slow query log are wired; shipped `config/cobaltdb.conf` lists only supported keys. Failed-login auditing is still not wired | `TestLoadConfigFileRejectsUnsupportedSettings`, `TestConfigEngineOptionsAreApplied` |
| O6 | **Closed** | Unknown backup types are an error; `differential` now creates a differential backup | `TestCreateBackupTypeSelection` |
| O5 | **Closed** | Bundled Prometheus sends the admin bearer token (file mounted by compose); compose requires `COBALTDB_ADMIN_TOKEN`, without which remote metrics refused to start | `promtool check config`, `docker compose config` |
| S7 | **Closed** | Unsigned parameters that fit int64 are stored exactly; larger ones are rejected by column type enforcement instead of changing sign | `TestUnsignedParametersAreNotWrapped` |
| Q5 | **Closed** | An unqualified column present in more than one joined table is an "ambiguous column name" error, for base tables, derived tables (FROM subqueries), CTEs and views; USING columns and SELECT aliases (in GROUP BY/HAVING/ORDER BY) are allowed. NATURAL joins are not checked | `TestAmbiguousJoinColumnsAreRejected` |
| O3 | **Closed** | `cobaltdb-migrate` takes `-driver mysql` (default, reaches the server) or `cobaltdb` (embedded file) and a required `-dsn`; multi-statement files run statement by statement in one transaction; the version record is written first so concurrent migrators cannot apply a version twice. Verified end to end against a live server | `TestSplitSQLStatements`, `TestMultiStatementMigrationApplies`, `TestValidateConnectionFlags` |
| Q10 | **Closed** | DATE/DATETIME/TIME apply SQLite modifiers (unknown ones error); CAST AS DATE/TIMESTAMP normalizes, invalid input is NULL | `TestDateModifiersAndCasts` |
| Q11 | **Closed** | UNION/INTERSECT/EXCEPT ORDER BY places NULLs like a plain ORDER BY (last ASC, first DESC, NULLS FIRST/LAST honored) and rejects unknown columns/positions | `TestSetOperationNullOrdering` |
| T5 | **Closed** | Buffered writes per transaction are capped by `ConnectionPool.MaxTransactionWriteBytes` (default 512 MiB, negative = unlimited); exceeding it fails the statement with `ErrTransactionTooLarge` | `TestTransactionWriteLimit` |
| F06 | **Closed** | `COM_RESET_CONNECTION` rolls back the connection's open transaction | `TestResetConnectionRollsBackOpenTransaction` |
| F10 | **Closed** | `make release` cleans `dist/`, stops at the first failed build, builds with `-trimpath`, includes `cobaltdb-migrate`, and checks the 15-artifact matrix | failure injection (`BINARY_CLI=does-not-exist` → exit 2) and a full run |
| F11 | **Closed** | `sdk/js/test.js` checks the exported API, the version and the missing-`mysql2` error offline | `npm --prefix sdk/js test` |
| F07 | **Closed** | The image runs as UID/GID 1000 directly (no root entrypoint, no su-exec), and loading TLS files no longer fails when the key cannot be chmod-ed on a read-only mount. `docker-compose.prod.yml` (cap_drop ALL, read-only, `:ro` certs) starts healthy | Docker smoke test: running/healthy, `/ready` 200 |
| F08 | **Closed** | Toolchain bumped to go1.26.10 in go.mod, Dockerfile and CI; `govulncheck` reports no reachable vulnerability (one unreached x/crypto advisory has no fix yet) | `govulncheck ./...` |
| F09 | **Closed** | Default compose publishes its TLS-less listeners on host loopback only and opts into cleartext auth explicitly, as DOCKER.md described | Docker smoke test: healthy, Prometheus target up, ports on 127.0.0.1 |
| New | **Closed** | A brand-new database is persisted (catalog tree + meta page, fsync) before `Open` returns. The root page lived only in the buffer pool, so a process that died right after creating a database (seen as a container restart loop) left it permanently unopenable ("read page 1: EOF") | `TestNewDatabaseSurvivesCrashRightAfterCreate` |
| F05 | **Closed** | Web UI history and saved queries (list, get, delete, overwrite, export, import) are scoped to the owning principal; admins see all; auth-disabled single-user mode is unchanged | `TestHistoryAndSavedQueriesAreScopedToOwner` |
| F14 | **Closed** | A canceled or timed-out query returns its cancellation instead of rows, and foreign-table materialization stops at cancellation | `TestCanceledForeignScanStops` |
| Suspected (salt) | **Closed** | Failing to persist a new encrypted database's salt now fails `Open` instead of logging a warning | `TestOpenFailsWhenEncryptionSaltCannotBePersisted` |
| O7 | **Closed** (docs) | README/FEATURES no longer claim snapshot isolation, lock-free MVCC reads or active deadlock detection; CHANGELOG lists this round's behavior changes and fixes; stale root reports moved to `docs/archive/` | — |
| Suspected (SyncOff) | **Closed** | `SyncNormal` is now the zero value, so an explicitly selected `SyncOff` is no longer replaced by the default | `TestSyncModeSelectionIsPreserved` |
| Suspected (MySQL limit) | **Closed** | `-max-connections` now also bounds the MySQL listener (`SetMaxConnections`) | `TestSetMaxConnections` |
| Suspected (pre-auth slots) | **Closed** | The native protocol drops an unauthenticated connection after 10s idle (was the 300s idle timeout) | `TestUnauthenticatedIdleConnectionIsDropped` |
| S5 | **Closed** | MySQL and native-protocol authorization is per table (`query.RequiredTableAccess`): table-scoped grants work, a global grant still covers every table, RLS policy/foreign-table/procedure/trigger/maintenance statements are admin-only, REPLACE also needs DELETE, EXPLAIN needs SELECT on every table of its statement, and table-less reads need a SELECT grant on some table | `TestTableScopedMySQLAuthorization`, `TestNativeTableScopedAuthorization` |
| S8 | **Closed** | New: authorization did not see tables read by an upsert's `DO UPDATE SET` values (ON CONFLICT and ON DUPLICATE KEY UPDATE) or by `RETURNING` of INSERT/UPDATE/DELETE, so a user with write access to one table could copy any table into it (`... DO UPDATE SET v = (SELECT secret FROM other)`). `TablesReadBy` covers them | `TestUpsertAndReturningSubqueriesNeedReadAccess` |
| S9 | **Closed** | New: `information_schema` (and SHOW TABLES / TABLE STATUS / FULL COLUMNS over it) showed every table's and view's metadata, including view definitions, to any user with a SELECT grant on one table. Sessions carry a table filter (`Session.SetTableFilter`, bound with `Catalog.BindSchemaView`); both protocols pass the user's privileges (`Authenticator.HasAnyPrivilegeOnTable`) | `TestMySQLInformationSchema`, `TestNativeTableVisibility` |
| S10 | **Closed** | New: the MySQL listener read the SSL request through a buffered reader and then ran the TLS handshake on the raw connection; a ClientHello pipelined with the SSL request (same TCP segment) was stranded in the buffer, so the connection hung for the 10 s handshake timeout and failed, at random under load. The handshake now reads through the buffer (`bufferedConn`) | `TestMySQLTLSUpgradeWithPipelinedClientHello` |
| S4 | **Closed** | `CREATE USER`, `DROP USER`, `ALTER USER … IDENTIFIED BY`, `GRANT`/`REVOKE … ON table|*` work over both protocols (admin-only) and persist to `<data>/users.json` (0600, atomic, hashes only); the startup admin is created only when the store lacks it. Verified end to end with a restart | `TestParseUserStatement`, `TestUserStorePersistsUsersAndGrants` |
| Q12 | **Closed** | New: JOIN WHERE clauses and ON conditions swallowed evaluation errors (`WHERE nosuch = 1`, `ON l.oid = o.oid / 0`, failing subqueries), returning zero rows and no error; single-table queries reported them. `executeJoinPass` now returns errors and every join path propagates them | `TestJoinErrorsAreReported` |
| Q13 | **Closed** | New (found by differential testing against SQLite): ORDER BY items that were silently ignored, returning rows unsorted: expressions in grouped queries (`ORDER BY -dept`, `ORDER BY SUM(v) * -1`, a grouping column not selected in a JOIN), expressions in JOINs (`ORDER BY b.x - a.x`, `ORDER BY 1` on an expression column) and window functions in ORDER BY, and (single-table, found by a random query fuzzer) a qualified column that is not selected (`ORDER BY t.s`), and in grouped JOINs an ORDER BY on one of two same-named columns (`t1.s`, `t2.s`, or `ORDER BY 1`) sorted by the other. Each now gets a hidden result column; SELECT aliases inside ORDER BY expressions resolve as in MySQL | `TestGroupByOrderByExpression`, `TestOrderByExpressionInJoinAndAlias` |
| Q14 | **Closed** | New: explicit RANGE window frames were evaluated as ROWS: `RANGE ... CURRENT ROW` left out the row's peers and `RANGE n PRECEDING/FOLLOWING` counted rows, not values (`windowFrameResolver`). A value-offset RANGE frame needs exactly one ORDER BY item (parse error otherwise) | `TestWindowRangeFrames` |
| Q15 | **Closed** | New: in a JOIN with aggregates, an unqualified aggregate argument was looked up only in the FROM table, so `SELECT owner, SUM(amt) FROM acc JOIN tx ...` (amt in tx) returned NULL sums and COUNT 0 with no error, also through views and CTEs over joins. `resolveJoinAggregateColumn` now searches the joined row's columns | `TestJoinAggregateOfJoinedColumn` |
| Q16 | **Closed** | New: a view in a JOIN lost its columns from the projection (`resolveJoinTableDef` did not know views), and a simple view on the FROM side was inlined into the join, making its WHERE columns ambiguous. Views joined to other tables are materialized; views and CTEs take part in the ambiguous-column check | `TestViewInJoin` |
| Q17 | **Closed** | New: a derived table selecting `*` or `t.*` lost all its columns from a JOIN's projection; `derivedColumnNames` expands stars over the derived query's sources (asking the query itself for shapes it does not model) | `TestDerivedTableStarInJoin` |
| Q18 | **Closed** | Two-level correlated subqueries: a qualified reference to the outermost table from a subquery nested inside another failed with "column not found" (`resolveOuterRefsInNestedQuery`). Unqualified two-level references still fail closed | `TestTwoLevelCorrelatedSubquery` |
| O9 | **Closed** | New: `DB.Close` stopped the scheduler while holding `db.mu`; a scheduled hot backup in flight needs `db.mu` (Begin/EndHotBackup), so Close raced with a backup hung forever (seen as intermittent 10-minute `pkg/engine` test timeouts). The scheduler is now stopped before `db.mu` is taken | `TestCloseDuringScheduledBackup` |
| O8 | **Closed** | New: the Go SDK ignored a bare-path DSN and the documented `file:PATH?cache=N` form (both opened `./cobaltdb` in the working directory) and silently ignored host/port/user/password/TLS settings, so a caller believing it talked to a server wrote to a local file. Paths are honored; remote settings fail with `ErrRemoteNotSupported` | `TestBareDSNIsTheDatabasePath`, `TestFileDSNNamesTheDatabase`, `TestRemoteSettingsAreRejected` |
| T8 | **Closed** | New: the first INSERT into a partition with no persisted root (after a reopen) created its tree and wrote the shared tree map and table definition under only the catalog read lock, racing concurrent queries (`-race`; a concurrent map read/write is a fatal runtime error). CreateTable and Load now create every partition tree and record its root | `TestLazyPartitionTreeCreationIsSafeUnderConcurrentReads` |
| T9 | **Closed** | New (found by a random DML fuzzer on a disk database): an UPDATE changing the primary key in a transaction — every autocommit UPDATE on a disk database runs as one — wrote the row's new secondary-index entries pointing at the old key, which the rekey tombstones. After COMMIT the row was missing from its non-unique indexes: index lookups and UPDATE/DELETE ... WHERE on an indexed column silently skipped it. Indexes damaged before the fix are repaired with the new `REINDEX [table|index]` statement (`Catalog.Reindex`), whose rebuild also used to scan only a partitioned table's empty base tree and so emptied its indexes | `TestPrimaryKeyUpdateKeepsSecondaryIndexes`, `TestReindexStatement`, `TestReindexRestoresLostEntries` |
| T10 | **Closed** | New (found by a MySQL-protocol differential harness): a row whose text needs JSON escaping is encoded by encoding/json, which writes a REAL of 1e20 as the digit run `100000000000000000000`; `parseInt64Fast` had no overflow check, so the row decoder returned it wrapped (1e20 read as 7766279631452241920, 1e19 as a negative number) with no error, in results, comparisons and aggregates | `TestLargeRealInRowWithEscapedString`, `TestParseInt64FastRejectsOverflow` |
| T11 | **Closed** | New: the MySQL protocol declared each result column with the type of its first non-NULL value (`Rows.ColumnTypeHints`), so values of another type in later rows were mangled: prepared statements (binary protocol, what most ORMs use) returned `CASE ... THEN 1 ELSE 2.5 END`'s 2.5 as 2, a string as 0 and an overflowed product as MinInt64; the text protocol made the driver fail on the second row. The hint now unifies all rows (BIGINT, DOUBLE or TEXT) | `TestMySQLMixedTypeResultColumns` |
| T12 | **Closed** | New: MySQL connections ignored `SET autocommit = 0` (the default of Python's DB-API drivers), so every write committed at once and the application's ROLLBACK could not undo it; ROLLBACK/COMMIT without a transaction failed (connection pools reset connections with ROLLBACK and discard them on error), BEGIN inside a transaction failed instead of committing it, and every OK/EOF packet reported autocommit on and no transaction. Sessions now follow MySQL's rules (`sessionTxnPrologue`) and the status flags follow the session (`statusFlags`) | `TestMySQLAutocommitAndTransactionRules`, `TestMySQLStatusFlagsFollowTransactionState` |
| T13 | **Closed** | New: on a disk database every autocommit statement is an implicit transaction validated at commit, so concurrent autocommit statements touching the same row failed with "commit failed: transaction conflict" (8 connections x 50 `UPDATE c SET n = n + 1` lost 283 of 400; found with a Node mysql2 connection pool). MySQL makes them wait. A conflicting autocommit INSERT/UPDATE/DELETE has been rolled back and returned nothing, so it is re-run (`executeAutocommitWithRetry`: randomized growing delays, re-runs exclusive under `autocommitRetryMu` so they cannot starve, at most 100). Explicit transactions still get the conflict | `TestDiskAutocommitConflictsAreRetried` |
| T14 | **Closed** | New (wrong ids handed to clients, found with GORM): a multi-row INSERT/REPLACE/upsert reported the batch's last AUTO_INCREMENT value; MySQL reports the first and ORMs assign ids first, first+1, ..., so GORM attached associations to other rows. Both insert paths, REPLACE and the upsert loop now report the first generated value | `TestMultiRowInsertReportsFirstID` |
| T15 | **Closed** | New: concurrent DELETE + INSERT of one key failed with a duplicate key (non-retryable) instead of a conflict: COMMIT applied a key's tombstone and new row as two writes (a reader could see the row missing), and an INSERT of a key the transaction had found absent hit a concurrent insert. Commit-time row writes are collapsed per key, a DELETE by key records a missing row (nil) in the read set, and `resolvePKConflict` reports such an insert as `txn.ErrConflict` | `TestConcurrentDeleteInsertSameKeysOnlyConflicts` |
| T16 | **Closed** | New (definitions lost in backups, found with mysqldump): FULLTEXT keys were parsed and discarded, SHOW CREATE TABLE never listed full-text indexes, and the CLI dump and CREATE TABLE LIKE wrote storage classes (TEXT, REAL) instead of declared types, dropping VARCHAR/DECIMAL/TINYINT limits and UNSIGNED/ENUM checks from restored tables. A dropped full-text index was resurrected on reopen (its catalog entry was never deleted) and DROP TABLE left full-text and vector indexes behind, so reloading a dump failed. All fixed; full-text indexes follow column/table renames and DROP COLUMN | `TestFullTextKeysSurviveShowCreate`, `TestFullTextIndexesFollowDDL`, `TestCreateTableLikeKeepsDeclaredTypes` |
| T17 | **Closed** | New (read-your-writes, found by the extended index differential test): `executeJoinChainForGroupBy` read joined base tables straight from their trees, so inside a transaction a JOIN with GROUP BY missed the transaction's inserted rows and saw its updated/deleted rows as before. It now uses `resolveJoinTable` (pending writes and RLS) like the non-grouped join | `TestOrmShapedQueriesUseIndexes`, `TestIndexDifferential` (joins and subqueries vs derived-table scans) |
| T18 | **Closed** | New (inconsistent backups, found with mysqldump under load): LOCK TABLES was a no-op, so mysqldump's default dump of a server taking writes mixed moments (a conserved total came out 200,012 instead of 200,000); FLUSH TABLES did not parse (`--lock-all-tables` failed). Session table locks now hold back other sessions' writes and COMMITs on locked tables; FLUSH TABLES WITH READ LOCK on all; LOCK TABLES needs SELECT on its tables, the global lock admin. `--single-transaction` remains snapshot-less | `TestTableLocksHoldBackWriters`, `TestTableLockWaitEndsWithContext` |
| T19 | **Closed** | New (data loss and silent wrong results): multi-table DELETE/UPDATE had their own row handling. ON conditions were folded into WHERE (a LEFT JOIN delete of orphans deleted nothing); target rows came from the tree (the transaction's own writes were skipped); a joined DELETE wrote the tree directly, so ROLLBACK lost the rows; only the first PK column identified a row (composite keys untouched); a joined UPDATE skipped UNIQUE/CHECK. The join now yields the target rows (`joinedDeleteAsSingle`, `updateWithJoinLocked` with `query.PredicateFunc`) and the single-table paths apply them. Also a failed DELETE's rollback now always rebuilds indexes | `TestMultiTableDeleteAndUpdate`, `TestDeleteSoftDeleteFailureKeepsIndexEntries` |
| T20 | **Closed** | New (data loss): partitioned tables. WAL replay parsed `table:partition:key` as table `table`, key `partition:key`, so every committed write to a partitioned table was lost in a crash; DELETE (applied directly for partitioned tables) recorded undo against the table's unused main tree, so ROLLBACK lost the rows; `getInsertTargetTree` routed a multi-row INSERT by its first row. Also direct writes logged under the catalog txn ID while autocommit commits under the manager's ID, so their records had no commit record. Fixed: `replayTree`, `partitionTreeForRow`, undo `tableTree`, `appendDirectWAL`/`directWAL` | `TestPartitionedDeleteRollbackAndRecovery`, `TestForeignKeyActionsSurviveCrash` |
| T21 | **Closed** | New (data loss after a crash; differential test of crash vs clean reopen): AUTO_INCREMENT counters were not raised past replayed rows (duplicate key on the next INSERT); WAL records written before a DDL were replayed over rows the DDL rewrote (DROP COLUMN) or into a recreated table of the same name; materialized views, triggers, procedures, policies, collections and FTS/vector indexes were not persisted by DDL (`isSchemaDDL`). DDL now truncates the WAL after its full flush (`persistSchema` checkpoints) and `raiseAutoIncrementToKeysLocked` runs after replay | `TestCrashRecoveryMatchesCleanShutdown` |
| T22 | **Closed** | New (data corruption on restore, found with mysqldump --hex-blob): `0x..` literals were numbers, so BLOB values written as `0x0102FF` were stored as 66303; binary result columns were declared as UTF-8 text, so dumps did not even use hex. Hex/bit literals are binary strings with numeric reading only in numeric contexts (`StringLiteral.Hex`, `query.NumericHexOperands`, `hexForColumn`, `CastExpr.Operand`); BLOB/BINARY/VARBINARY results carry the BLOB hint (binary charset). Round trip of a --hex-blob dump verified byte for byte | `TestHexLiterals`, `TestBinaryColumnsDeclaredAsBlob` |
| Q19 | **Closed** | New: `DEFAULT CURRENT_TIMESTAMP` stored the literal text 'CURRENT_TIMESTAMP' (the keyword parsed as an identifier and the value evaluator returned its name); niladic `CURRENT_DATE`/`CURRENT_TIME`/`CURRENT_TIMESTAMP`/`LOCALTIME[STAMP]` now parse as function calls unless quoted (`Token.Quoted`), and value expressions fall back to the scalar function table | `TestCurrentTimestampKeywords` |
| Q20 | **Closed** | New (silent wrong results): grouped/aggregate joins ignored USING and NATURAL and ran a cross join; an unqualified USING column of a RIGHT/FULL join read the left table; chained USING compared against the previous table; a grouped-join expression aliased with a column name returned the column. `normalizeUsingJoins` turns USING/NATURAL into ON conditions over the merged column before execution | `TestUsingAndNaturalJoins` |
| Q21 | **Closed** | New (silent wrong results, data not changed): a WHERE on the first column of a composite UNIQUE index (`UNIQUE (a, b)`, `WHERE a = ?`) point-looked-up the value alone, which matches no key of the composite index, so SELECT returned no rows, COUNT(*) returned 0 and UPDATE/DELETE reported success with 0 rows affected. Composite indexes are now searched by prefix (`useIndexForExactMatch`) | `TestCompositeUniqueIndexPrefixLookup` |
| Q22 | **Closed** | New (silent wrong results): an `AS OF` query with a WHERE on an indexed column was answered through the index, which holds only live rows, so rows deleted after the AS OF time were missing. AS OF queries scan the table | `TestAsOfIgnoresIndexes` |
| Q23 | **Closed** | New (silent wrong results, writes skipped): a composite index has no entry for a row with NULL in any of its columns, yet `WHERE first_col = ?` used any index starting with that column (picked in map order), so SELECT/COUNT missed rows and UPDATE/DELETE skipped them whenever a later column was NULL (`UNIQUE (b, d)`, `INDEX (g, b)`). `lookupIndexFor` prefers a single-column index and uses a composite one only when its other columns are all NOT NULL. Found by an indexed-vs-unindexed differential test | `TestIndexDifferential` |
| Q24 | **Closed** | New (silent wrong results): a set operation in a derived table or CTE ignored its own ORDER BY, LIMIT and OFFSET (`(SELECT ... UNION SELECT ... ORDER BY 1 LIMIT 1) x` returned every row), INTERSECT ALL kept every matching left copy and EXCEPT ALL removed all of them, and differing column counts were not checked (`executeCTEUnion`, `applySetOpOrderLimit`). Expression subqueries now accept set operations (`IN (SELECT ... UNION ...)`, scalar, EXISTS; `parseSubquerySelect`) and `op ANY/SOME/ALL (subquery)` comparisons with three-valued results (`InExpr.Compare`, `EvalQuantifiedSubquery`) | `TestSubquerySetOperationsAndQuantifiers` |
| Q25 | **Closed** | New (ORM compatibility, found with Sequelize 6): `x LEFT JOIN (a INNER JOIN b ON c1) ON c2` did not parse; flattening it would have turned the outer LEFT JOIN into an inner one for b and dropped x rows. The group now runs as a derived table with alias-keyed columns (`expandJoinGroups`, `catalog_join_group.go`) and its tables are authorized like any other (`collectTablesFromTableRef`) | `TestNestedJoinGroups`, `TestJoinGroupTablesAreAuthorized` |
| Q26 | **Closed** | New (MySQL semantics, silent wrong results): declared `*_ci` collations were reported but ignored; every comparison, UNIQUE check, GROUP BY and DISTINCT was byte-wise, so lookups by e-mail missed case variants and UNIQUE admitted them. Case-insensitive columns (own COLLATE or the table default) now fold in comparisons, LIKE/IN/BETWEEN, joins, grouping, DISTINCT, ORDER BY, UNIQUE and index keys (`IndexDef.Folded`); `BINARY`/`COLLATE` operands are honored. Results checked against MySQL 8.4. Remaining: ci primary keys stay byte-wise unique; `IN (SELECT)`, MIN/MAX and derived-table columns do not fold | `TestCaseInsensitiveCollations`, `TestTableDefaultCollation` |
| Q27 | **Closed** | New (silent wrong results, found with EF Core): over a derived table, a view evaluated as one or a materialized CTE (`applyOuterQueryAggregates`), an aggregate inside an expression (`COALESCE(SUM(x), 0)`, `MAX(x) * 2`) was evaluated as if the outer function were the aggregate and returned NULL, or failed without GROUP BY; HAVING and ORDER BY saw only the SELECT list and swallowed errors, so `HAVING SUM(x) > 5` dropped every group. Nested aggregates, HAVING and ORDER BY are now computed over each group's rows | `TestAggregateExpressionsOverDerivedTables` |
| P11 | **Closed** | New: `SELECT COUNT(*) ... WHERE col = ?` scanned and decoded the whole table even when `col` was indexed and `SELECT *` with the same WHERE was an index lookup (130 ms vs 5 us at 160,000 rows); the COUNT(*) fast path now counts the index's candidate rows | `TestIndexLookupDoesNotScanIndex` |
| P12 | **Closed** | New: `WHERE col IN (...)`, `OR` of indexable equalities and `BETWEEN` on an INTEGER key scanned the whole table even with a primary key or index on the column (200 ms per query at 200,000 rows vs 30 µs for `col = ?`). `indexCandidateKeys` serves them as one lookup per value (BETWEEN up to 1,024 values), deduplicated and sorted into table order; the full WHERE is still evaluated on every fetched row | `TestInOrBetweenUseIndexes`, `TestInListLookupOrderAndDuplicates`, `TestIndexDifferential` |
| P13 | **Closed** | New: `pk > ?` / `pk >= ?` / wide `BETWEEN` on a single INTEGER primary key (keyset pagination) scanned the whole table. Integer keys are zero-padded, so non-negative ones sort numerically; a range with a lower bound >= 0 holding under a quarter of the table is read from the table tree's sorted key set (`pkRangeKeys`, `BTree.KeysInRange`). Upper bounds alone and negative bounds still scan (negative keys do not sort numerically) | `TestInOrBetweenUseIndexes`, `TestInListLookupOrderAndDuplicates`, `TestIndexDifferential` |
| P14 | **Closed** | New (found with sysbench oltp_read_write, 2 x 100,000 rows: 21 tps): statements after a transaction's first write to a table scanned it (`useIndexForQueryWithArgs` refused indexes while writes were buffered), every SQL COMMIT rewrote whole table trees (`commitFlushTableTrees`, already removed from `Tx.Commit` in 72211ae), and filtered SUM/AVG/MIN/MAX scanned the table. Index candidates now include the transaction's written keys, the commit-window flush is gone, and the aggregate fast path reads index candidates: about 600 tps | `TestIndexesServeTransactionsWithPendingWrites`, `TestSQLCommitIsDurableWithoutFlush` |
| O10 | **Closed** | New: mysqldump output could not be imported (executable comments, LOCK TABLES, DISABLE KEYS, unsigned/enum columns, in-table KEY definitions and table options were errors) and `SET FOREIGN_KEY_CHECKS=0` was ignored, so children dumped before their parents were rejected. The parser accepts the dump syntax and FOREIGN_KEY_CHECKS is a per-connection session setting | `TestMySQLDumpImports`, `TestSessionForeignKeyChecks` |
| O11 | **Closed** | New: the MySQL server answered every `SELECT @...` itself with one hard-coded column picked by substring (Connector/J's connect-time variable query got one column; `@@session.x` failed in the engine) and `SELECT @v` ignored `SET @v`. Variable queries run in the engine; session variables are substituted at parse time per connection | `TestMySQLSessionVariables`, `TestSessionUserVariablesInStatements` |
| O12 | **Closed** | New: the MySQL server took statements of at most 10,000 bytes (while reporting `@@max_allowed_packet` = 64 MiB) and closed the connection on a larger one without an error; the parser stopped at 1 MiB, 65,536 tokens and 4,096-item lists (IN lists, VALUES rows); result values were capped at 1 MiB. Any sizeable bulk INSERT or mysqldump import failed with "invalid connection". Statements now go up to `max_allowed_packet` (`-mysql-max-allowed-packet` / `[mysql] max_allowed_packet`, default 64 MiB), a larger one gets error 1153 (after its packet is drained, so the client reads it), the parser takes 64 MiB / 4M tokens / 1M-item lists, and a result row may fill one 16 MiB packet | `TestMySQLMaxAllowedPacket` |
| O13 | **Closed** | New: `KILL [QUERY \| CONNECTION] id` failed to parse and `SHOW PROCESSLIST` listed no connections, so a runaway query could not be stopped from another connection and Connector/J's query timeouts (`KILL QUERY`) failed. The MySQL server now tracks each connection's running statement (`clientActivity`), cancels it on KILL QUERY, closes the connection on KILL [CONNECTION] / COM_PROCESS_KILL, and lists connections in SHOW [FULL] PROCESSLIST; non-admin users see and kill only their own connections | `TestMySQLKillAndProcesslist`, `TestMySQLKillPermissions` |
| O14 | **Closed** | New: every statement error reached MySQL clients as error 1 with SQLSTATE 42000, so drivers and ORMs could not tell a duplicate key (1062) from a foreign key violation (1451/1452), a missing table (1146) or a commit conflict they should retry (1213, SQLSTATE 40001); and `sanitizeMySQLError` cut every message at its first "/" ("duplicate value 'a/b'" became "(internal error)"). Engine errors are mapped to MySQL codes and SQLSTATEs (`mysqlErrorCode`, `pkg/protocol/mysql_errors.go`), and only path-like tokens are redacted | `TestMySQLErrorCodes`, `TestSanitizeMySQLError` |
| O15 | **Closed** | New: column types were reduced to storage classes at CREATE TABLE (DATETIME and TIME became TEXT, VARCHAR(255) TEXT, INT INTEGER), and result columns were declared by the Go types of their values, so DATETIME columns reached MySQL clients as strings (mysql2 gave no Date, go-sql-driver's parseTime and Connector/J's getObject no timestamps, JSON no objects) and information_schema/DESCRIBE showed `text`/`bigint` for every declared type, misleading schema introspection (Prisma, ORMs). The declared type is kept (`ColumnDef.SQLType`), information_schema shows it (`mysqlDeclaredColumnType`), plain column references in a result carry it (`declaredResultTypes`) for temporal and JSON columns whose values have that form, and the binary protocol sends temporal values packed | `TestMySQLDeclaredColumnTypes`, `TestDescribeColumns` |
| O16 | **Closed** | New: COM_STMT_PREPARE learned a statement's columns by running it with NULL parameters. `LIMIT ?` therefore failed at prepare ("LIMIT must be a non-negative integer"), so every server-side prepared paginated query failed (go-sql-driver's default, mysql2's execute, Connector/J server prepared statements); `WHERE id = ?` scanned the whole table on every prepare (50 prepared point queries on 100,000 rows: 2.1 s, each as slow as a table scan); preparing `SELECT GET_LOCK(...)` took the lock. `DB.PrepareColumns` runs SELECTs with LIMIT 0 (which `scanTableRows` answers without reading) and without lock side effects | `TestMySQLPrepareProbe` |
| O17 | **Closed** | New (MySQL compatibility): generated columns (`AS (expr) [VIRTUAL\|STORED]`) did not parse, so schemas using them, and dumps of such schemas, could not be loaded. They are stored and computed on every write path (insert validators, UPDATE, joined UPDATE, foreign key actions: `computeGeneratedColumns`), explicit values are refused (3105), and the CLI dump omits them so its restore does not fail | `TestGeneratedColumns`, `TestDumpRestoreGeneratedColumns` |
| O18 | **Closed** | New (operations): there was no way to verify a table's indexes against its rows short of rebuilding them, and MySQL's maintenance statements (used by mysqlcheck, Workbench, online schema change tools) did not parse. `CHECK TABLE` now compares every secondary index with the rows under all commit locks (`Catalog.CheckTable`) and reports missing and stray entries; `REPAIR TABLE` rebuilds them; `ANALYZE`/`OPTIMIZE`/`CHECKSUM TABLE` return MySQL's result sets | `TestTableMaintenanceStatements`, `TestCheckTableFindsIndexDamage` |
| O19 | **Closed** | New (backups, found by running the MySQL 8.4 mysqldump/mysql clients against the server): a mysqldump of a CobaltDB server silently lost every secondary index (SHOW CREATE TABLE did not list them), its DDL (AUTOINCREMENT, REAL for DECIMAL) could not be loaded into MySQL, the dump stopped at the first view or trigger (SHOW CREATE TABLE of a view, SHOW FIELDS of a view, SHOW TRIGGERS failed), and loading any dump with the 8.4 client failed on its first comment line. SHOW CREATE TABLE now prints MySQL DDL with indexes (`Catalog.MySQLCreateTable`), the missing SHOW forms and information_schema tables exist, comment-only queries are OK, and mysqldump's view/trigger DDL parses; dump → load → dump is byte-identical and the dump loads into MySQL 8.4 | `TestMySQLDumpCompatibility` |
| O20 | **Closed** | New (MySQL migration): MySQL trigger bodies (`SET NEW.col`, `IF ... END IF`, `SIGNAL`) did not parse and BEFORE INSERT triggers ran after the row was validated and encoded, so a trigger could not fill or reject a row; a MySQL dump stopped at its first such trigger, and at its first view (parenthesized joins). Trigger bodies now run these statements (`executeTriggerStatements`), BEFORE INSERT runs before validation (row copied off `ts.rowBuf`, which a trigger's own INSERT reuses), a BEFORE UPDATE that changes NEW re-checks the row, SIGNAL reaches MySQL clients as its own error, and the multi-statement splitter keeps `END IF` inside the body | `TestMySQLTriggerBodies`, `TestMySQLTriggerSignalOverProtocol`, `TestSplitStatementsCompoundBodies` |
| O21 | **Closed** | New (monitoring): SHOW STATUS returned no rows and COM_STATISTICS reported the connection's age as Uptime and 0 queries, so MySQL monitoring (mysqld_exporter, mysqladmin, PMM) saw an idle server. The engine counts statements once per client statement (`serverStatus`, `status.go`; Query does not count a statement it hands back to Exec) and protocol servers add connection counters (`DB.AddStatusSource`) | `TestMySQLStatusVariables` |
| O22 | **Closed** | New (operations, found under sysbench load): the production server built `engine.Options` from scratch, so its Maintenance/Scheduler switches were false: no checkpoints, vacuum or analyze ran and the WAL grew until shutdown (unbounded disk use, full replay on restart). `serverEngineOptions` starts from `engine.DefaultOptions()`, and a WAL-size checkpoint (`CheckpointWALBytes`, default 256 MiB) bounds the WAL between interval checkpoints | `TestServerEngineOptionsKeepMaintenanceOn`, `TestCheckpointWhenWALIsLarge` |
| T7 | **Closed** | New: VACUUM (and the default-on AutoVacuum) copied each table and index into a new tree and swapped it in; a transaction that wrote before the swap committed into the old tree and its rows and index entries vanished. VACUUM now deletes expired tombstones in place, each under its commit lock and only if unchanged | `TestVacuumKeepsWritesOfOpenTransactions` |
| P7 | **Partial** | Pages a shrinking tree stops using go to a buffer-pool free list after the flush that dropped them, and on open every page no loaded tree references is free; `NewPage` reuses them first. Pages of tables/indexes dropped in a running database are reclaimed on the next open (a DROP can still be rolled back, and a transaction may hold the old tree). The file never shrinks | `TestDataFileStopsGrowingWhenPagesAreFreed`, `TestReusedPagesSurviveCrashes`, `TestBufferPoolReusesFreedPages` |
| P8 | **Closed** | Logical WAL records longer than 64 KiB set a flag in the type byte and carry a 32-bit length in the (unused) PageID field; rows up to 16 MiB commit and replay. Older WALs read unchanged; older binaries reject a long record as an unknown type | `TestWALRecordsLargerThan64KiB`, `TestRowsLargerThan64KiBSurviveCrashRecovery` |
| P9 | **Closed** | New: foreign key checks scanned whole tables: every child INSERT/FK-changing UPDATE decoded the entire parent table to find its parent (quadratic bulk loads: 80,000 children of 40,000 parents did not finish in 5 minutes), and every parent DELETE/UPDATE decoded the entire child table even with an index on the foreign key. The parent is now found by a primary-key point lookup (`referencedRowFoundByPK`, falling back to the scan only on a miss) and the children through an index on exactly the FK columns (`referencingKeysFromIndex`), a range lookup since P10 | `TestForeignKeyLookupsDoNotScanTables`, `TestForeignKeyLookups` |
| P10 | **Closed** | New: every non-unique index equality lookup (`WHERE col = ?` on an indexed column, FK child lookups) walked every key of the index tree and sorted the matches, because the tree is hash shards: 10 ms per lookup at 200,000 rows versus 6 µs for primary-key and unique lookups. A sorted key set built on the tree's first lookup and maintained on writes serves bounded scans (64 µs). Trees that are never looked up by range pay nothing; looked-up trees pay ~10-25% on writes | `TestRangeScanMatchesShardScan`, `TestSortedKeysUnderConcurrentWrites`, `TestKeyOrderChunks`, `TestIndexLookupDoesNotScanIndex` |
| T6 | **Closed** | New: `SELECT … FOR UPDATE` recorded its read set in a pass separate from the result scan; a write between the two (autocommit or commit) made it record a newer row than it returned, so a lost update passed validation (~0.5% of commits on `:memory:`, also on disk). FOR UPDATE statements now hold `Catalog.forUpdateMu` exclusively, writers hold it shared. T4 itself stays open: a statement-wide reader lock fixed it but cut write throughput under concurrent scans from ~190K to ~1.1K rows/s | `TestForUpdateMixedWithAutocommitLosesNoUpdate` |
| P2 | **Closed** | A rollback journal (`<db>-journal`) saves the original bytes of every range an epoch overwrites, fsynced before the data write; epochs end only on consistent images (checkpoint before WAL truncation, schema persist, clean close). Open rolls an interrupted epoch back, then the WAL replays | `TestCrashDuringCheckpointIsRecoverable`, `TestCrashDuringEvictionWritesIsRecoverable`, `TestJournalRollsBackAnInterruptedEpoch` |
| P4 | **Closed** | Every tree root written now carries a CRC-32C of the serialized entries (root formats v1c and v2), verified on every load; a flipped byte fails Open with `btree.ErrTreeChecksum` instead of returning a changed row. Legacy unchecksummed roots still open and gain a checksum on their next flush | `TestTreeChecksumDetectsFlippedBytes`, `TestOpenRejectsFlippedRowBytes` |
| Q8 | **Closed** | Out-of-range ORDER BY/GROUP BY positions, unknown ORDER BY columns and extra aggregate arguments are errors (single-table queries) | `TestInvalidSelectReferencesAreRejected` |

**Remaining for T3:** joins are row-limited but there is no byte-based memory budget (wide rows count like narrow ones), and sorting, grouping and window evaluation do not poll the context (measured: they run for 20-40% of a query's time after its deadline, bounded by the scan that fed them).

**Remaining for F04:** real snapshot reads (Phase 1/2).

**Still open from this list:** exact DECIMAL, plus unqualified outer references in a subquery's SELECT list. These now fail with "column not found" instead of returning wrong results.

**Behavior changes:**
- `SELECT unknown_col FROM t` (single table) now errors, as do `ORDER BY` on an unknown column or out-of-range position, `GROUP BY` out-of-range position, and `SUM(x, 1)`.
- A multi-column IN subquery errors.
- `BeginWith(Serializable)` errors.
- Read-only transactions reject writes at statement time rather than at commit.
- `engine.NewRows` was added for protocol adapters and tests.

---

## 1. Storage and durability (`pkg/storage`, `pkg/btree`, recovery)

**P1 — Critical ✔ — Acknowledged rows vanish at close once a table exceeds ~4 MiB.**
- **Where:** `pkg/btree/btree.go:174` (`maxOverflowPages`; the root page holds at most 1018 overflow IDs) and `:1156`; `pkg/engine/database_lifecycle.go:1136-1152`.
- **What goes wrong:**
  - Past the limit, autocommit INSERTs keep succeeding.
  - Checkpoint, COMMIT, CreateBackup and Close then fail.
  - Close ran `wal.Checkpoint` even when `catalog.Save` had failed, which truncated the WAL.
  - On SIGTERM the server only logged a warning and exited 0.
- **Proof:** `storage/p4_size_cap` → `rows after reopen: 0 of 5000 acknowledged`. `ops/table_cap` shows the same with 20,000 rows.
- **Immediate mitigation:** never truncate the WAL after a failed save, and refuse writes near the limit.
- **Real fix:** see §7.

**P2 — Critical — A crash during a checkpoint or schema persist leaves the database unopenable.**
- **Where:** `btree.go:1230-1281` (in-place rewrite), `wal.go:1018-1080`, `buffer_pool.go:426`.
- **What goes wrong:** there is no shadow paging, no full-page images in the WAL, and no double-write. Recovery is logical and runs after `Catalog.Load`. If a page write is cut short, Load fails and the WAL is never replayed.
- **Proof:** `storage/p2_torn_ckpt` → 20 of 20 trials fail with `corrupt root page` / `failed to load overflow page`.

**P3 — High ✔ — Checkpoint does not flush index trees but still truncates the WAL.**
- **Where:** `pkg/engine/database_api.go:156`. Only `FlushTableTrees` was called; the manual checkpoint and the 5-minute auto checkpoint behave the same.
- **Proof:** `storage/p1_index_ckpt` → after a crash, `full scan rows = 50  index-lookup rows = 0`. Queries that read through the index silently return nothing.

**P4 — High — Data pages have no checksum.**
- **Where:** `buffer_pool.go:294`, `page.go:142`. Only the meta page has a CRC.
- **Proof:** `storage/p7_bitrot`. Two bytes flipped on disk came back as a changed value (`owner="mlice-…"`) with no error.

**P5 — Medium — A corrupt final WAL record makes the database unopenable.**
- **Where:** `wal.go:311-313`. A CRC failure on the last record is treated as fatal.
- **Proof:** `storage/p5_wal_tail`. Appending 64 zero bytes, or flipping the last byte, gives `WAL is corrupted`. There is no repair tool.

**P6 — Medium — The database cannot exceed RAM, and every COMMIT costs O(table size).**
- **Where:** `btree.go:252` (`loadFromPages`), `database.go:503` (`FlushTableTrees`).
- The in-memory tree is a set of hash shards, so `BTree.Scan(start, end)` walked every key of the tree whatever the range and sorted the matches: a non-unique index equality lookup was O(index size) (10 ms per lookup at 200,000 rows). A tree now keeps a sorted key set (`keyOrder`, `pkg/btree/key_order.go`) built on its first scan with a start key and maintained by every write from then on; a range covering under a quarter of the tree reads only its keys (64 µs at 200,000 rows). Table trees, which are scanned whole, do not build it (row P10).

**P7 — Medium — There is no free list, so the file only grows.**
- **Where:** `FreeListID` is never used; `btree.go:1162` leaks the pages of a tree that shrinks.
- **Proof:** `storage/p6_growth`. CREATE/DROP cycles grew the file from 147 to 872 pages; VACUUM never shrinks it.

**P8 — Low — Rows larger than ~64 KB cannot be written** (the WAL record length is a uint16). The error is clean, but there is no overflow support.

**Suspected (not proven):**
- A failure to persist the salt only logs a warning (`database_lifecycle.go:363,391`); open should fail instead.
- Page AEAD binds only the file offset, so putting back an older ciphertext of the same page goes undetected (rollback).
- `SyncOff` (=0) cannot be selected; it silently becomes `SyncNormal`.
- ~~A REPLACE's uncommitted effect can be made durable by a checkpoint.~~ No longer possible: every REPLACE form is buffered until COMMIT (F03).

## 2. Transactions and concurrency

**T1 — Critical ✔ — Secondary UNIQUE constraints are not enforced.**
- **Where:** `pkg/catalog/catalog_insert.go:145`, `catalog_txn.go:456`.
- **What goes wrong:**
  - Unique index keys are not re-validated at commit.
  - On a disk database the engine wraps every autocommit statement in an implicit transaction (`pkg/engine/database.go:321`), so `autocommitWriteMu` is skipped.
  - `integration/write_integrity_test.go` only tests `:memory:`, so it never caught this.
- **Proof:**
  - `txn/interleave`: two transactions insert the same email and both commit → `rows_with_email=2`, on memory and disk. The PK equivalent correctly reports a conflict.
  - `txn/uniqdisk`: 16 concurrent autocommit INSERTs on a disk database → `accepted=16 stored=16`, still 16 after reopen.

**T2 — High ✔ — On `:memory:`, mixing autocommit with explicit transactions loses updates.**
- **Where:** `catalog_update.go:46`. The autocommit path never joins commit validation, and `commitMu` and `autocommitWriteMu` are separate locks.
- **Proof:** `txn/mixctr` → 906 of 3,090 successful increments lost. In the bank stress test the total ended at 18,972 instead of 20,000.

**T3 — High — No timeout or cancellation once a SELECT starts, and no per-query memory limit.**
- **Where:** `pkg/catalog` contains no `ctx.Done()` checks at all, and results are fully materialized.
- **Proof:** `txn/timeout`. With a 200 ms context, `COUNT(*) FROM t a, t b` ran 2.8 s, peaked at 958 MB, and returned no error. A three-way join got the process OOM-killed (exit 137).

**T4 — Medium ✔ — Commits are not atomic to readers (fractured reads).**
- **Where:** `applyCommittedBatchWrites` (`catalog_txn.go:628`) applies rows one at a time, and SELECT releases `c.mu` during the scan.
- **Proof:** the final total was correct (20,000), but 11,520 concurrent SUM queries saw a wrong total. This is weaker than PostgreSQL/MySQL Read Committed and is not documented in Known Limitations.

**T5 — Low — The pending-write buffer is unbounded** (~850 B per row; a 200k-row UPDATE adds +170 MB). Rollback releases the memory correctly.

**Fine:**
- `-race -short` is clean on catalog, engine, txn, storage and btree.
- No hangs, deadlocks or panics under stress.
- Savepoint/RELEASE, FOR UPDATE, PK conflicts and AUTO_INCREMENT uniqueness are correct.

## 3. SQL correctness (silent wrong results)

Method: differential testing against sqlite3 3.46, hand-computed MySQL semantics, and indexed vs. unindexed comparison. Proof: `cd .temp_files/audit_20261026/sql && ./cob proofs.sql`.

**Q1 — High ✔ — `NULL NOT IN (empty subquery)` returns NULL instead of TRUE.**
- **Where:** `catalog_eval.go:680`, `:658`.
- **Effect:** rows containing NULL are silently dropped.

**Q2 — High ✔ — BETWEEN with a NULL bound is never FALSE.**
- **Where:** `catalog_eval.go:704`.
- **Example:** `5 BETWEEN NULL AND 3` → NULL; the correct result is 0. `NOT (…)` filters return the wrong set of rows.

**Q3 — High ✔ — Window functions over an aggregate after GROUP BY are wrong.**
- **Where:** `catalog_window.go:138-201`.
- **Example:** `RANK() OVER (ORDER BY SUM(sal) DESC)` gives every row rank 1. `SUM(COUNT(*)) OVER ()` returns NULL.

**Q4 — High ✔ — `ON CONFLICT … DO UPDATE SET v = excluded.v` reads the existing row, not the proposed one.**
- **Where:** `pkg/engine/database_dml.go:194`.
- **Example:** expected `1|51|7`, actual `1|65|0`.

**Q5 — Medium — Ambiguous unqualified columns do not raise an error.** `SELECT x FROM a JOIN b …` silently binds to one of the tables.

**Q6 — Medium ✔ — Integer overflow silently becomes a float and is stored as a float in an INTEGER column.**

**Q7 — Medium ✔ — INTEGER/DECIMAL types are not enforced; DECIMAL is really float64.**
- An INTEGER column accepts `'notanumber'`.
- `p = 0.3 - 0.1` fails to match the `p = 0.2` row.

**Q8 — Medium ✔ — Invalid `ORDER BY nosuch`, `ORDER BY 5`, `GROUP BY 5` and `SUM(x,1)` are accepted.** `GROUP BY 5` collapses the result to a single row.

**Q9 — Medium — Multi-column IN subqueries are accepted, and only the first column is used** (`catalog_eval.go:690`).

**Q10 — Low-Medium ✔ — Date handling is wrong.**
- `DATE('2024-01-31','+1 month')` silently ignores the modifier.
- `CAST('2024-1-2' AS DATE)` is not normalized and is compared as a string.

**Q11 — Low — NULL ordering is inconsistent.** A plain ORDER BY puts NULLs last, UNION puts them first; MySQL puts them first in ASC.

**Divergences (not bugs, but should be documented):**
- ANY/ALL are unsupported (parse error).
- `=` and `LIKE` are case-sensitive, whereas MySQL's default collation is case-insensitive. Applications written for MySQL may silently get fewer rows.
- `1e308*10` → `+Inf`.

**Fine:**
- Three-valued logic; COUNT/SUM/AVG; all join types.
- Correlated subqueries; set operations; window frames; CTEs.
- Constraints; statement atomicity; read-your-writes inside a transaction.
- Fast paths and parallel scans match sqlite exactly; across 31×60 fuzz queries, indexed and unindexed results were identical.

## 4. Server, protocol and authorization

**S1 — High ✔ — An unauthenticated attacker can lock out the only admin account.**
- **Where:** `pkg/auth/auth.go:373-383`, `:529-556`. Lockout is keyed only by username: 5 failures → 5 minutes.
- **Effect:** 5 attempts every 5 minutes keep the server unusable indefinitely. The error message is the same as for a wrong password, so operators cannot see why.

**S2 — High — Pre-authentication memory DoS through Argon2id.**
- **Where:** `auth.go:174-176`, `:454-462`; `pkg/server/server.go:660`.
- **What goes wrong:** each attempt allocates 64 MiB and concurrency is unbounded.
- **Proof:** `server/p2_argon` → 1.5 GiB after 24 attempts. With 1000 connections this reaches ~64 GiB.

**S3 — High ✔ — `CREATE FOREIGN TABLE` reads any file the server process can read.**
- **Where:** `pkg/fdw/csv.go:62-66`, `:220-224`. There is no directory allow-list.
- **Proof:**
  - `server/p3_fdw`: a 0600 "private key" file was read over MySQL.
  - A user with only CREATE privilege created a foreign table on `/etc/passwd`.
- **Extra impact:** statement replication runs the same statement against the replica's local filesystem.

**S4 — Medium — The server has no user management.**
- There is one admin account; no `CREATE USER`/`GRANT`.
- With default startup the generated password is never shown.

**S5 — Medium — MySQL authorization checks the first keyword only, and only globally.**
- **Where:** `pkg/protocol/mysql.go:952-1004`.
- **Effect:**
  - Table-level GRANT does not work.
  - A user with DROP+CREATE can drop another user's RLS policy and add `USING (1=1)`, bypassing RLS entirely.

**S6 — Medium — Security settings in the server config are silently ignored.**
- **Where:** `cmd/cobaltdb-server/config.go`.
- **What goes wrong:**
  - `encryption_enabled`, `audit_*`, `[replication]`, `rls_enabled`, `sync_mode` and `slow_query_*` are never read.
  - A non-existent `-config` path is silently ignored.
  - ~~Failed logins are not written to the audit log.~~ **Closed:** every login attempt on both protocols (user, client address, mechanism, outcome) goes to the audit log through `Authenticator.SetAuthEventHook` → `DB.LogAuthEvent` (`TestAuthEventHookReportsEveryLoginAttempt`, `TestLogAuthEventWritesTheAuditLog`, verified end to end with the server binary).
- **Result:** the standalone server cannot use encryption, auditing, replication or backup, although the README says otherwise.

**S7 — Medium — `BIGINT UNSIGNED` parameters are stored with the wrong sign.**
- **Where:** `mysql.go:1917-1922`.
- **Example:** `2^64-1` → `-1`.

**Suspected (not proven):**
- ~~The MySQL listener has no TLS; remote access requires `-allow-cleartext-auth`.~~ **Closed:** with `-tls` the MySQL listener advertises `CLIENT_SSL`, upgrades clients and refuses plaintext ones unless `-allow-cleartext-auth` is set (`TestMySQLProtocolTLS`). `caching_sha2_password` is still not offered.
- The native protocol waits 300 s before authentication with no separate limit.
- `-max-connections` is not applied to the MySQL server.

**Fine:**
- ~6000 malformed packets and 300 pre-auth garbage connections: no panics or leaks.
- Constant-time comparisons; `admin/admin` is rejected.
- The health endpoint is on loopback; admin endpoints require a token.
- No hardcoded secrets.

## 5. Operations

**O1 = P1** (once a table exceeds ~4 MiB, Checkpoint and CreateBackup also fail).

**O2 — High ✔ — A hot backup taken during DDL reports success but cannot be opened.**
- **Where:** `pkg/engine/database.go:250-257` (`persistSchema` → `FlushAll`), `buffer_pool.go:426`.
- **What goes wrong:** `FlushDirty` ignores `flushSuspended`. Because the CRC is computed over the torn bytes, the checksum cannot catch it.
- **Proof:** `MODE=ddl go run ./.temp_files/audit_20261026/ops/backup_ddl` → `corrupt root page 2`.

**O3 — High — `cobaltdb-migrate` never connects to the server.**
- **Where:** `cmd/cobaltdb-migrate/main.go:36,44`; `sdk/go/cobaltdb.go:343-369` (the SDK is embedded-only).
- **What goes wrong:**
  - host/port are ignored; it creates a `./cobaltdb` file in the working directory.
  - A file with more than one statement fails with a parse error.
  - There is no lock between concurrent migrators.

**O4 = S6.**
- In addition, the documented online backup (`cobaltdb-cli -path … backup`) opens the live file from a second process. This is the same data-loss scenario as F01.

**O5 — Medium — The bundled Prometheus never collects any metrics.**
- `monitoring/prometheus.yml` has no token.
- The docs say `/metrics`; the real path is `/metrics/prometheus`.

**O6 — Low — An unknown backup type (`differential` included) silently becomes a full backup** (`database_api.go:272-279`).

**O7 — Low — Documentation and release process.**
- The README claims snapshot isolation, lock-free MVCC and active deadlock detection; per CLAUDE.md none of these is true.
- Release: no `-trimpath`, no signing, no release workflow; the migrate binary is not in the release.
- CHANGELOG has no v0.6.1 section.
- Stale `COBALTDB_*.md` reports remain at the repository root.

**Suspected (not proven):**
- ~~`Dockerfile.backup` tars a live volume, which is not crash-consistent.~~ **Closed:** the sidecar is removed; the server takes scheduled hot backups itself (`-backup-dir`, `-backup-interval`, `-backup-keep`; `Options.Backup.Interval`), enabled in both compose files (`TestScheduledBackupsRunAndArePruned`).
- Replication has no divergence detection.
- There is a format version, but no upgrade or migration path.

**Fine:**
- Full + incremental restore chains are correct.
- On SIGTERM, committed data is preserved.
- `/health` and `/ready` work.
- The replication link requires TLS and a token.
- CI runs the race, integration and coverage gates.

---

## 6. Still open from earlier rounds (F01–F17)

**Re-verified today (all still reproduced):**

| ID | Finding |
|---|---|
| F01 | Two processes can open the same database; data is lost (fixed in Phase 0) |
| F02 | Encrypted backup lacks the salt (fixed in Phase 0) |
| F03 | REPLACE dirty read |
| F04 | Snapshot/Serializable options are not enforced |
| F12 | CTE aggregates bypass RLS |
| F13 | Replication queue is not owned by the transaction |
| F14 | FDW query ignores cancellation |
| F15 | Replication order diverges from commit order |
| F16 | ReadOnly transaction can run DDL |
| F17 | Tx.Exec from another goroutine escapes rollback |

**Not re-run:** F05–F11 (Web UI, protocol reset, compose, toolchain, release, JS SDK). The code has not changed, so they are assumed still open.

## 7. Roadmap

### Phase 0 — Stop the data loss (days)

The highest-value fixes that need no architectural change (status in the table above):

1. **P1:** Close/Checkpoint must not truncate the WAL after a failed save or flush. Refuse writes near the table size limit. The server should exit non-zero when Close fails.
2. **P3:** `DB.Checkpoint` must also flush index trees.
3. **T1:** Validate unique index keys at commit. Serialize the disk autocommit path too. Add a disk variant to `write_integrity_test`.
4. **T2:** Autocommit writes must join the commit validation/lock path.
5. **F01:** Exclusive file lock for the life of the process. **O2:** Block DDL and FlushAll during a hot backup. **F02:** Include the salt in backups.
6. **S3:** Make FDW admin-only with a `secure_file_priv`-style directory allow-list. **S1/S2:** Add a concurrency semaphore for Argon2 and per-IP rate limiting, and tie the lockout to the source rather than letting an attacker trigger it.
7. **P5:** Treat a corrupt final WAL record as end-of-log.

### Phase 1 — Storage engine (the real blocker; weeks to months)

P1, P2, P4, P6 and P7 share one root cause: there is no persistent tree structure. Two options:

- **(A) Recommended:** put a mature, pure-Go KV engine under the existing `btree.KVStore` interface.
  - `cockroachdb/pebble`: LSM, CGO-free, CockroachDB's production engine.
  - `go.etcd.io/bbolt`: B+tree, copy-on-write, single file.
  - What this gives: checksums, crash-safe atomic commits, data larger than RAM, space reclamation, large values.
  - The project drops its own WAL and buffer pool, and encryption moves from page level to value level.
- **(B) Write our own engine:**
  - A real paged B+tree (internal/leaf nodes, split/merge, overflow chains).
  - A CRC32C or GCM tag per page.
  - A free list.
  - Copy-on-write with an atomic meta-page switch, or full-page images in the WAL.
  - ARIES-style physical/logical recovery.
  - This takes much longer and is much harder to verify.

Either way:
- A format version and an upgrade tool.
- Crash-injection tests (in the style of `p2_torn_ckpt`) running continuously in CI.

### Phase 2 — Query execution and isolation

1. **T3:** Context checks in scan, join and sort loops. A per-query memory budget. Streaming results.
2. **T4:** A consistent snapshot per statement. The Phase 1 engine (pebble/bbolt snapshots) provides this directly, and the same machinery also fixes F04.
3. **F04:** Until real snapshots exist, **reject** the Snapshot/Serializable options.
4. **F03, F16, F17:** Defer REPLACE to commit; reject every mutation in a ReadOnly transaction; bind Tx identity to the receiver.
5. **F12:** Carry the RLS context through CTEs, views and fast paths.
6. **SQL bugs:**
   - Q1–Q4 (silent wrong results) first.
   - Then Q5–Q11 and the type system: INTEGER coercion, overflow errors, a real DECIMAL.
   - Turn `proofs.sql` into regression tests and add the sqlite differential fuzzer to CI.

### Phase 3 — Server and security

1. **S4/S5:**
   - `CREATE USER`, `GRANT`, `REVOKE`.
   - Table-level, AST-based privileges (not first-keyword based).
   - Policy ownership.
2. **MySQL TLS:** `CLIENT_SSL` and `caching_sha2_password`.
3. **S6:** Either wire every config setting or make unknown keys an **error**. Write failed logins to the audit log.
4. **S7:** Store unsigned types correctly. **F06:** Roll back on connection reset.

### Phase 4 — Operations and reliability

1. **F13/F15:** Fix replication transaction ownership and commit ordering. Longer term, move to row/WAL-based replication instead of statement-based (which removes non-deterministic function divergence at the root), and add replica divergence detection (checksums).
2. **O3:** `cobaltdb-migrate` should connect over the protocol, support multi-statement files and take a migration lock.
3. **O5:** Fix the Prometheus config and documented paths. **O6:** Make unknown backup types an error.
4. **Documentation:** bring README/FEATURES in line with reality; archive stale reports; update CHANGELOG.
5. **Release:** `-trimpath`, signing and SBOM; pinned govulncheck/gosec versions; a release workflow.
6. **Soak and chaos testing:** SIGKILL loops, disk full, fsync failures.

### Acceptance gate (criteria for going to production)

- Every Critical/High finding in this report and in F01–F17 is closed, and each proof program has become a passing regression test.
- A load test with more than 10 GB of data (larger than RAM) and a SIGKILL crash test pass with zero loss.
- A 24-hour mixed-workload soak test shows no invariant violations (totals, UNIQUE, FK).
- The documentation states only verified guarantees.
