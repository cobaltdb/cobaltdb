# CobaltDB Operations Runbook

This runbook defines the minimum operational checks for a production-oriented
CobaltDB deployment. It is intentionally command-focused so release, on-call,
and incident work use the same gates.

## Release Gate

Run these before cutting a release candidate:

```bash
go test ./...
go test -race ./...
go vet ./...
staticcheck ./...
gosec -exclude=G104 ./...
govulncheck ./...
./scripts/benchmark-gate.sh
```

Required drill tests:

```bash
go test ./pkg/engine -run 'TestWALRecoversCommittedWritesAfterProcessExit|TestWALCrashRecoveryIgnoresOpenTransaction' -count=1
go test ./pkg/engine -run 'TestIncrementalBackupRestoreOpensAsDatabase|TestProductionSoakBoundedCheckpointBackupReopen' -count=1
go test ./test -run 'TestSQLCompatibility' -count=1
go test ./pkg/protocol -run 'TestHandleStmt|TestPreparedStmt|TestCountPreparedParams' -count=1
go test ./test -run 'TestMySQLPreparedStatementExecuteWithParameters|TestMySQL' -count=1
go test ./integration -run 'TestMySQLGoSQLDriverCompatibility|TestMySQLProtocolE2E' -count=1
go test ./pkg/replication -run 'TestSlaveStatusClearsConnectionOnMasterDisconnect|TestReplicateWALWithSlaves|TestWaitForSlavesFullSyncMode' -count=1
go test ./pkg/replication -run 'TestFailoverReadinessReportsTransportIsNotHA|TestPromoteToMasterRequiresExternalFencing|TestPromoteToMasterWithFencing|TestFencePrimary|TestExternallyOrchestratedFailoverDrill|TestRejoinAsReplica' -count=1
go test ./pkg/replication -run TestRejoinAsReplicaPersistsResumeLSN -count=1
go test ./pkg/catalog -run TestVectorIndexMetadataPersistsOnCreateAndDrop -count=1
go test ./pkg/engine -run 'TestVectorIndexPersistsAcrossReopen|TestVectorIndexLargeRebuildAndBackupRestore|TestVectorIndexThousandPlusMixedDMLReopen' -count=1
go test ./pkg/fdw -count=1
go test -race ./pkg/fdw -count=1
go test ./pkg/catalog -run 'TestFDWScanOptionsCarrySimpleWherePredicates|TestFDWProjectionPushdownExpandsRowsForLocalEvaluation|TestFDWMaterializedByteLimit' -count=1
go test ./integration -run 'TestFDWCSVSelect|TestFDWCSVMaxRowsLimitViaSQL|TestFDWCSVProjectionPushdownViaSQL' -count=1
go test ./pkg/query -run TestParseCallProcedure -count=1
go test ./test -run 'TestStoredProcedure|TestTrigger_BeforeAfterOrderAndRowImages|TestInsteadOfTrigger' -count=1
```

Release blockers:

- Failing `go test -race ./...`.
- Crash recovery cannot recover committed WAL writes.
- Open/uncommitted transactions appear after recovery.
- Backup restore cannot be opened as a database.
- Statistically significant benchmark regression above 20% in core paths without
  a documented tradeoff.
- Known high-severity `govulncheck` finding in reachable code.

## Startup

1. Start with WAL enabled for disk databases.
2. Use a page-count `CacheSize` (`-cache`); `1024` means 1024 pages of 4 KiB, not
   bytes. The default is 32768 pages (128 MiB). Tables and indexes are
   disk-paged B+trees, so the buffer pool bounds the memory their pages take.
   Set `-memory-limit` (or rely on the cgroup-derived limit) on memory-bound
   hosts.
3. Enable `StrictSQLParsing` unless the workload depends on legacy permissive
   parser behavior.
4. Set explicit `BackupDir`, `MaxBackups`, and `BackupRetention` values.
5. Enable health/admin endpoints on a loopback or protected network interface.
6. Configure TLS and authentication before exposing wire or MySQL protocol
   ports outside a trusted network.
7. For replication, treat any non-loopback `listen_addr` or upstream `master_addr`
   as TLS-only. Provide a certificate/key pair, an auth token or mTLS, and set
   `ssl_server_name` when the replica dials an address whose certificate name
   differs from the socket address.

Health checks:

```bash
curl -fsS http://127.0.0.1:8420/health
curl -fsS http://127.0.0.1:8420/ready
curl -fsS http://127.0.0.1:8420/healthz
curl -fsS http://127.0.0.1:8420/metrics/prometheus
```

## Backups

Create and list backups (the CLI opens the data file itself, and a data file
is locked by the process that has it open, so stop the server first or use the
server's scheduled hot backups, `-backup-dir`):

```bash
cobaltdb-cli -path ./data/cobalt.cb backup create full
cobaltdb-cli -path ./data/cobalt.cb backup create incremental
cobaltdb-cli -path ./data/cobalt.cb backup create differential
cobaltdb-cli -path ./data/cobalt.cb backup list
```

Restore drill:

```bash
cobaltdb-cli -path ./data/cobalt.cb backup restore <backup-id>
cobaltdb-cli -path ./data/cobalt.cb.restored "SELECT COUNT(*) FROM critical_table"
```

Operational policy:

- Run a restore drill after changing backup configuration.
- Keep at least one recent full backup plus the required incremental or
  differential chain.
- Store backups on storage isolated from the live database volume.
- Alert on failed backup creation, missing backup files, and restore drill
  failures.

## Checkpoint And Recovery

Manual checkpoint from embedded/admin code:

```go
if err := db.Checkpoint(); err != nil {
    return err
}
```

CLI workaround when an explicit checkpoint command is not exposed:

```bash
cobaltdb-cli -path ./data/cobalt.cb backup create full
```

Crash recovery drill:

```bash
go test ./pkg/engine -run TestWALRecoversCommittedWritesAfterProcessExit -count=1
go test ./pkg/engine -run TestWALCrashRecoveryIgnoresOpenTransaction -count=1
```

If recovery fails:

1. Stop writers immediately.
2. Copy the database file and `.wal` file/directory before retrying recovery.
3. Open the copied database in an isolated environment.
4. Compare row counts and checksums against the most recent verified backup.
5. Restore from backup if committed data cannot be recovered safely.

### Moving Unique Prefix Indexes To Prefix Keys

Databases written before unique key prefixes were enforced (for example
`UNIQUE KEY u (s(3))`) keep such indexes with whole-value keys: they open
and work as before, enforce whole values, and the server logs a warning
naming them at startup. They move to prefix keys only through an explicit
`REINDEX <table>` (or `REINDEX` for every table), run outside a
transaction:

1. Take a backup first. After the move the file holds prefix-keyed indexes,
   which older binaries do not read as such, so there is no downgrade.
2. Run `REINDEX <table>`. If rows already share a prefix, it fails with
   the index, the prefix and the rows' keys, and changes nothing: make the
   values differ within the prefix, then run it again.
3. The move holds every write, commit and checkpoint while it rebuilds and
   saves the database image. Its outcome is one of:
   - success: the indexes use prefix keys, durably;
   - an error saying the indexes "keep whole-value keys": nothing moved,
     in memory or on disk;
   - an error saying the indexes "were saved" with prefix keys but the log
     could not be cut: the move is durable; investigate the log's storage;
   - an error saying "the outcome is unknown": the storage failed while
     ending the saved image's journal. Writes are refused; reopen the
     database, which finds either the old or the new indexes whole, and
     check with `SHOW CREATE TABLE` / `CHECK TABLE`.

`REPAIR TABLE` and `CHECK TABLE` never change an index's key format.

## Monitoring

Minimum signals:

- `/ready` status for load balancer routing.
- `/health` status for liveness.
- `/healthz` for the reason: all three answer 503 with an `error` field once
  the database's write-ahead log has failed (a flush or fsync failed, e.g.
  on a full disk); every commit then fails until the server restarts, which
  the server does by stopping itself (see Disk Full). While
  checkpoints fail but commits still succeed, `/healthz` stays 200 and adds
  a `warning` (how many failed since when, and the error): the WAL is not
  cut meanwhile and grows until a checkpoint succeeds.
- `/metrics/prometheus` for query, storage, transaction, slow query, and runtime
  metrics.
- `/transaction-metrics` for transaction counts, timeouts, and long-running
  transactions. Its deadlock and lock timeout counters come from the
  `pkg/txn` lock manager, which the execution path does not use; row lock
  waits and deadlocks are reported by `SHOW GLOBAL STATUS LIKE 'Innodb_row_lock%'`
  and `Innodb_deadlocks`.
- Slow query log entries above the configured threshold.

Alert thresholds should be tuned per workload, but start with:

- readiness failures for more than 2 consecutive checks;
- any sustained increase in transaction aborts or deadlock aborts;
- slow query rate above expected baseline;
- WAL/checkpoint errors;
- backup age exceeding the recovery point objective;
- disk free space below 20%.

## Incident Playbooks

### Replication Disconnect

1. Check master and slave `/metrics/prometheus` and replication status.
2. Confirm the slave reports `Connected=false` after the disconnect.
3. Compare slave `last_applied_lsn` with the master's current LSN.
4. If the retained WAL window no longer covers the slave LSN, run a snapshot or
   backup restore before resuming traffic.
5. Do not promote a slave automatically; use an external runbook with fencing
   until HA consensus and failover certification are implemented.

### Readiness Failure

1. Check `/healthz` and process logs.
2. Confirm disk space and file permissions for the database, WAL, backup, and
   slow query paths.
3. Check `Innodb_row_lock_current_waits` and `Innodb_deadlocks` (SHOW GLOBAL
   STATUS) and `SHOW FULL PROCESSLIST` for lock waits or deadlocks.
4. Drain traffic and restart only after preserving logs and WAL files.

### Disk Full

Drill (a file size limit on the server process, eight writers): while the
WAL could still grow, commits kept succeeding and only checkpoints failed
(`/healthz` warning). When the WAL write failed, every later statement
failed and the probes answered 503. After a restart no acknowledged row
was missing and `CHECK TABLE` reported OK.

1. The server stops by itself about two seconds after its WAL fails
   (logged at ERROR as "database failed, stopping the server") and exits
   with status 1, so systemd's `Restart=on-failure` or Docker's restart
   policy restarts it. An embedding program that sets
   `ProductionConfig.KeepRunningOnDatabaseFailure` keeps it running with
   failing probes instead.
2. Free space on the volume of the database file and its WAL (or grow it):
   until then the restarted server may fail to open or fail again.
3. Once it is up, check `/ready`, then run `CHECK TABLE` on the busiest
   tables. The open replays the WAL.
4. Clients saw errors for the statements that failed. A commit answered
   with "commit applied but not durable" may or may not be in the restarted
   database: check before retrying it.

### High Write Latency

1. Check slow query log and `/transaction-metrics`.
2. Verify no long-running transaction holds row locks other writers wait for
   (`Innodb_row_lock_current_waits`, `SHOW FULL PROCESSLIST`, `KILL`).
3. If WAL growth is high, check that checkpoints run: they run every
   `-checkpoint-interval` (default 5m) and whenever the WAL passes 256 MiB;
   embedded code can call `db.Checkpoint()`.
4. Compare current benchmark gate output against the last release baseline.

### Suspected Data Corruption

1. Stop writes and copy database plus WAL files.
2. Open the copy read-only or in an isolated environment.
3. Run critical count/sum checks.
4. Restore the latest verified backup if checks fail.
5. Keep the corrupted copy for root-cause analysis.

## Production Hardening Flags & MySQL Binlog/GTID Replication

### Server Hardening Controls (`cobaltdb-server` & `config/cobaltdb.conf`)

- `-local-infile=false` (`[mysql] local_infile = false`): Disables
  `LOAD DATA LOCAL INFILE` server-wide (returns MySQL error `3948`).
- `-max-local-infile-bytes <n>` (`[mysql] max_local_infile_bytes`): Bounds the
  total payload bytes accepted in a single `LOAD DATA LOCAL INFILE` stream
  (`0` = unlimited).
- `-health-tls`: Serves `/health`, `/ready`, `/healthz`, `/metrics`,
  `/metrics/prometheus`, and `/stats` over HTTPS using the server's `-tls`
  certificate (recommended whenever `-remote-metrics` is enabled).
- `-index-advisor=false` (`[server] index_advisor = false`): Disables
  synchronous per-query index advisor analysis on latency-sensitive workloads.
- `-server-id <n>` (`COBALTDB_SERVER_ID`): Sets a unique MySQL replication
  server ID (`>= 1`) for outbound MySQL v4 ROW binlog streaming (`-binlog-dir`).

### Inbound MySQL v4 GTID Replication

An admin account (`1227` required for all replication statements) can configure
inbound GTID replication from a MySQL 8.4 or CobaltDB primary:

```sql
CHANGE REPLICATION SOURCE TO
  SOURCE_HOST='10.0.0.10',
  SOURCE_PORT=3306,
  SOURCE_USER='repl',
  SOURCE_PASSWORD='...',
  SOURCE_CONNECT_RETRY=5;
START REPLICA;
SHOW REPLICA STATUS;
```

- Configuration and applied GTID progress persist atomically to `replica.json`
  (`0600`) in the data directory and auto-resume on server restart.
- `SOURCE_SSL=1` upgrades the inbound replication connection to TLS 1.2+ via
  MySQL `SSLRequest` (`CLIENT_SSL`), with optional `SOURCE_SSL_CA='...'` and
  `SOURCE_SSL_VERIFY_SERVER_CERT=1`; if the primary does not advertise
  `CLIENT_SSL`, replication fails rather than downgrading to cleartext.
- For offline/one-shot replay or CLI sync, use `cobaltdb-cli binlog-apply` or
  `cobaltdb-cli binlog-sync` (and `-encryption-key-file` /
  `COBALTDB_ENCRYPTION_KEY_FILE` when opening encrypted databases).

## Known Operational Constraints

- Default transaction isolation is `REPEATABLE-READ` (first consistent read
  establishes a snapshot view, matching MySQL 8.4) with InnoDB-style row locks
  for writes; `READ-COMMITTED` is also supported via `SET TRANSACTION` or
  `[mysql] transaction_isolation`.
- Long-running DDL (index builds, column and primary-key rewrites) runs under
  the shared catalog lock and holds back writes only on the altered table,
  allowing concurrent DML on unrelated tables.
- Replication (native WAL and MySQL v4 ROW binlog/GTID) does not provide
  automated failover consensus.
- Native replication's `-replication-mode` decides what a master crash can
  lose. `async` (the default) acknowledges a commit before any slave has it:
  promoting the slave after a master crash loses the last acknowledged
  transactions (in drills that killed the master under eight writers, up to
  eight rows). `sync` acknowledges a commit only after a slave applied it
  durably, so a promoted slave holds every acknowledged write; it may also
  hold writes whose acknowledgement never reached the client. When no slave
  acknowledges within `-replication-sync-timeout` (5s), `sync` logs a warning
  and continues as `async`, while `full_sync` fails the write instead. In
  `sync` mode each commit also waits a slave round trip.
- Parser compatibility is broad but not strict SQL-standard validation; keep the
  SQL compatibility corpus updated when adding syntax.
