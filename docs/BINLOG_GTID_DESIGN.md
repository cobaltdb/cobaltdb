# MySQL-Compatible Binlog & GTID Design (P06)

Status: **Core library implemented (B1–B4 + B5 wire/reader primitives in `pkg/binlog`).**
Live engine commit-hook and `pkg/protocol` `COM_BINLOG_DUMP_GTID` wiring remain open. Covers task `#29` and scopes
`#30–#31` of [mysql-8.x-compatibility-roadmap.md](agents/mysql-8.x-compatibility-roadmap.md).

## 1. Current State

CobaltDB already has:
- **Durable WAL** (`pkg/storage/wal.go`): `WALRecord` / `WALRecordType`, LSN
  ordering, group commit (`EnableGroupCommit`), deferred batch appends
  (`AppendBatchDeferred`, `AppendStreamDeferred`), AEAD encryption
  (`SetEncryptionCipher`), torn-tail detection (`isTornWALTail`), and continuous
  archiving (`pkg/storage/wal_archive.go`).
- **Native replication** (`pkg/replication/replication.go`): `Manager` ships
  CobaltDB's own `WALEntry` payloads over TLS/mTLS with async/sync/full_sync
  modes, LSN resume, and snapshot fallback. Its master log is in memory, so a
  master restart forces stale replicas onto a snapshot.
- **Process UUID** (`pkg/catalog/catalog_server_variables.go`): `serverUUID()`
  generates an ephemeral UUID per process (not yet persisted to the data
  directory like MySQL's `auto.cnf`).

What is missing for native MySQL interoperability:
- A persisted `server_uuid` bound to the data directory.
- A durable MySQL v4 binary log event stream (`\xfe\x62\x69\x6e` magic,
  `FORMAT_DESCRIPTION_EVENT`, `ROTATE_EVENT`, `GTID_LOG_EVENT`, `QUERY_EVENT`,
  `TABLE_MAP_EVENT`, `WRITE_ROWS_EVENT`, `UPDATE_ROWS_EVENT`,
  `DELETE_ROWS_EVENT`, `XID_EVENT`) with CRC32 checksums.
- Monotonic GTID allocation (`<server_uuid>:<transaction_number>`) at the
  commit boundary, coupled to crash recovery.
- Protocol commands `COM_REGISTER_REPLICA` and `COM_BINLOG_DUMP` /
  `COM_BINLOG_DUMP_GTID`.

## 2. Goals & Non-Goals

### Goals (Phase 1 proof)
1. Persist a stable `server_uuid` in `<data_dir>/auto.cnf` (atomic write,
   `0600`).
2. Assign a monotonic transaction sequence number (`gno >= 1`) to every
   committed write transaction in the WAL commit path.
3. Emit a durable, rotated, CRC32-checksummed MySQL v4 ROW-format binary log
   (`binlog.000001`, `binlog.index`) consumable offline by `mysqlbinlog`.
4. Guarantee crash safety: no committed transaction is missing from the binlog,
   and no rolled-back/partial transaction is ever visible to a consumer.

### Non-Goals (separate future products)
- Automatic failover, leader election, or quorum consensus (see
  [HA_FAILOVER.md](HA_FAILOVER.md)).
- Statement-based or mixed binlog format (ROW-only is simpler and matches
  CobaltDB's existing row-level replication payloads).
- Physical InnoDB redo/undo compatibility or MySQL Shell/AdminAPI.

## 3. Architecture

```
Transaction Commit
        │
        ▼
  1. WAL Append (PREPARE + GTID reservation, fsync via group commit)
        │
        ▼
  2. Engine Apply (B+tree pages, row locks released on commit)
        │
        ▼
  3. Binlog Writer (append GTID_LOG_EVENT + TABLE_MAP + ROWS + XID, CRC32)
        │
        ▼
  4. Persist GTID executed set / recovery cursor (WAL LSN ↔ binlog offset)
```

### Why WAL-first, Binlog-second with Recovery Reconciliation
CobaltDB does not need a full XA two-phase commit between WAL and binlog if
every commit record in `pkg/storage/wal.go` carries:
- `gtid_gno` (`uint64`): assigned monotonically under the commit gate before
  writing the WAL record.
- `binlog_source`: the logical row/DDL payload (already produced for
  `replication.WALEntry`).

On crash recovery:
- Replaying the WAL deterministically yields the last committed `gtid_gno`.
- The binlog writer checks its tail:
  - Any trailing partial/corrupt event (invalid CRC32 or missing `XID_EVENT`)
    is truncated.
  - Any committed WAL transaction with `gtid_gno > last_binlog_gno` is
    re-emitted from the WAL/archive into the binlog before accepting clients
    or dump consumers.
- Result: **exactly-once committed GTID stream** across crashes without
  double-fsync latency on the hot path beyond a single WAL commit + batched
  binlog flush.

## 4. Event Format & File Layout

- Directory: configurable `-binlog-dir` (defaults to `<data_dir>` when
  `-binlog-enabled`).
- Files:
  - `auto.cnf`: persists `server-uuid=<uuid>`.
  - `binlog.000001`, `binlog.000002`, ... (rotated at `max_binlog_size`,
    default 100 MiB, or on `FLUSH BINARY LOGS`).
  - `binlog.index`: newline-delimited list of active segment filenames.
- Header: 4-byte magic `\xfe\x62\x69\x6e`, followed by v4
  `FORMAT_DESCRIPTION_EVENT` (`binlog_version = 4`, `server_version = 8.4.6-CobaltDB`).
- Per transaction:
  1. `GTID_LOG_EVENT` (`<uuid>:<gno>`, `last_committed`, `sequence_number`).
  2. For DDL: `QUERY_EVENT` (database + DDL text).
  3. For DML: `TABLE_MAP_EVENT` + `WRITE_ROWS_EVENTv2` /
     `UPDATE_ROWS_EVENTv2` / `DELETE_ROWS_EVENTv2`.
  4. `XID_EVENT` (for transactional DML).
- Checksum: `BINLOG_CHECKSUM_ALG_CRC32` (4-byte trailing IEEE CRC32 per event).
- Encryption: optional reuse of `storage.EncryptionConfig` if encrypted binlogs
  are required later (explicitly out of scope for the first `mysqlbinlog`
  offline proof).

## 5. Rollout & Verification Slices

| Slice | Scope | Status / Exit Evidence |
|---|---|---|
| **B1** | Persistent `auto.cnf` (`server_uuid`) | ✅ Implemented (`07eac60f`, `pkg/catalog/catalog_server_variables.go`, `pkg/engine/database_lifecycle.go`) |
| **B2** | `GTIDSet` interval tracker & monotonic `GTIDAllocator` | ✅ Implemented (`2dd6ced8`, `pkg/binlog/gtid.go`) |
| **B3** | MySQL v4 writer (CRC32, rotation, `binlog.index`, `VerifySegment`, `TABLE_MAP`, `WRITE`/`UPDATE`/`DELETE_ROWS_EVENTv2`) | ✅ Implemented (`5bb3861a`, `af7e9400`, `f38ca1eb`, `pkg/binlog/writer.go`, `pkg/binlog/rows.go`) |
| **B4** | `RepairSegmentTail` crash recovery (torn tail & dangling `GTID_LOG_EVENT` truncation) | ✅ Implemented (`935e49de`, `pkg/binlog/recovery.go`) |
| **B5** | `COM_BINLOG_DUMP_GTID` / `COM_REGISTER_REPLICA`, `-binlog-dir`, live DDL hook, `SHOW BINARY LOG STATUS` / `SHOW BINARY LOGS`, `FLUSH BINARY LOGS` | ✅ Wired (`d4062934`, `83d63f3c`, `2d83fb11`, `b015553d`, `5a03cb61`, `1349dabc`, `7a02b1d7`); live DML row commit-hook & external `mysqlbinlog` proof remain |

## 6. Open Decisions Before Implementation

1. **Product priority:** Is native MySQL binlog/CDC consumption required for
   target deployments, or is CobaltDB's existing row-based replication sufficient
   for the next release cycle?
2. **Encryption policy:** Must binlog segments be encrypted at rest from B3, or
   is plaintext-with-0600 acceptable while `mysqlbinlog` interoperability is
   proven?
3. **Retention:** Default expiration window (`binlog_expire_logs_seconds`,
   MySQL 8.4 default 30 days) and interaction with existing `-wal-archive-dir`.
