# Storage, transactions, backup and replication readiness — 2026-10-23

Read-only source audit plus executable proofs. No product code patched. Runtime Go 1.26.9, module go.mod pins Go 1.26.0/toolchain 1.26.9. Repo guidance CONTRIBUTING.md and CLAUDE.md read. Initial git status clean. All proofs use existing Go APIs; each creates isolated temporary storage and no external network/service. Proof exits 1 intentionally after `PROBLEM CONFIRMED`.

## S1 — High — Independent opens of the same database silently lose acknowledged data

Location: pkg/storage/disk.go:54-60 (`OpenDisk`), invoked by pkg/engine/database_lifecycle.go:323.

An existing file is opened with O_RDWR and no exclusive ownership lock. Per-instance mutexes, buffer caches and WAL state do not coordinate. A second embedded handle or process can independently modify the same page tree and checkpoint/truncate its shared WAL. Both writers report success; clean shutdown loses a committed insert. This can occur when a second service instance or maintenance tool points at the same data directory.

Proofs:

- `go run .temp_files/prove_storage_dual_open.go`: same process, two handles.
- `go run .temp_files/prove_storage_multiprocess.go`: actual parent/child processes, stdin/stdout barriers control opening/writing order; no sleeps. WAL remains enabled by default. Seed and control single-handle close/reopen succeed. Parent and child each insert a different primary key, every Exec and Close is checked. Final close/reopen should contain all three acknowledged rows.

Observed output of cross-process proof:

```
CONTROL single handle reopen expected=1 actual= 1
EXPECTED second process refused open; ACTUAL child opened successfully
EXPECTED 3 acknowledged rows survive both clean closes; ACTUAL 2
PROBLEM CONFIRMED
exit status 1
```

Recommended remediation: acquire a lifetime OS-level exclusive database lock before reading or mutating data/WAL, reject the second opener, release only when its owning DB closes. Test concurrent processes, failed-open cleanup and path aliases.

## S2 — High — Verified encrypted backups cannot be restored with their original key

Location: pkg/backup/backup.go:365-375 (`CreateBackup` copies database and WAL only), :841-865 (`Restore` installs database and WAL only). Required salt load: pkg/engine/database_lifecycle.go:376-392; encryption KDF: pkg/storage/encryption.go:120-144; sidecar format: :417-460.

EncryptionKey uses a random salt persisted as `<dbpath>.salt`. The backup manifest/payload and Restore omit this sidecar. Full backup verification validates ciphertext byte checksum, so CreateBackup and Restore succeed while the recovered database is unusable. Opening the target generates a different salt, hence a different decryption key. Loss of the original host/source sidecar makes the backup insufficient for disaster recovery even if the original encryption password/key survives.

Proof: `go run .temp_files/prove_storage_encrypted_backup.go`. Creates encrypted database, stores one row, takes default verified full backup, restores to fresh path. Original source opens with the same key and contains one row (control). Restored target fails with that key:

```
CONTROL same encryption key reopens source count= 1
RESTORED salt sidecar stat: ... no such file or directory
EXPECTED verified encrypted backup opens with original key; ACTUAL: failed to read meta page: decryption failed: cipher: message authentication failed
PROBLEM CONFIRMED
exit status 1
```

Recommended remediation: include required KDF/version metadata and salt in backup artifacts, protect integrity, install consistently with restored data/WAL, and verify by opening/reading the recovered encrypted database. Salt is not the encryption key; do not bundle the key into the backup.

## S3 — High — REPLACE exposes a value that subsequently rolls back

Location: pkg/catalog/catalog_insert.go:1035 and :1486-1490 bypass deferred writes for ConflictReplace. Documented as a current known exception in CLAUDE.md, so this is independently reconfirmed existing debt rather than a newly undisclosed design discovery.

Proof: `go run .temp_files/prove_storage_replace_dirty.go`. Writer goroutine begins SQL transaction, performs operation, signals a barrier; independent goroutine reads before rollback. Same row and same schedule with ordinary UPDATE forms the unaffected control.

```
CONTROL UPDATE expected committed; actual: committed
EXPECTED independent reader committed; ACTUAL: uncommitted
CONTROL after rollback: committed
PROBLEM CONFIRMED
exit status 1
```

Implication: dirty reads even under the effective Read Committed guarantee; consumers may make persistent decisions based on values that never commit. Remediation: buffer replacement eviction/new row/index effects until commit, or exclude REPLACE from supported transactional guarantees until implemented.

## Replication / HA boundaries (source-confirmed limitations, not fresh exploit claims)

- pkg/engine/replication_master.go:27-29 applies committed transaction statements one at a time on the replica, exposing intermediate transaction state there. :31-36 explicitly states nondeterministic SQL may diverge and master log is in memory; restart can require full snapshot. Evaluate this before using a replica as consistent transactional read/failover target.
- No automatic failover/leader-election guarantee claimed here; CLAUDE.md explicitly lists absent sharding/Raft/Paxos/automatic failover.
- Backup.Config.Encrypt is explicitly rejected at pkg/backup/backup.go:301 rather than silently writing plaintext. It is unsupported capability, not a bypass finding. This is separate from source-at-rest encryption in S2.

## Validation

- Four proof runs above completed with intended nonzero exit and `PROBLEM CONFIRMED` on unmodified source.
- Focused package suite `go test ./pkg/storage ./pkg/backup ./pkg/replication -count=1` PASSED: storage 2.342s, backup 0.299s, replication 8.497s. Complete output: `.temp_files/storage_audit_tests.log`.
- No patches, no fix verification or permanent regression additions because user requested scan/report. Full build/race suite coordinated by parent agent, not duplicated here.
