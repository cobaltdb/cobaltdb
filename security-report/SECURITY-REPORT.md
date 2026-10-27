# CobaltDB production readiness review

**Date:** October 23, 2026 · **Commit:** `334bd0a` · **Outcome:** General production approval cannot be given; there are data-loss, recovery and isolation blockers.

The scope requested by the user is the whole system; it covers storage/transactions, backup/replication, the native/MySQL protocols, the Web UI, deployment/CI/release and the SDK/website surfaces. No fixes were made to product code in this round. Existing older readiness scores were not treated as current evidence. Finding count is **11: 7 high, 3 medium, 1 low**; operational priority based on product impact was used instead of CVSS scores. This is not a production certification or a guarantee that every possible defect has been found.

## Priority findings

| ID | Severity | Issue | Impact / priority action |
|---|---|---|---|
| F01 | High / P0 | Two processes can open the same DB file | A successful write is lost; process-lifetime exclusive file lock |
| F02 | High / P0 | Encrypted backup does not carry the required salt | A successful restore cannot be opened with the same key; KDF metadata must be included |
| F03 | High / P0 | REPLACE is visible before commit | A rolled-back value leaks to another reader; defer the changes to commit |
| F04 | High / P1 | Choosing Snapshot/Serializable does not deliver it for reads | A single transaction reads a changed committed value; implement the real guarantee or reject the option |
| F05 | High / P1 | Web UI history is shared across users | A token with no table permission can read another user's SQL literal |
| F06 | High / P1 | MySQL connection reset leaves the open transaction | Transaction state/data can carry over to the next session; roll back on reset |
| F07 | High / P0 | Production Compose cannot start | cap_drop ALL prevents su-exec from changing privileges |
| F08 | Medium / P1 | Reachable x509 advisory in Go 1.26.9 | Update the toolchain and binaries, add the scan to the release gate |
| F09 | Medium / P2 | Default Compose startup is rejected | Auth configuration on an external interface without TLS is invalid; provide a working example |
| F10 | Medium / P1 | make release hides build errors | Success with missing platform binaries; fail-fast and clean staging |
| F11 | Low / P2 | JS SDK test target is broken | npm test runs a nonexistent test.js; fix the support boundary and the tests |

## Evidence and fix criteria

### F01 — Silent data loss without file ownership

**Location:** `pkg/storage/disk.go:54-60`, `pkg/engine/database_lifecycle.go:323`.

An existing file is opened O_RDWR; the mutex, cache and WAL state of independent processes are not coordinated. In the real parent/child process proof, after the first row the two processes each add a different row. All INSERT and Close calls return successfully; after reopen **2 rows instead of the expected 3** remain. The single-handle reopen control succeeds. WAL is enabled; the operation order is enforced with stdin/stdout barriers.

Evidence: `go run .temp_files/prove_storage_multiprocess.go` → `PROBLEM CONFIRMED`, exit 1. [Output](evidence/multiprocess-data-loss.txt).

**Acceptance criterion:** The second process must be rejected without modifying the DB/WAL; a failed open must not remove another owner's lock. Alias paths and reopening must also be tested.

### F02 — Encrypted backup is incomplete for recovery

**Location:** `pkg/backup/backup.go:366-375`, `:789` Restore; `pkg/engine/database_lifecycle.go:376-392` salt loading.

A DB created with EncryptionKey keeps its random KDF salt alongside it in `<db>.salt`. Backup/restore carries only data/WAL. Even though checksum validation and the restore succeed, once the source is lost the restored DB cannot be opened with the same key. This is a different issue from the option of separately encrypting the backup.

Evidence: `go run .temp_files/prove_storage_encrypted_backup.go` → the source opens with the same key and contains 1 row; the target has no salt; `decryption failed: cipher: message authentication failed`; exit 1. [Output](evidence/encrypted-backup.txt).

**Acceptance criterion:** Salt/KDF version metadata must be included in the backup with integrity protection and installed on restore. The test must open and query the restored DB without access to the source sidecar. Putting the encryption key in the backup is not required.

### F03 — REPLACE dirty read

**Location:** `pkg/catalog/catalog_insert.go:1035`, `:1490`.

ConflictReplace bypasses the pending-write buffer and modifies the shared tree immediately. An independent reader sees the uncommitted value 30; after rollback the value is 10 again. In the same schedule the ordinary UPDATE control correctly shows 10. This is a known exception in CLAUDE.md; it was independently verified here and is not presented as a new discovery.

Evidence: `go run .temp_files/production_audit_20261023/prove_isolation.go` → exit 1. [Output](evidence/replace-dirty-read.txt).

**Acceptance criterion:** REPLACE must defer row/index eviction and insert effects to commit; there must be no dirty read in an independent reader; the rollback and UNIQUE/vector paths must be preserved.

### F04 — Isolation options are not actually enforced

**Location:** `pkg/txn/manager.go:64-67`, `:90-94`; `pkg/engine/database.go:903-923` live catalog reads.

The ReadCommitted control reads two different committed values; this is the expected behavior at that level. However, explicitly requested SnapshotIsolation and Serializable also read changing values in the same way, and the commit succeeds. Proof output: `isolation=2 first=11 second=12 commit=<nil>` and `isolation=3 first=12 second=13 commit=<nil>`. Even though the default is named SnapshotIsolation, it does not provide repeatable reads. The general Read Committed limitation is documented; the successful acceptance of an explicit Serializable option can lead applications to rely on a stronger guarantee.

Evidence: `go run .temp_files/production_audit_20261023/prove_serializable.go` → exit 1. [Output](evidence/isolation-levels.txt).

**Acceptance criterion:** Unsupported levels must be explicitly rejected, or snapshot/serialization must really be provided. The fix must not be limited to just renaming the enum.

### F05 — Unauthorized SQL content readable from Web UI history

**Location:** `webui/server.go:850-856`, `:1094`; global history, QueryRecord has no owner.

The admin writes a SQL literal into a sensitive table. A readonly token permitted only on the public table gets **403** when it tries to SELECT that same table; the same token reads the admin's INSERT text via `/api/history` with **200**. The proof calls the real authMiddleware and handler chain through an HTTP recorder. While the DB's direct table permission check works, history bypasses it.

Evidence: `go test -overlay .temp_files/security-audit/overlay.json ./webui -run '^TestProductionAuditHistoryIsolation$' -v -count=1` → the expected isolation assertion FAILs. [Rerun output](evidence/history-and-reset.txt).

**Acceptance criterion:** Record ownership/principal separation and read authorization must be enforced; global history containing literals must not be published. The saved-queries GET/export surface, which has the same global design, should also be reviewed; this additional surface was not added to the finding count here because it has no separate runtime proof.

### F06 — MySQL reset does not roll back the open transaction

**Location:** `pkg/protocol/mysql.go:2633-2642`; standalone call path `cmd/cobaltdb-server/main.go:289`.

COM_RESET_CONNECTION clears only the prepared statement/cursor/database fields. When reset is called after BEGIN + INSERT, the query sees **2 rows instead of 1**; the open transaction continues. The `AbortConnTransaction` control in the same goroutine returns to 1 row. This can break the transaction boundary in connection reuse that relies on session reset. The proof is at the reset-handler level; it is not claimed that any particular third-party pool actually sends the command.

Evidence: `go test -overlay .temp_files/security-audit/overlay.json ./pkg/protocol -run '^TestProductionAuditResetRollsBackTransaction$' -v -count=1` → FAIL. [Output](evidence/history-and-reset.txt).

**Acceptance criterion:** Reset must roll back/discard the current transaction before sending OK; the next session must not inherit this state.

### F07 — Production container startup blocker

**Location:** `docker-compose.prod.yml:32`, `Dockerfile:66`.

An image built from current source prints version output with the normal capability set. With the production cap_drop ALL / read-only / no-new-privileges set, the same image exits 1 with the error `su-exec: setgroups(1000): Operation not permitted`. The error occurs before the server starts; the restart policy goes into a loop.

Evidence: `sh .temp_files/deployment_audit/prove_prod_capabilities.sh`. **Acceptance criterion:** The required volume initialization must be done separately; the main process must run directly with an unprivileged UID/GID. A real startup/health smoke test with the production Compose options must be mandatory.

### F08 — Current toolchain advisory

**Location:** `go.mod:5`, Docker build and `.github/workflows/ci.yml:25` toolchain pins.

`govulncheck ./...` reports a reachable **GO-2026-6809 / CVE-2026-111943** on Go 1.26.9. The fix is in Go 1.26.10. It concerns the acceptance of untrusted intermediate certificates in certain environments with an outdated trust store; it is not claimed that every TLS connection can be bypassed. [Official advisory](https://pkg.go.dev/vuln/GO-2026-6809). [Scanner evidence](evidence/govulncheck.txt).

**Acceptance criterion:** The toolchain/CI/image pins must be updated together and the binaries rebuilt; the reachable scanner result must be cleared.

### F09–F11 — Deployment and release gaps

- **F09:** `docker-compose.yml:10-17` exposes authenticated listeners on all interfaces without TLS; the server's security check correctly refuses to start. The env description at DOCKER.md:185 contradicts the current file. Evidence `.temp_files/deployment_audit/prove_default_compose.sh`. The security check must not be removed; the example configuration must be fixed.
- **F10:** Early `go build` errors are swallowed in the `Makefile:142-155` loop. In a disposable copy of the real Makefile, while the linux/amd64 build fails the other platform control succeeds; `make release` returns **exit 0** and a success message, and there is no linux binary. Evidence `python3 .temp_files/deployment_audit/prove_release_failure.py`. Every compile must fail fast, and the expected output matrix must be checked.
- **F11:** `sdk/js/package.json:7` references test.js; the file does not exist. `npm --prefix sdk/js test` fails with MODULE_NOT_FOUND. The SDKs are limited to example wrappers; this finding does not indicate that the core DB is broken.

Details and all commands: [deployment-results.md](deployment-results.md), [storage-results.md](storage-results.md).

## Architectural and operational gaps

These were not counted among the newly verified bugs:

- There is no production guarantee of automatic HA/leader election/quorum/fencing. The existence of a replica transport is not an automatic failover certification.
- Statement replication; nondeterministic SQL and the one-by-one application of statements on the replica are consistency limits. Transaction visibility/RPO/RTO on the replica must be tied to acceptance tests separately.
- MySQL compatibility has not been verified for all ORM/SDK/driver combinations; an e2e matrix is needed for the client that will be used.
- The paths that found defects in this round — container startup, actually opening a backup, npm/SDK, and release failure injection — should become permanent CI gates. Passing the existing Go unit tests does not provide sufficient coverage.
- No long-running capacity certification was done in the current environment for sustained production load, query memory limits and p95/p99 SLOs; no numeric throughput/RPO/RTO commitment was made.

## Priority order

1. F01/F02/F03/F07 must be closed before going to production: file ownership, an openable encrypted restore, commit visibility and a working container.
2. F04/F05/F06/F08/F10 must be closed: the isolation contract, history authorization, session reset, toolchain and release reliability.
3. F09/F11 and CI coverage must be fixed; soak, crash/recovery, performance and operations drills must be repeated for the target driver/workload.

## Limits and working tree

Source code, permanent tests, dependencies and config files were not changed; no commit/push was made. Proof programs are under `.temp_files/`; the report and key outputs are under `security-report/`. The starting working tree was clean. One of the parallel sessions of the security review could not be completed; the history/reset evidence it produced was verified by rerunning it in the main session. An unverified XSS candidate was not added to the confirmed findings. No live-system penetration test was performed.

## Check results

Build, vet, gofmt, staticcheck and golangci-lint passed. Storage/backup/replication-focused tests and the website build/lint/serial tests passed. govulncheck failed with one reachable advisory; the JS SDK test command failed because of a missing file. The full Go suite was cut off in the engine package with `signal: terminated`; the full gate is not PASS. Afterwards the engine short suite and the storage/backup/replication/protocol-focused race check passed. A full race run and capacity certification were not performed. Details: [validation.md](validation.md).
