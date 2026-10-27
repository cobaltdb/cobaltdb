# Round 2 — SQL / transaction integrity

Date: 2026-10-23. Source commit 334bd0a. Read-only audit, no product patches. Initial working tree contains the existing untracked security-report/ only. Instructions CONTRIBUTING.md / CLAUDE.md, Go toolchain go1.26.9 / existing Go runner as recorded in round 1. Two new concrete findings, IDs coordinated with root.

## F16 — High — ReadOnly transaction accepts destructive DDL

- Location: `pkg/engine/database_result.go:490-506` (`Tx.Exec` has no read-only guard), `pkg/txn/manager.go:1170-1173` (read-only only rejects a nonempty data WriteSet). Schema mutation dispatch does not populate that WriteSet.
- Invariant: a transaction opened with `txn.Options{ReadOnly:true}` must not permanently modify the database schema/data.
- Proof: `go run .temp_files/production_round2/prove_readonly_ddl.go` → expected intentional exit 1.
- Control: same read-only transaction option + ordinary INSERT returns a read-only error at commit, and transaction is rolled back.
- Probe: DROP TABLE executes successfully, Commit returns nil, table is gone.

```
CONTROL INSERT exec: <nil>
CONTROL INSERT EXPECTED read-only rejection; ACTUAL commit=commit transaction failed: txn manager commit: read-only transaction cannot write
READONLY DROP exec=<nil>
READONLY DROP commit=<nil>
EXPECTED readonly transaction preserves table; ACTUAL query error=table 'guarded' not found
PROBLEM CONFIRMED
exit status 1
```

Impact: applications relying on ReadOnly for a report/inspection session may destroy schema, despite normal DML being rejected. ReadOnly is not an authorization boundary against arbitrary trusted embedded callers, who can call DB.Exec directly; the defect is that this explicit transaction option fails its stated API contract. Do not market it as enforcing read-only operation until fixed.

Remediation acceptance: deny all mutation classes before execution in a read-only Tx, including DDL, procedure body mutations and write statements issued through Query. Read-only policy should be attached to the transaction identity rather than inferred only from row write set at commit. Retain a DML rejection control and schema-preservation tests.

Evidence: `.temp_files/production_round2/readonly-ddl.log`.

## F17 — High — Sequential Tx use on another goroutine silently escapes transaction

- Location: `pkg/engine/database_result.go:490-506`, `:513-527`; `pkg/catalog/catalog_txn.go:269-272`, `:305-311`.
- `Tx.Exec` calls `tx.db.execute` without passing/binding `tx.txn`. The catalog selects its transaction from the *current goroutine*, not the receiver's transaction identity. A Tx moved sequentially to a worker therefore executes outside the begun transaction (autocommit on disk). Rollback on the original goroutine succeeds while that write remains.
- Proof: `go run .temp_files/production_round2/prove_tx_goroutine.go` → intentional exit 1.
- There are no simultaneous Tx operations. Parent begins, worker executes once, channel synchronizes completion, parent rolls back. No sleeps. Both memory and default-WAL disk configurations reproduce. Same-goroutine Tx.Exec + Rollback control leaves zero rows.

```
MODE :memory:
CONTROL same-goroutine Tx.Exec + Rollback EXPECTED 0 ACTUAL 0
EXPECTED passed Tx.Exec write rolled back, count 0; ACTUAL 1
MODE /tmp/.../test.db
CONTROL same-goroutine Tx.Exec + Rollback EXPECTED 0 ACTUAL 0
EXPECTED passed Tx.Exec write rolled back, count 0; ACTUAL 1
PROBLEM CONFIRMED
exit status 1
```

Impact: ordinary asynchronous dispatch/refactoring can turn an acknowledged transactional write into an independently committed write. The public Tx API says it executes within the transaction and does not state a same-goroutine restriction. Internal catalog/cleanup comments do mention goroutine-local state; this is an architectural cause, not a data race finding. No claim is made that simultaneous use of arbitrary Tx methods is safe.

Remediation acceptance: execute/query/commit/rollback must bind the transaction represented by the receiver. If the architecture requires strict goroutine affinity, fail explicitly before a different goroutine can mutate data and document that public restriction; silently executing outside the receiver transaction is unacceptable. Test sequential worker dispatch and no-op/failure cleanup under default WAL and memory modes.

Evidence: `.temp_files/production_round2/tx-goroutine.log`.

## Validation

- Both safe local proof programs completed with unaffected controls and `PROBLEM CONFIRMED` on unmodified code. Expected failing proofs are evidence, not suite regressions introduced by a patch.
- `go test ./pkg/engine -run 'TestFailedCommitIsAtomic|TestExplicitCommitRollsBackOnFlushFailure|TestBufferedPathTriggerWhenErrorFailsStatement' -count=1`: PASS, 0.189s. Log `.temp_files/production_round2/sql-focused-tests.log`.
- No broad suites duplicated. No dependencies installed, no product/config/permanent-test changes, no commits or pushes.
- Fix verification/regression promotion: NOT APPLICABLE; user asked to continue scanning/reporting, not patch.
