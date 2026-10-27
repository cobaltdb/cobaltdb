# Production review — Round 2

**October 23, 2026 · Commit 334bd0a · Read-only review.** The previous F01–F11 were kept; source was not changed. Six new findings in this round: five high, one medium. Total 17 findings: 12 high, 4 medium, 1 low. The previous findings were not fixed in this round; the request to continue was carried out as a continuation of the scan.

## F12 — High / P0 — CTE aggregate queries bypass the row-level authorization filter

**Location:** `pkg/engine/database.go:1424-1425`, `pkg/catalog/catalog_cte.go:29`, `pkg/catalog/catalog_core.go:828-845`, `:1078-1090`.

`executeSelectWithCTE` does not pass the caller context to `ExecuteCTE`. When CTE/view resolution enters the aggregate fast path, a nil RLS context can be interpreted as meaning the base row filter is not required. The tenant filter applied by a normal SELECT is not preserved inside the CTE.

**Evidence:** Two synthetic rows owned by Alice and Bob, with an `owner = current_user()` policy. Alice's normal `SUM(amount)` query returns **10**, and SUM with a direct Bob filter returns **NULL** (controls). When the same hidden filter is moved inside a CTE, the outer SUM returns **9001**: the other user's value is read. In an additional first probe, an authorized CTE plain SELECT returned an empty result while the CTE COUNT counted both rows of all users; the context loss can produce both a wrong denial and an aggregate leak.

`go run .temp_files/production_round2/prove_cte_rls.go` → `PROBLEM CONFIRMED`, exit 1. [Output](evidence/round2-cte-rls.txt).

**Fix acceptance:** The caller identity/bypass and policy context must be carried through CTE, recursive CTE, view and the aggregate/fast path; the row policy must be applied to the base row before the aggregate is computed. Authorized own-row, unauthorized hidden-row, COUNT/SUM and explicit privileged bypass checks must conform to the same contract.

## F13 — High / P0 — An independent transaction deletes another transaction's replication queue

**Location:** `pkg/engine/replication_master.go:92-96`, `:140-194`, `:202-210`; global `db.replPending` and `db.replSavepoints`.

Statements pending for replication are not separated by transaction identity. Transaction A performs an INSERT and waits at a channel barrier before commit. B's independent BEGIN/ROLLBACK clears the shared queue. A then commits successfully: the row exists on the primary, but the corresponding statement was not added to the replication LSN.

**Control:** DDL+INSERT in a single transaction gives replication LSN=2. **Faulty case:** the committed row count of 2 is correct; the expected new replication entry is **1**, the actual is **0**.

`go test -overlay .temp_files/production_round2/replication-overlay.json ./pkg/engine -run '^TestProductionRound2ReplicationTransactionOwnership$' -v -count=1` → assertion FAIL / `PROBLEM CONFIRMED`.

**Limit:** The real replication.Manager capture path was used; TCP was not started. The evidence shows that the primary never produced the record it should send; it is not a test of a specific remote replica/failover. [Root rerun output](evidence/round2-replication.txt).

**Fix acceptance:** Pending statement and savepoint ownership must be tied to transaction identity; BEGIN/rollback/savepoint/commit must change only their owner's data. Controlled commit/rollback orderings must be verified for multiple open transactions.

## F14 — Medium / P1 — A started FDW query ignores context cancellation

**Location:** `pkg/engine/database.go:903-923`, `pkg/catalog/catalog_core.go:2055-2091`, `pkg/fdw/fdw.go:9-22`; timeout setup `pkg/engine/database_query.go:347-354`.

In a normal SELECT the execution context is not carried into the catalog scan; context cannot be passed to the Scan/Next calls of the FDW interface. Even if it is canceled during execution, materialization and result production continue after the scan returns; the query returns successfully.

**Evidence:** A deterministic wrapper sends on a channel and waits when it enters Scan. The main goroutine cancels the context and releases the source. Instead of a cancellation error, the query returns row **7** and a nil error. The control with the same query canceled beforehand correctly returns a `context canceled` error. No sleep or network was used.

`go run .temp_files/production_round2/prove_cancel.go` → `PROBLEM CONFIRMED`, exit 1. [Output](evidence/round2-cancel.txt).

**Impact/limit:** For FDW reads, query timeout/cancellation is not a reliable boundary for stopping source work. This evidence does not make claims about the timeout behavior of every SQL class or about a measured memory/DoS threshold. If the callback really does not support context, safely forcing the underlying work to stop additionally requires API design.

**Fix acceptance:** Context-aware scan/cursor support and cancellation checks in materialization loops; wrapper/cursor cleanup; not publishing the result as a success after cancellation. Merely moving the work to a goroutine and leaving it ownerless must not count as a fix.

## F15 — High / P0 — Replication order diverges from commit order

**Location:** `pkg/engine/database.go:330-386` replication capture defer and `replCaptureMu.RLock`; `pkg/engine/replication_master.go:99-103` log append.

Two autocommit capture windows can proceed concurrently under the read lock. After A's `v=1` change commits locally, it is paused in the capture defer using an existing test seam. B commits `v=2` and appends its record; when A is released, the `v=1` record is appended after B's. The primary's final value is **2**; the replay result using the actual retained log order is **1**.

**Control:** In serial execution primary/replica are **2/2**. **Gated case:** the log has UPDATE2 followed by UPDATE1; primary/replica **2/1**. The test uses a disk DB with WAL enabled. The single controlled seam adds a delay before recording; record data/order were not changed. The log bytes were taken via read-only reflection after both writers finished and replayed into a fresh DB.

`go test -overlay .temp_files/production_round2/replication-overlay.json ./pkg/engine -run '^TestProductionRound2ReplicationCommitOrder$' -v -count=1` → assertion FAIL / `PROBLEM CONFIRMED`. [Output](evidence/round2-replication.txt).

**Limit:** Not a transport/failover certification; the real engine capture and the replay correctness of the retained payloads were tested. Independent of the non-deterministic SQL limitation: two simple constant UPDATEs were used.

**Fix acceptance:** Commit order and append order must be bound to a single ordering invariant; the existing sync ACK/snapshot deadlock protections must be preserved. The gated A-commit/B-append/A-append order must no longer be able to produce a different final state.

## F16 — High / P1 — A ReadOnly transaction can run destructive DDL

**Location:** `pkg/engine/database_result.go:490-506`; `pkg/txn/manager.go:1170-1173`.

The ReadOnly check inspects only the row WriteSet. Because a DROP TABLE schema mutation does not enter this set, `BeginWith(ReadOnly:true)` → DROP → Commit returns successfully and the table is gone. With the same option, the normal INSERT control is correctly rejected at commit.

`go run .temp_files/production_round2/prove_readonly_ddl.go` → `PROBLEM CONFIRMED`, exit 1. [Root rerun output](evidence/round2-readonly.txt).

**Limit:** A trusted embedded caller can already use DB.Exec; this is not a claim that a new auth privilege is granted to an external attacker, but a violation of the explicit read-only API contract.

**Fix acceptance:** All mutation classes, including DDL, writes inside procedures and writes via Query, must be rejected before execution according to the real transaction read-only policy.

## F17 — High / P0 — When a Tx is used on another goroutine, rollback does not undo the write

**Location:** `pkg/engine/database_result.go:490-527`; `pkg/catalog/catalog_txn.go:269-272`, `:305-311`.

Tx.Exec does not bind the receiver's transaction identity to the execution path; the catalog finds the active transaction from the calling goroutine. The parent calls Begin, a Tx.Exec is run on a worker and its completion is awaited over a channel, then the parent calls Rollback. There are no concurrent Tx method calls; nevertheless, after a successful rollback the worker's row remains.

**Control:** Tx.Exec + Rollback on the same goroutine results in **0 rows**. **Faulty case:** Tx.Exec moved sequentially to a worker + Rollback results in **1 row**. Same result in memory and in disk mode with the default WAL enabled.

`go run .temp_files/production_round2/prove_tx_goroutine.go` → `PROBLEM CONFIRMED`, exit 1. [Root rerun output](evidence/round2-tx-goroutine.txt).

**Limit:** The public API does not state a same-goroutine requirement; internal catalog comments mention goroutine-local state. The finding is not a claim that arbitrary concurrent Tx use must be safe, or that this is a Go data race. The problem is silently escaping the transaction under sequential use.

**Fix acceptance:** Exec/Query/Commit/Rollback must be bound to the identity the receiver represents. If the architecture requires goroutine affinity, use on another goroutine must return an explicit error without modifying data and must be documented in the public contract.

## Verification

- Every new finding was reproduced with a control case on unmodified product sources. The proofs intentionally return exit 1 / FAIL; this does not mean the product has been fixed.
- `go test -short ./pkg/engine ./pkg/catalog ./pkg/query ./pkg/replication`: PASS. engine cached; catalog 9.227s, query 8.914s, replication 8.271s.
- `go build ./...`: PASS, exit 0.
- In the root rerun, the F13/F15 overlay tests and the F16/F17 standalone programs were run again. F12/F14 were produced and run in the main session.
- Since product source did not change, the round1 lint/staticcheck result belongs to the same source snapshot; no new source lint fix or full lint rerun was deemed necessary. The new Go proofs were compiled and executed with the project runner.
- The full normal/race suite was not rerun in this round; the round1 full normal suite cutoff and the scope limits are retained in validation.md.
- Post-fix verifier/regression promotion was not applied: the user continued the scan and gave no instruction to fix.
- Working tree: only the previous new `security-report/` reports and the ignored `.temp_files/` evidence. No change/commit/push to product code.
