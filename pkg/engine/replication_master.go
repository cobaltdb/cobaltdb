package engine

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/replication"
)

// defaultReplicationSyncTimeout bounds how long a sync-mode write waits for
// slave acknowledgements when Options.Replication.SyncTimeout is unset.
const defaultReplicationSyncTimeout = 5 * time.Second

// Statement-based logical replication (master side)
//
// Successful write statements are shipped to slaves as versioned
// {SQL, args, timestamp} payloads (see replication.StatementPayload), tagged
// with a monotonically increasing LSN by the replication manager.
//
// Ordering and transaction semantics:
//   - Autocommit statements are captured immediately after their implicit
//     transaction commits, in commit order.
//   - Statements inside an explicit transaction (BEGIN...COMMIT or DB.Begin)
//     are buffered and shipped in order when the transaction commits;
//     a rollback discards them, ROLLBACK TO SAVEPOINT truncates them.
//   - Slaves replay statements sequentially in LSN order, so a replica
//     converges to the master state; intermediate transaction states may be
//     briefly visible on the replica (statements are applied individually).
//
// Known limitations (documented, statement-based replication):
//   - Non-deterministic SQL (e.g. RANDOM()) may diverge between master and
//     replica; deterministic statements replay exactly.
//   - The replication log is in-memory on the master; after a master restart
//     slaves whose position is ahead of the master's restarted LSN counter
//     are resynchronized via a full snapshot.

// replicationMasterManager returns the replication manager when this node is
// an active replication master, otherwise nil.
func (db *DB) replicationMasterManager() *replication.Manager {
	mgr := db.replicationMgr
	if mgr == nil || mgr.Role() != replication.RoleMaster {
		return nil
	}
	return mgr
}

// errReadOnlyReplica is MySQL's 1290 for a write on a read-only server.
var errReadOnlyReplica = errors.New("The MySQL server is running with the --read-only option so it cannot execute this statement") //nolint:staticcheck // MySQL's message (1290)

// isReplica reports a database that is a replication slave.
func (db *DB) isReplica() bool {
	mgr := db.replicationMgr
	return mgr != nil && mgr.Role() == replication.RoleSlave
}

// isReplicatedWriteStmt reports whether a successfully executed statement of
// this type must be shipped to replicas.
func isReplicatedWriteStmt(stmt query.Statement) bool {
	switch stmt.(type) {
	case *query.InsertStmt, *query.UpdateStmt, *query.DeleteStmt,
		*query.CreateTableStmt, *query.DropTableStmt,
		*query.CreateForeignTableStmt,
		*query.CreateCollectionStmt, *query.DropCollectionStmt,
		*query.CreateIndexStmt, *query.DropIndexStmt,
		*query.CreateViewStmt, *query.DropViewStmt,
		*query.CreateTriggerStmt, *query.DropTriggerStmt,
		*query.CreateProcedureStmt, *query.DropProcedureStmt,
		*query.CreatePolicyStmt, *query.DropPolicyStmt,
		*query.AlterTableStmt,
		*query.CreateMaterializedViewStmt, *query.DropMaterializedViewStmt,
		*query.RefreshMaterializedViewStmt,
		*query.CreateFTSIndexStmt, *query.CreateVectorIndexStmt,
		*query.CallProcedureStmt:
		return true
	}
	return false
}

// isRowReplicatedStmt reports a statement that may write rows without
// being in isReplicatedWriteStmt (row-based mode ships whatever it wrote).
func isRowReplicatedStmt(stmt query.Statement) bool {
	switch stmt.(type) {
	case *query.LoadDataStmt:
		return true
	}
	return false
}

// replicatedByText reports a statement row-based replication still ships
// as its text: DDL, which the slave runs itself (the rows its implicit
// transaction rewrote are not shipped), and TRUNCATE, which replaces trees.
func replicatedByText(stmt query.Statement) bool {
	switch s := stmt.(type) {
	case *query.InsertStmt, *query.UpdateStmt, *query.LoadDataStmt, *query.CallProcedureStmt:
		return false
	case *query.DeleteStmt:
		return s.Truncate
	}
	return true
}

// onTemporaryTable reports DDL on a session's temporary table (its
// statement names the table by its catalog name, bindTemporaryTables).
func onTemporaryTable(stmt query.Statement) bool {
	switch s := stmt.(type) {
	case *query.CreateTableStmt:
		return s.Temporary || IsTemporaryTableName(s.Table)
	case *query.DropTableStmt:
		if s.Temporary {
			return true
		}
		for _, name := range append([]string{s.Table}, s.More...) {
			if !IsTemporaryTableName(name) {
				return false
			}
		}
		return true
	case *query.AlterTableStmt:
		return IsTemporaryTableName(s.Table)
	case *query.CreateIndexStmt:
		return IsTemporaryTableName(s.Table)
	case *query.DropIndexStmt:
		return s.Table != "" && IsTemporaryTableName(s.Table)
	case *query.DeleteStmt:
		return IsTemporaryTableName(s.Table)
	}
	return false
}

// replicateExecuted ships a statement the master ran (under replOrderMu):
// by its text in statement mode and for DDL, else (row-based mode) the
// rows its transaction committed, or nothing yet inside an explicit
// transaction, whose rows go at COMMIT (replTxnFlush).
func (db *DB) replicateExecuted(stmt query.Statement, sqlText string, args []interface{}, inTxn bool) (bool, error) {
	if db.replRowMode && replicatedByText(stmt) && onTemporaryTable(stmt) {
		// Session-local: MySQL's row format replicates no temporary table.
		if !inTxn {
			db.catalog.DiscardCommittedReplication()
		}
		return false, nil
	}
	if !db.replRowMode || replicatedByText(stmt) {
		if db.replRowMode && !inTxn {
			db.catalog.DiscardCommittedReplication()
		}
		return db.replicateStatement(sqlText, args, inTxn)
	}
	if inTxn {
		return false, nil
	}
	return db.replicateCommittedRows()
}

// replicateCommittedRows ships what the calling goroutine's transactions
// committed since the last call (row-based replication). Callers hold
// replOrderMu (and the capture lock) across the commit and this call.
func (db *DB) replicateCommittedRows() (bool, error) {
	mgr := db.replicationMasterManager()
	commit := db.catalog.TakeCommittedReplication()
	if mgr == nil || commit == nil {
		return false, nil
	}
	ops := make([]replication.RowOp, len(commit.Ops))
	for i, op := range commit.Ops {
		ops[i] = replication.RowOp{Tree: op.Tree, Index: op.Index, Key: op.Key, Value: op.Value, Deleted: op.Deleted}
	}
	payloads, err := replication.EncodeRowsPayloads(ops, commit.AutoInc)
	if err != nil {
		return false, fmt.Errorf("replication: %w", err)
	}
	for _, payload := range payloads {
		if err := mgr.ReplicateWALEntry(payload); err != nil {
			return false, fmt.Errorf("replication: %w", err)
		}
	}
	return true, nil
}

// replicateStatement captures a successfully committed write statement.
// When buffered is true (statement ran inside an explicit transaction) the
// payload is queued until COMMIT; otherwise it is appended to the replication
// stream immediately.
//
// It returns needSyncWait=true when entries were appended and the caller must
// invoke replicationSyncWait AFTER releasing replCaptureMu (and any other
// engine locks): waiting for slave ACKs while holding the capture lock can
// deadlock against a snapshot-sending slave handler that holds the slave
// connection mutex and needs the capture lock.
func (db *DB) replicateStatement(sqlText string, args []interface{}, buffered bool) (needSyncWait bool, err error) {
	mgr := db.replicationMasterManager()
	if mgr == nil || sqlText == "" {
		return false, nil
	}

	payload, err := replication.EncodeStatementPayload(sqlText, args, time.Now())
	if err != nil {
		return false, fmt.Errorf("replication: failed to encode statement: %w", err)
	}

	if buffered {
		txnID := db.catalog.CurrentTransactionID()
		db.replMu.Lock()
		buf := db.replTxnBufLocked(txnID, true)
		buf.pending = append(buf.pending, payload)
		db.replMu.Unlock()
		return false, nil
	}

	if err := mgr.ReplicateWALEntry(payload); err != nil {
		return false, fmt.Errorf("replication: %w", err)
	}
	return true, nil
}

// replicationSyncWait implements the sync-mode durability contract: in "sync"
// and "full_sync" modes the write path pushes buffered entries immediately and
// waits for slave acknowledgements. On timeout, "full_sync" (and "sync" with
// SyncStrict) return an error — the write is committed locally but was NOT
// acknowledged by replicas; plain "sync" degrades to async with a warning.
//
// MUST be called without holding replCaptureMu or flushMu (see
// replicateStatement).
func (db *DB) replicationSyncWait(mgr *replication.Manager) error {
	mode := mgr.Mode()
	if mode == replication.ModeAsync {
		return nil
	}

	mgr.FlushWALBuffer()

	timeout := db.options.Replication.SyncTimeout
	if timeout <= 0 {
		timeout = defaultReplicationSyncTimeout
	}
	err := mgr.WaitForSlaves(timeout)
	if err == nil {
		return nil
	}
	if mode == replication.ModeFullSync || db.options.Replication.SyncStrict {
		return fmt.Errorf("replication sync: write committed locally but not acknowledged by replicas: %w", err)
	}
	if log := db.options.CoreStorage.Logger; log != nil {
		log.Warnf("replication sync degraded to async: %v", err)
	}
	return nil
}

// replTxnBuffer holds one transaction's replication statements until COMMIT.
type replTxnBuffer struct {
	pending [][]byte
	// Preserve creation order even when several marks share a pending offset.
	savepoints []replSavepoint
}

type replSavepoint struct {
	name string
	pos  int
}

func (buf *replTxnBuffer) savepointIndex(name string) int {
	return slices.IndexFunc(buf.savepoints, func(sp replSavepoint) bool { return strings.EqualFold(sp.name, name) })
}

func (buf *replTxnBuffer) releaseSavepoint(name string) {
	if i := buf.savepointIndex(name); i >= 0 {
		buf.savepoints = slices.Delete(buf.savepoints, i, i+1)
	}
}

// replTxnBufLocked returns txnID's buffer, creating it when create is set.
// Callers hold replMu.
func (db *DB) replTxnBufLocked(txnID uint64, create bool) *replTxnBuffer {
	if buf := db.replTxns[txnID]; buf != nil || !create {
		return buf
	}
	if db.replTxns == nil {
		db.replTxns = make(map[uint64]*replTxnBuffer)
	}
	buf := &replTxnBuffer{}
	db.replTxns[txnID] = buf
	return buf
}

// replTxnMarkSavepoint records the pending-buffer position of a savepoint so
// ROLLBACK TO SAVEPOINT can truncate the replicated statement list.
func (db *DB) replTxnMarkSavepoint(name string) {
	if db.replicationMasterManager() == nil {
		return
	}
	txnID := db.catalog.CurrentTransactionID()
	db.replMu.Lock()
	defer db.replMu.Unlock()
	buf := db.replTxnBufLocked(txnID, true)
	buf.releaseSavepoint(name)
	buf.savepoints = append(buf.savepoints, replSavepoint{name: name, pos: len(buf.pending)})
}

// replTxnReleaseSavepoint forgets a savepoint mark (its statements remain
// pending, matching RELEASE SAVEPOINT semantics).
func (db *DB) replTxnReleaseSavepoint(name string) {
	if db.replicationMasterManager() == nil {
		return
	}
	txnID := db.catalog.CurrentTransactionID()
	db.replMu.Lock()
	defer db.replMu.Unlock()
	if buf := db.replTxnBufLocked(txnID, false); buf != nil {
		buf.releaseSavepoint(name)
	}
}

// replTxnRollbackToSavepoint drops pending statements captured after the
// savepoint and invalidates later savepoint marks.
func (db *DB) replTxnRollbackToSavepoint(name string) {
	if db.replicationMasterManager() == nil {
		return
	}
	txnID := db.catalog.CurrentTransactionID()
	db.replMu.Lock()
	defer db.replMu.Unlock()
	buf := db.replTxnBufLocked(txnID, false)
	if buf == nil {
		return
	}
	i := buf.savepointIndex(name)
	if i < 0 {
		return
	}
	mark := buf.savepoints[i].pos
	if mark > len(buf.pending) {
		return
	}
	clear(buf.pending[mark:])
	buf.pending = buf.pending[:mark]
	buf.savepoints = slices.Delete(buf.savepoints, i+1, len(buf.savepoints))
}

// replTxnDiscard drops transaction txnID's pending replication statements
// (rolled back or aborted). Other transactions' buffers are untouched.
func (db *DB) replTxnDiscard(txnID uint64) {
	if db.replicationMgr == nil {
		return
	}
	db.replMu.Lock()
	defer db.replMu.Unlock()
	delete(db.replTxns, txnID)
}

// replTxnFlush appends transaction txnID's pending replication statements to
// the stream after its commit. Like replicateStatement, it only assigns
// LSNs; when it returns needSyncWait=true the caller must invoke
// replicationSyncWait once for the batch AFTER releasing engine locks.
// Callers hold replOrderMu across the commit and this call.
func (db *DB) replTxnFlush(txnID uint64) (needSyncWait bool, err error) {
	mgr := db.replicationMasterManager()
	if mgr == nil {
		return false, nil
	}
	db.replMu.Lock()
	var pending [][]byte
	if buf := db.replTxns[txnID]; buf != nil {
		pending = buf.pending
	}
	delete(db.replTxns, txnID)
	db.replMu.Unlock()

	for _, payload := range pending {
		if err := mgr.ReplicateWALEntry(payload); err != nil {
			return false, fmt.Errorf("replication: %w", err)
		}
	}
	needWait := len(pending) > 0
	if db.replRowMode {
		// The rows the transaction committed, after its DDL statements.
		wait, err := db.replicateCommittedRows()
		if err != nil {
			return false, err
		}
		needWait = needWait || wait
	}
	return needWait, nil
}
