package engine

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// Autocommit statements on a disk database run as implicit transactions
// validated at commit, so concurrent statements changing the same rows
// failed with "commit failed: transaction conflict": 8 connections each
// running UPDATE c SET n = n + 1 WHERE id = 1 fifty times lost 283 of the
// 400 statements. MySQL makes such statements wait instead. A conflicting
// autocommit INSERT, UPDATE or DELETE has been rolled back and has returned
// nothing to the client, so it is run again, after a growing randomized
// delay, until it commits, the retries run out or the context ends. A
// conflict inside an explicit transaction is still returned: only the
// application can repeat its transaction.

// maxAutocommitRetries bounds the re-runs of one conflicting statement.
const maxAutocommitRetries = 100

// executeAutocommitWithRetry runs an autocommit write, re-running it after
// a commit conflict. First attempts hold db.autocommitRetryMu shared and
// re-runs hold it exclusively: a pending re-run keeps new statements from
// starting, so it cannot be starved by them (with only the random delays,
// one statement of 400 still failed after 100 re-runs).
//
// The statement takes row locks (catalog_row_locks.go): one that finds a
// row locked by another transaction has been rolled back, waits for the
// lock and runs again, outside the conflict retry count.
func (db *DB) executeAutocommitWithRetry(ctx context.Context, sqlText string, stmt query.Statement, args []interface{}) (Result, error) {
	ctx = withRowLocks(ctx)
	db.autocommitRetryMu.RLock()
	result, err := db.execute(ctx, sqlText, stmt, args)
	db.autocommitRetryMu.RUnlock()
	attempt, restarts := 1, 0
	for err != nil {
		var wait *catalog.RowLockWait
		switch {
		case errors.As(err, &wait):
			if restarts++; restarts > catalog.MaxStatementRestarts() {
				return Result{}, catalog.RowLockRestartsExhausted(wait)
			}
			if werr := db.catalog.WaitRowLock(db.lockWaitContext(ctx), wait); werr != nil {
				return Result{}, werr
			}
			catalog.ResetWarnings()
			db.autocommitRetryMu.RLock()
			result, err = db.execute(ctx, sqlText, stmt, args)
			db.autocommitRetryMu.RUnlock()
		case errors.Is(err, txn.ErrConflict) && attempt <= maxAutocommitRetries:
			if !sleepContext(ctx, autocommitRetryDelay(attempt)) {
				return result, err
			}
			attempt++
			catalog.ResetWarnings()
			db.autocommitRetryMu.Lock()
			result, err = db.execute(ctx, sqlText, stmt, args)
			db.autocommitRetryMu.Unlock()
		default:
			return result, err
		}
	}
	return result, err
}

// rowLocksKey marks a context whose implicit transaction takes row locks.
type rowLocksKey struct{}

func withRowLocks(ctx context.Context) context.Context {
	return context.WithValue(ctx, rowLocksKey{}, true)
}

func takesRowLocks(ctx context.Context) bool {
	v, _ := ctx.Value(rowLocksKey{}).(bool)
	return v
}

// markGapLocks makes the statement just marked take gap locks
// (catalog_gap_locks.go) when it runs in a REPEATABLE READ or
// SERIALIZABLE session, as InnoDB's locking reads, UPDATEs and DELETEs
// lock the gaps they read at those levels only.
func (db *DB) markGapLocks(ctx context.Context) {
	if sess := sessionFrom(ctx); sess != nil && sess.repeatableReadNow() {
		db.catalog.MarkStatementGapLocks()
	}
}

// autocommitLockingRead runs an autocommitted SELECT ... FOR UPDATE or
// FOR SHARE in an implicit transaction that takes its locks, so it waits
// for rows (and gaps) other transactions hold, as InnoDB's does, and
// releases them when it ends; the locks are no use after it.
func (db *DB) autocommitLockingRead(ctx context.Context, s *query.SelectStmt, args []interface{}) (rows *Rows, err error) {
	db.catalog.BeginTransaction(db.nextTxnID.Add(1))
	defer func() {
		if db.catalog.IsTransactionActive() { // not after a deadlock
			if rbErr := db.catalog.RollbackTransaction(); rbErr != nil && err == nil {
				rows, err = nil, rbErr
			}
		}
	}()
	err = db.withRowLocks(ctx, func() (err error) {
		rows, err = db.executeSelect(ctx, s, args)
		return err
	})
	return rows, err
}

// rowLockingStatement reports whether stmt takes row locks in a
// transaction: the writes MySQL locks rows for.
func rowLockingStatement(stmt query.Statement) bool {
	switch stmt.(type) {
	case *query.InsertStmt, *query.UpdateStmt, *query.DeleteStmt:
		return true
	}
	return false
}

// executeInTransaction runs a statement of an explicit transaction. A
// write takes row locks: when one finds a row locked by another
// transaction, the statement is rolled back to its start (keeping the
// locks it took), waits for the lock with no catalog lock held and runs
// again, as an InnoDB statement waits for a row lock. A wait that would
// deadlock rolls the whole transaction back (ErrDeadlock, MySQL 1213).
// Any other failure of the write leaves the transaction's write set as it
// was before the statement.
func (db *DB) executeInTransaction(ctx context.Context, sqlText string, stmt query.Statement, args []interface{}) (Result, error) {
	if !rowLockingStatement(stmt) || !db.catalog.IsTransactionActive() {
		return db.execute(ctx, sqlText, stmt, args)
	}
	var result Result
	err := db.withRowLocks(ctx, func() (err error) {
		result, err = db.execute(ctx, sqlText, stmt, args)
		return err
	})
	return result, err
}

// withRowLocks runs a statement of the calling goroutine's transaction
// that takes row locks (see executeInTransaction), re-running it after
// each lock wait.
func (db *DB) withRowLocks(ctx context.Context, run func() error) error {
	for restarts := 0; ; restarts++ {
		mark := db.catalog.MarkStatement()
		db.markGapLocks(ctx)
		err := run()
		db.catalog.EndStatement()
		if err == nil {
			return nil
		}
		var wait *catalog.RowLockWait
		if !errors.As(err, &wait) {
			if conv := (*catalog.ConversionError)(nil); errors.As(err, &conv) {
				// Failed after it ran (a strict conversion): its writes
				// are undone here.
				if rbErr := db.catalog.RollbackStatement(mark); rbErr != nil {
					return errors.Join(err, rbErr)
				}
			}
			db.catalog.FailedStatement()
			return err
		}
		if rbErr := db.catalog.RollbackStatement(mark); rbErr != nil {
			return errors.Join(err, rbErr)
		}
		if restarts >= catalog.MaxStatementRestarts() {
			return catalog.RowLockRestartsExhausted(wait)
		}
		if werr := db.catalog.WaitRowLock(db.lockWaitContext(ctx), wait); werr != nil {
			if errors.Is(werr, catalog.ErrDeadlock) {
				// InnoDB rolls the victim's whole transaction back, so the
				// other transaction gets its locks at once.
				txnID := db.catalog.CurrentTransactionID()
				if rbErr := db.catalog.RollbackTransaction(); rbErr != nil {
					return errors.Join(werr, rbErr)
				}
				db.replTxnDiscard(txnID)
			}
			return werr
		}
		catalog.ResetWarnings()
	}
}

// autocommitRetryable reports whether stmt, about to run on the calling
// goroutine, runs as its own implicit transaction and may be re-run after a
// commit conflict.
func (db *DB) autocommitRetryable(stmt query.Statement) bool {
	switch stmt.(type) {
	case *query.InsertStmt, *query.UpdateStmt, *query.DeleteStmt:
		return db.wal != nil && !db.catalog.IsTransactionActive()
	}
	return false
}

// autocommitRetryDelay is the pause before re-run attempt n: up to
// 50 µs * 2^n, capped at 5 ms, chosen at random so that colliding
// statements spread out.
func autocommitRetryDelay(attempt int) time.Duration {
	limit := 50 * time.Microsecond << min(attempt, 7)
	limit = min(limit, 5*time.Millisecond)
	return time.Duration(rand.Int64N(int64(limit))) + time.Microsecond // #nosec G404 -- retry jitter, not a secret
}

// sleepContext waits for d, reporting false if ctx ended first.
func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
