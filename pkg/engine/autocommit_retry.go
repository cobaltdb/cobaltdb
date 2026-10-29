package engine

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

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
func (db *DB) executeAutocommitWithRetry(ctx context.Context, sqlText string, stmt query.Statement, args []interface{}) (Result, error) {
	db.autocommitRetryMu.RLock()
	result, err := db.execute(ctx, sqlText, stmt, args)
	db.autocommitRetryMu.RUnlock()
	for attempt := 1; err != nil && errors.Is(err, txn.ErrConflict) && attempt <= maxAutocommitRetries; attempt++ {
		if !sleepContext(ctx, autocommitRetryDelay(attempt)) {
			break
		}
		db.autocommitRetryMu.Lock()
		result, err = db.execute(ctx, sqlText, stmt, args)
		db.autocommitRetryMu.Unlock()
	}
	return result, err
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
	return time.Duration(rand.Int64N(int64(limit))) + time.Microsecond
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
