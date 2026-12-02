package engine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/metrics"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

func openRowLockDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "row_locks.db"), DefaultOptions())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{
		"CREATE TABLE acct (id INTEGER PRIMARY KEY, v INTEGER)",
		"INSERT INTO acct VALUES (1, 0), (2, 0)",
	} {
		if _, err := db.Exec(context.Background(), q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	return db
}

func rowValue(t *testing.T, db *DB, id int) int64 {
	t.Helper()
	rows, err := db.Query(context.Background(), "SELECT v FROM acct WHERE id = ?", id)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("row %d missing", id)
	}
	var v int64
	if err := rows.Scan(&v); err != nil {
		t.Fatalf("scan: %v", err)
	}
	return v
}

// stillBlocked reports whether nothing arrived on ch for a moment.
func stillBlocked(ch <-chan error) bool {
	select {
	case <-ch:
		return false
	case <-time.After(150 * time.Millisecond):
		return true
	}
}

func waitResult(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the waiting statement never finished")
		return nil
	}
}

// Two transactions updating one row: the second used to run on and fail
// at COMMIT with a conflict (MySQL 1213; sysbench oltp_read_write saw 30
// a second). Its UPDATE now waits for the first transaction's row lock,
// then reads the committed row, and both commits succeed.
func TestRowLockUpdateWaitsForOwner(t *testing.T) {
	db := openRowLockDB(t)
	ctx := context.Background()

	tx1, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(ctx, "UPDATE acct SET v = v + 1 WHERE id = 1"); err != nil {
		t.Fatalf("tx1 update: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		tx2, err := db.Begin(ctx)
		if err != nil {
			done <- err
			return
		}
		if _, err := tx2.Exec(ctx, "UPDATE acct SET v = v + 10 WHERE id = 1"); err != nil {
			_ = tx2.Rollback()
			done <- err
			return
		}
		done <- tx2.Commit()
	}()
	if !stillBlocked(done) {
		t.Fatal("the second UPDATE did not wait for the first transaction's row lock")
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}
	if err := waitResult(t, done); err != nil {
		t.Fatalf("second transaction: %v (want it to wait, then commit)", err)
	}
	if v := rowValue(t, db, 1); v != 11 {
		t.Fatalf("v = %d, want 11", v)
	}
}

// An autocommit UPDATE waits for an open transaction's row lock too.
func TestRowLockAutocommitWaits(t *testing.T) {
	db := openRowLockDB(t)
	ctx := context.Background()

	tx1, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(ctx, "UPDATE acct SET v = 100 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(ctx, "UPDATE acct SET v = v + 1 WHERE id = 1")
		done <- err
	}()
	if !stillBlocked(done) {
		t.Fatal("the autocommit UPDATE did not wait for the row lock")
	}
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := waitResult(t, done); err != nil {
		t.Fatalf("autocommit update: %v", err)
	}
	if v := rowValue(t, db, 1); v != 101 {
		t.Fatalf("v = %d, want 101", v)
	}
}

// Inserting a primary key another transaction inserted but has not
// committed waits, then fails as a duplicate key (MySQL behavior).
func TestRowLockInsertSameKeyWaitsThenDuplicates(t *testing.T) {
	db := openRowLockDB(t)
	ctx := context.Background()

	tx1, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(ctx, "INSERT INTO acct VALUES (5, 1)"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(ctx, "INSERT INTO acct VALUES (5, 2)")
		done <- err
	}()
	if !stillBlocked(done) {
		t.Fatal("the second INSERT of the key did not wait")
	}
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	err = waitResult(t, done)
	if err == nil || errors.Is(err, txn.ErrConflict) || !strings.Contains(strings.ToLower(err.Error()), "duplicate") {
		t.Fatalf("second insert: %v, want a duplicate key error", err)
	}
	if v := rowValue(t, db, 5); v != 1 {
		t.Fatalf("v = %d, want 1", v)
	}
}

// txWorker runs a transaction's calls on one goroutine (a Tx is bound to
// the goroutine that uses it).
type txWorker struct {
	calls chan func()
}

func newTxWorker(t *testing.T) *txWorker {
	w := &txWorker{calls: make(chan func())}
	go func() {
		for f := range w.calls {
			f()
		}
	}()
	t.Cleanup(func() { close(w.calls) })
	return w
}

// run starts f on the worker and returns a channel with its error.
func (w *txWorker) run(f func() error) <-chan error {
	ch := make(chan error, 1)
	w.calls <- func() { ch <- f() }
	return ch
}

// A lock cycle fails one transaction with ErrDeadlock and rolls it back,
// so the other gets the lock at once instead of waiting for the timeout.
func TestRowLockDeadlockRollsBackVictim(t *testing.T) {
	db := openRowLockDB(t)
	deadlocksBefore := metrics.GetTransactionMetrics().GetStats().DeadlocksDetected
	ctx := context.Background()
	w1, w2 := newTxWorker(t), newTxWorker(t)
	var tx1, tx2 *Tx

	if err := <-w1.run(func() (err error) {
		if tx1, err = db.Begin(ctx); err != nil {
			return err
		}
		_, err = tx1.Exec(ctx, "UPDATE acct SET v = 1 WHERE id = 1")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-w2.run(func() (err error) {
		if tx2, err = db.Begin(ctx); err != nil {
			return err
		}
		_, err = tx2.Exec(ctx, "UPDATE acct SET v = 2 WHERE id = 2")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	done := w1.run(func() error {
		_, err := tx1.Exec(ctx, "UPDATE acct SET v = 1 WHERE id = 2")
		return err
	})
	if !stillBlocked(done) {
		t.Fatal("tx1 did not wait for tx2's lock")
	}
	start := time.Now()
	err := <-w2.run(func() error {
		_, err := tx2.Exec(ctx, "UPDATE acct SET v = 2 WHERE id = 1")
		return err
	})
	if !errors.Is(err, catalog.ErrDeadlock) || !errors.Is(err, txn.ErrConflict) {
		t.Fatalf("closing the cycle: %v, want ErrDeadlock", err)
	}
	if err := waitResult(t, done); err != nil {
		t.Fatalf("tx1 after the victim's rollback: %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("tx1 waited for the lock timeout, not for the victim's rollback")
	}
	// The victim's later statements must fail, not run as autocommit
	// statements outside any transaction; its Rollback succeeds.
	if err := <-w2.run(func() error {
		_, err := tx2.Exec(ctx, "UPDATE acct SET v = 99 WHERE id = 2")
		return err
	}); !errors.Is(err, ErrTxRolledBack) {
		t.Fatalf("statement of the rolled-back victim: %v, want ErrTxRolledBack", err)
	}
	if err := <-w2.run(func() error { return tx2.Rollback() }); err != nil {
		t.Fatalf("rollback of the victim: %v", err)
	}
	if err := <-w1.run(func() error { return tx1.Commit() }); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}
	if a, b := rowValue(t, db, 1), rowValue(t, db, 2); a != 1 || b != 1 {
		t.Fatalf("rows = %d, %d; want 1, 1 (only tx1's writes)", a, b)
	}
	// SHOW STATUS reports the wait and the deadlock, as InnoDB does.
	vars := db.StatusVariables()
	if vars["Innodb_deadlocks"] != 1 || vars["Innodb_row_lock_waits"] < 1 || vars["Innodb_row_lock_current_waits"] != 0 {
		t.Errorf("Innodb_deadlocks=%d Innodb_row_lock_waits=%d Innodb_row_lock_current_waits=%d, want 1, >=1, 0",
			vars["Innodb_deadlocks"], vars["Innodb_row_lock_waits"], vars["Innodb_row_lock_current_waits"])
	}
	// So do /transaction-metrics and Prometheus (cobaltdb_deadlocks_detected_total).
	if got := metrics.GetTransactionMetrics().GetStats().DeadlocksDetected - deadlocksBefore; got < 1 {
		t.Errorf("transaction metrics counted %d deadlocks, want at least 1", got)
	}
}

// Innodb_rows_inserted/updated/deleted count the rows DML statements
// wrote (UPDATE: rows changed), for monitoring's row-operation graphs.
func TestInnodbRowCounters(t *testing.T) {
	db := openRowLockDB(t)
	ctx := context.Background()
	before := db.StatusVariables()
	for _, q := range []string{
		"INSERT INTO acct VALUES (10, 0), (11, 0), (12, 0)",
		"UPDATE acct SET v = 5 WHERE id >= 10",
		"UPDATE acct SET v = 5 WHERE id = 10", // matched, unchanged
		"DELETE FROM acct WHERE id = 12",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	after := db.StatusVariables()
	for name, want := range map[string]int64{"Innodb_rows_inserted": 3, "Innodb_rows_updated": 3, "Innodb_rows_deleted": 1} {
		if got := after[name] - before[name]; got != want {
			t.Errorf("%s grew by %d, want %d", name, got, want)
		}
	}
}

// A row held longer than the lock wait timeout fails the waiter with
// ErrLockWaitTimeout (MySQL 1205).
func TestRowLockWaitTimeout(t *testing.T) {
	db := openRowLockDB(t)
	db.catalog.SetRowLockWaitTimeout(200 * time.Millisecond)
	timeoutsBefore := metrics.GetTransactionMetrics().GetStats().LockTimeouts
	ctx := context.Background()
	w1 := newTxWorker(t)
	var tx1 *Tx
	if err := <-w1.run(func() (err error) {
		if tx1, err = db.Begin(ctx); err != nil {
			return err
		}
		_, err = tx1.Exec(ctx, "UPDATE acct SET v = 1 WHERE id = 1")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	defer func() { <-w1.run(func() error { return tx1.Rollback() }) }()

	_, err := db.Exec(ctx, "UPDATE acct SET v = 9 WHERE id = 1")
	if !errors.Is(err, catalog.ErrLockWaitTimeout) {
		t.Fatalf("update of a locked row: %v, want ErrLockWaitTimeout", err)
	}
	if got := metrics.GetTransactionMetrics().GetStats().LockTimeouts - timeoutsBefore; got < 1 {
		t.Errorf("transaction metrics counted %d lock timeouts, want at least 1", got)
	}
}

// A multi-row statement that stops at a locked row is rolled back to its
// start and run again once the lock is free: no row is updated twice,
// and its first rows are not logged twice.
func TestRowLockMultiRowStatementRestarts(t *testing.T) {
	db := openRowLockDB(t)
	ctx := context.Background()

	tx1, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(ctx, "UPDATE acct SET v = v + 100 WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		tx2, err := db.Begin(ctx)
		if err != nil {
			done <- err
			return
		}
		if _, err := tx2.Exec(ctx, "UPDATE acct SET v = v + 1"); err != nil {
			_ = tx2.Rollback()
			done <- err
			return
		}
		done <- tx2.Commit()
	}()
	if !stillBlocked(done) {
		t.Fatal("the multi-row UPDATE did not wait")
	}
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := waitResult(t, done); err != nil {
		t.Fatalf("multi-row update: %v", err)
	}
	if a, b := rowValue(t, db, 1), rowValue(t, db, 2); a != 1 || b != 101 {
		t.Fatalf("rows = %d, %d; want 1, 101", a, b)
	}
}

// SELECT ... FOR UPDATE locks the rows it returns. The read-modify-write
// pattern (SELECT v FOR UPDATE; UPDATE v = <read + 1>; COMMIT) used to let
// every concurrent transaction read the same v and all but one fail at
// COMMIT with a conflict; now each waits for the previous one and reads
// its committed value, and none fails.
func TestRowLockSelectForUpdateSerializesReadModifyWrite(t *testing.T) {
	db := openRowLockDB(t)
	ctx := context.Background()
	const workers, rounds = 8, 10
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		go func() {
			for r := 0; r < rounds; r++ {
				err := func() error {
					tx, err := db.Begin(ctx)
					if err != nil {
						return err
					}
					rows, err := tx.Query(ctx, "SELECT v FROM acct WHERE id = 1 FOR UPDATE")
					if err != nil {
						_ = tx.Rollback()
						return err
					}
					var v int64
					if rows.Next() {
						_ = rows.Scan(&v)
					}
					rows.Close()
					if _, err := tx.Exec(ctx, "UPDATE acct SET v = ? WHERE id = 1", v+1); err != nil {
						_ = tx.Rollback()
						return err
					}
					return tx.Commit()
				}()
				if err != nil {
					errs <- err
					return
				}
			}
			errs <- nil
		}()
	}
	for w := 0; w < workers; w++ {
		if err := <-errs; err != nil {
			t.Fatalf("read-modify-write transaction: %v (want none to fail)", err)
		}
	}
	if v := rowValue(t, db, 1); v != workers*rounds {
		t.Fatalf("v = %d, want %d", v, workers*rounds)
	}
}

// A write to a row another transaction read FOR UPDATE waits for it.
func TestRowLockWriteWaitsForSelectForUpdate(t *testing.T) {
	db := openRowLockDB(t)
	ctx := context.Background()
	tx1, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := tx1.Query(ctx, "SELECT v FROM acct WHERE id = 1 FOR UPDATE")
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(ctx, "UPDATE acct SET v = 50 WHERE id = 1")
		done <- err
	}()
	if !stillBlocked(done) {
		t.Fatal("the UPDATE did not wait for the FOR UPDATE lock")
	}
	if _, err := tx1.Exec(ctx, "UPDATE acct SET v = 7 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit: %v (the locked row must not have changed)", err)
	}
	if err := waitResult(t, done); err != nil {
		t.Fatal(err)
	}
	if v := rowValue(t, db, 1); v != 50 {
		t.Fatalf("v = %d, want 50 (the waiting UPDATE runs last)", v)
	}
}

// Two transactions claiming one UNIQUE value: the second used to succeed
// at the statement and fail at COMMIT (Django's get_or_create expects the
// IntegrityError at the INSERT, inside its savepoint). Its INSERT now
// waits for the first transaction; after a commit it fails there with a
// duplicate error, after a rollback it succeeds.
func TestRowLockUniqueValueWaits(t *testing.T) {
	for _, tc := range []struct{ name, ddl string }{
		{"column", "CREATE TABLE usr (id INTEGER PRIMARY KEY, email VARCHAR(50) UNIQUE)"},
		{"index", "CREATE TABLE usr (id INTEGER PRIMARY KEY, email VARCHAR(50)); CREATE UNIQUE INDEX usr_email ON usr (email)"},
	} {
		for _, commit := range []bool{true, false} {
			name := tc.name + map[bool]string{true: "/commit", false: "/rollback"}[commit]
			t.Run(name, func(t *testing.T) {
				db, err := Open(filepath.Join(t.TempDir(), "uniq.db"), DefaultOptions())
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				ctx := context.Background()
				for _, q := range strings.Split(tc.ddl, "; ") {
					if _, err := db.Exec(ctx, q); err != nil {
						t.Fatalf("%s: %v", q, err)
					}
				}
				tx1, err := db.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tx1.Exec(ctx, "INSERT INTO usr VALUES (1, 'a@x.io')"); err != nil {
					t.Fatal(err)
				}
				insert := make(chan error, 1)
				result := make(chan error, 1)
				go func() {
					tx2, err := db.Begin(ctx)
					if err != nil {
						insert <- err
						return
					}
					_, err = tx2.Exec(ctx, "INSERT INTO usr VALUES (2, 'a@x.io')")
					insert <- err
					if err != nil {
						_ = tx2.Rollback()
						result <- nil
						return
					}
					result <- tx2.Commit()
				}()
				if !stillBlocked(insert) {
					t.Fatal("the second INSERT of the value did not wait")
				}
				if commit {
					err = tx1.Commit()
				} else {
					err = tx1.Rollback()
				}
				if err != nil {
					t.Fatal(err)
				}
				err = waitResult(t, insert)
				if commit {
					if err == nil || errors.Is(err, txn.ErrConflict) || !strings.Contains(strings.ToUpper(err.Error()), "UNIQUE") {
						t.Fatalf("second INSERT after the commit: %v, want a UNIQUE error at the statement", err)
					}
				} else if err != nil {
					t.Fatalf("second INSERT after the rollback: %v", err)
				}
				if err := waitResult(t, result); err != nil {
					t.Fatalf("second transaction: %v", err)
				}
			})
		}
	}
}
