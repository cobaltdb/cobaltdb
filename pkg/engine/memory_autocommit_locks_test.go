package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// TestMemoryAutocommitWritesWaitForRowLocks: on a database without a WAL
// an autocommit INSERT, UPDATE or DELETE waits for the rows (and gaps)
// other transactions lock and then runs on their committed rows, as
// InnoDB's do, instead of writing at once and failing the holder's
// COMMIT with a conflict; with no lock held the write takes the direct
// path again.
func TestMemoryAutocommitWritesWaitForRowLocks(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1, 10), (2, 20), (5, 50), (9, 90)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	value := func(id int) int64 {
		t.Helper()
		rows, err := db.Query(ctx, fmt.Sprintf("SELECT v FROM t WHERE id = %d", id))
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var v int64
		if !rows.Next() {
			return -1
		}
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}

	cases := []struct {
		name, level string
		hold        []string
		write       string
		waits       bool
	}{
		{"FOR UPDATE holds UPDATE", "READ COMMITTED", []string{"SELECT v FROM t WHERE id = 1 FOR UPDATE"}, "UPDATE t SET v = v + 1 WHERE id = 1", true},
		{"FOR SHARE holds DELETE", "READ COMMITTED", []string{"SELECT v FROM t WHERE id = 2 FOR SHARE"}, "DELETE FROM t WHERE id = 2", true},
		{"buffered write holds UPDATE", "READ COMMITTED", []string{"UPDATE t SET v = 11 WHERE id = 1"}, "UPDATE t SET v = 12 WHERE id = 1", true},
		{"other row is free", "READ COMMITTED", []string{"SELECT v FROM t WHERE id = 1 FOR UPDATE"}, "UPDATE t SET v = 21 WHERE id = 2", false},
		{"SERIALIZABLE read holds UPDATE", "SERIALIZABLE", []string{"SELECT v FROM t WHERE id = 5"}, "UPDATE t SET v = 51 WHERE id = 5", true},
		{"gap lock holds INSERT", "REPEATABLE READ", []string{"SELECT v FROM t WHERE id > 5 FOR UPDATE"}, "INSERT INTO t VALUES (7, 70)", true},
		{"READ COMMITTED takes no gap lock", "READ COMMITTED", []string{"SELECT v FROM t WHERE id > 5 FOR UPDATE"}, "INSERT INTO t VALUES (6, 60)", false},
	}
	for _, tc := range cases {
		release := holdStmts(t, db, tc.level, tc.hold...)
		if got := waits(t, db, "", tc.write); got != tc.waits {
			t.Errorf("%s: %s waited %v, want %v", tc.name, tc.write, got, tc.waits)
		}
		release()
	}
	if db.catalog.DirectWritesBlocked() {
		t.Fatal("direct writes still blocked after every transaction ended")
	}

	// The waiting write runs once the holder commits, on its row; both
	// succeed (the holder's COMMIT used to fail with a conflict).
	a := newSessionRunner(db)
	defer close(a.in)
	a.run(t, "BEGIN")
	a.run(t, "SELECT v FROM t WHERE id = 9 FOR UPDATE")
	a.run(t, "UPDATE t SET v = 100 WHERE id = 9")
	done := make(chan error, 1)
	go func() {
		_, err := db.Exec(WithSession(ctx, NewSession()), "UPDATE t SET v = v + 1 WHERE id = 9")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the autocommit UPDATE did not wait: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	a.run(t, "COMMIT")
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if v := value(9); v != 101 {
		t.Errorf("v = %d, want 101", v)
	}

	// A wait ends with 1205 after the lock wait timeout.
	db.catalog.SetRowLockWaitTimeout(50 * time.Millisecond)
	defer db.catalog.SetRowLockWaitTimeout(0)
	release := holdStmts(t, db, "READ COMMITTED", "SELECT v FROM t WHERE id = 1 FOR UPDATE")
	_, err = db.Exec(WithSession(ctx, NewSession()), "UPDATE t SET v = 0 WHERE id = 1")
	release()
	if !errors.Is(err, catalog.ErrLockWaitTimeout) {
		t.Errorf("UPDATE of a locked row: %v, want ErrLockWaitTimeout", err)
	}
}

// TestMemoryAutocommitAndLockingTransactionsInterleave: autocommit
// increments and FOR UPDATE transactions running together on a
// database without a WAL all succeed and lose nothing; a transaction
// taking its first lock while a direct write runs waits for it.
func TestMemoryAutocommitAndLockingTransactionsInterleave(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE c (id INT PRIMARY KEY, n INT)",
		"INSERT INTO c VALUES (1, 0)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	const workers, rounds = 4, 50
	var wg sync.WaitGroup
	errs := make(chan error, 2*workers)
	for w := 0; w < workers; w++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			sctx := WithSession(ctx, NewSession())
			for i := 0; i < rounds; i++ {
				if _, err := db.Exec(sctx, "UPDATE c SET n = n + 1 WHERE id = 1"); err != nil {
					errs <- fmt.Errorf("autocommit: %w", err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			sctx := WithSession(ctx, NewSession())
			for i := 0; i < rounds; i++ {
				err := func() error {
					if _, err := db.Exec(sctx, "BEGIN"); err != nil {
						return err
					}
					rows, err := db.Query(sctx, "SELECT n FROM c WHERE id = 1 FOR UPDATE")
					if err != nil {
						db.Exec(sctx, "ROLLBACK")
						return err
					}
					var n int64
					rows.Next()
					rows.Scan(&n)
					rows.Close()
					if _, err := db.Exec(sctx, fmt.Sprintf("UPDATE c SET n = %d WHERE id = 1", n+1)); err != nil {
						db.Exec(sctx, "ROLLBACK")
						return err
					}
					_, err = db.Exec(sctx, "COMMIT")
					return err
				}()
				if err != nil {
					errs <- fmt.Errorf("transaction: %w", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	rows, err := db.Query(ctx, "SELECT n FROM c WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var n int64
	rows.Next()
	rows.Scan(&n)
	if n != 2*workers*rounds {
		t.Errorf("n = %d, want %d", n, 2*workers*rounds)
	}
}

// TestBufferedInsertAbsentKeyBackstop: a buffered INSERT notes that its
// key was absent (PendingWrite.readAbsent); a writer that takes no row
// lock inserting the key meanwhile (a direct autocommit write, which runs
// here because the transaction's statement was not marked and took no
// locks) makes its COMMIT fail with a conflict rather than overwrite the
// row.
func TestBufferedInsertAbsentKeyBackstop(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE ab (id INT PRIMARY KEY, v INT)"); err != nil {
		t.Fatal(err)
	}
	stmt, err := query.Parse("INSERT INTO ab VALUES (5, 50)")
	if err != nil {
		t.Fatal(err)
	}
	buffered, commit, committed := make(chan error), make(chan struct{}), make(chan error)
	go func() {
		db.catalog.BeginTransaction(db.nextTxnID.Add(1))
		_, _, err := db.catalog.Insert(ctx, stmt.(*query.InsertStmt), nil)
		buffered <- err
		<-commit
		if err = db.catalog.CommitTransaction(); err != nil {
			db.catalog.RollbackTransaction()
		}
		committed <- err
	}()
	if err := <-buffered; err != nil {
		t.Fatal(err)
	}
	if db.catalog.DirectWritesBlocked() {
		t.Fatal("an unmarked statement took locks")
	}
	if _, err := db.Exec(ctx, "INSERT INTO ab VALUES (5, 99)"); err != nil {
		t.Fatal(err)
	}
	close(commit)
	if err := <-committed; !errors.Is(err, txn.ErrConflict) {
		t.Fatalf("COMMIT over a key inserted meanwhile: %v, want a conflict", err)
	}
	rows, err := db.Query(ctx, "SELECT v FROM ab WHERE id = 5")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var v int64
	if !rows.Next() || rows.Scan(&v) != nil || v != 99 {
		t.Fatalf("row 5 v = %d, want 99 (the committed insert)", v)
	}
}
