package engine

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// On a disk database every autocommit statement is an implicit transaction
// validated at commit, and concurrent statements on the same row failed
// with "transaction conflict": 8 workers x 50 increments lost 283 of 400.
// They are now re-run until they commit.
func TestDiskAutocommitConflictsAreRetried(t *testing.T) {
	db, err := Open(t.TempDir()+"/retry.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE c (id INTEGER PRIMARY KEY, n INTEGER)",
		"INSERT INTO c VALUES (1, 0)",
		"CREATE TABLE u (id INTEGER PRIMARY KEY, email TEXT UNIQUE)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}

	var failures atomic.Int64
	var firstErr atomic.Value
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, err := db.Exec(ctx, "UPDATE c SET n = n + 1 WHERE id = 1"); err != nil {
					failures.Add(1)
					firstErr.CompareAndSwap(nil, err)
				}
			}
		}()
	}
	wg.Wait()
	var n int64
	if err := db.QueryRow(ctx, "SELECT n FROM c WHERE id = 1").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 160 || failures.Load() != 0 {
		t.Fatalf("n = %d after 160 increments, %d failed (first: %v)", n, failures.Load(), firstErr.Load())
	}

	// Racing inserts of one UNIQUE value: one wins, the others report the
	// constraint (after the re-run), not a conflict.
	var ok atomic.Int64
	errs := make(chan error, 8)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			if _, err := db.Exec(ctx, "INSERT INTO u VALUES (?, 'same@x.io')", w+1); err != nil {
				errs <- err
				return
			}
			ok.Add(1)
		}(w)
	}
	wg.Wait()
	close(errs)
	if ok.Load() != 1 {
		t.Fatalf("%d inserts of one UNIQUE value succeeded, want 1", ok.Load())
	}
	for err := range errs {
		if errors.Is(err, txn.ErrConflict) || !strings.Contains(strings.ToUpper(err.Error()), "UNIQUE") {
			t.Errorf("losing insert: %v, want a UNIQUE constraint error", err)
		}
	}

	// An autocommit write to a row an open transaction changed waits for
	// its row lock (as in InnoDB) and then applies on top of its commit.
	tx1, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx1.Exec(ctx, "UPDATE c SET n = n + 1 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	other := make(chan error, 1)
	go func() { // another connection (transactions belong to goroutines)
		_, err := db.Exec(ctx, "UPDATE c SET n = n + 10 WHERE id = 1")
		other <- err
	}()
	select {
	case err := <-other:
		t.Fatalf("the autocommit UPDATE did not wait for the row lock: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("explicit transaction commit: %v", err)
	}
	if err := <-other; err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, "SELECT n FROM c WHERE id = 1").Scan(&n); err != nil || n != 171 {
		t.Fatalf("n = %d, %v; want 171", n, err)
	}
}
