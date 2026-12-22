package engine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// holdStmts runs stmts in a transaction of a session at level on its own
// goroutine and keeps the transaction open until the returned release is
// called (which rolls it back).
func holdStmts(t *testing.T, db *DB, level string, stmts ...string) (release func()) {
	t.Helper()
	ready, done, finished := make(chan error, 1), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		ctx := WithSession(context.Background(), NewSession())
		run := func(s string) error {
			if strings.HasPrefix(s, "SELECT") {
				rows, err := db.Query(ctx, s)
				if err == nil {
					rows.Close()
				}
				return err
			}
			_, err := db.Exec(ctx, s)
			return err
		}
		for _, s := range append([]string{"SET SESSION TRANSACTION ISOLATION LEVEL " + level, "BEGIN"}, stmts...) {
			if err := run(s); err != nil {
				ready <- err
				return
			}
		}
		ready <- nil
		<-done
		db.Exec(ctx, "ROLLBACK")
	}()
	if err := <-ready; err != nil {
		t.Fatalf("%v: %v", stmts, err)
	}
	return func() {
		close(done)
		<-finished
	}
}

// TestGapLocksHoldBackInserts: the locking reads, UPDATEs and DELETEs of
// REPEATABLE READ and SERIALIZABLE transactions hold back inserts into
// the primary key ranges they read, and lock tables they read without
// one whole, as InnoDB's next-key locks do (each case is MySQL 8.4's
// answer, integration/testdata/gap_locks.txt); READ COMMITTED takes no
// gap locks.
func TestGapLocksHoldBackInserts(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "g.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1,10),(5,50),(9,90)",
		"CREATE TABLE e (id INT PRIMARY KEY, v INT)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	const rr, rc, ser = "REPEATABLE READ", "READ COMMITTED", "SERIALIZABLE"
	cases := []struct {
		level string
		hold  string
		probe string
		waits bool
	}{
		// An equality missing its row locks the gap around it.
		{rr, "SELECT * FROM t WHERE id = 3 FOR UPDATE", "INSERT INTO t VALUES (2, 0)", true},
		{rr, "SELECT * FROM t WHERE id = 3 FOR UPDATE", "INSERT INTO t VALUES (4, 0)", true},
		{rr, "SELECT * FROM t WHERE id = 3 FOR UPDATE", "INSERT INTO t VALUES (6, 0)", false},
		{rr, "SELECT * FROM t WHERE id = 3 FOR UPDATE", "INSERT INTO t VALUES (0, 0)", false},
		{rr, "SELECT * FROM t WHERE id = 3 FOR UPDATE", "UPDATE t SET v = v WHERE id = 5", false},
		// One finding its row locks the row only.
		{rr, "SELECT * FROM t WHERE id = 5 FOR UPDATE", "INSERT INTO t VALUES (4, 0)", false},
		{rr, "SELECT * FROM t WHERE id = 5 FOR UPDATE", "INSERT INTO t VALUES (6, 0)", false},
		{rr, "SELECT * FROM t WHERE id = 5 FOR UPDATE", "UPDATE t SET v = v WHERE id = 5", true},
		// Also when the rest of the WHERE rejects it.
		{rr, "SELECT * FROM t WHERE id = 5 AND v = 999 FOR UPDATE", "UPDATE t SET v = v WHERE id = 5", true},
		// Ranges: to the neighbouring rows, or to an existing bound.
		{rr, "SELECT * FROM t WHERE id BETWEEN 2 AND 4 FOR UPDATE", "INSERT INTO t VALUES (3, 0)", true},
		{rr, "SELECT * FROM t WHERE id BETWEEN 2 AND 4 FOR UPDATE", "INSERT INTO t VALUES (7, 0)", false},
		{rr, "SELECT * FROM t WHERE id BETWEEN 2 AND 4 FOR UPDATE", "UPDATE t SET v = v WHERE id = 5", false},
		{rr, "SELECT * FROM t WHERE id BETWEEN 2 AND 5 FOR UPDATE", "INSERT INTO t VALUES (6, 0)", false},
		{rr, "SELECT * FROM t WHERE id > 5 FOR UPDATE", "INSERT INTO t VALUES (7, 0)", true},
		{rr, "SELECT * FROM t WHERE id > 5 FOR UPDATE", "INSERT INTO t VALUES (100, 0)", true},
		{rr, "SELECT * FROM t WHERE id > 5 FOR UPDATE", "INSERT INTO t VALUES (4, 0)", false},
		{rr, "SELECT * FROM t WHERE id > 5 FOR UPDATE", "UPDATE t SET v = v WHERE id = 9", true},
		{rr, "SELECT * FROM t WHERE id >= 5 FOR UPDATE", "INSERT INTO t VALUES (4, 0)", false},
		{rr, "SELECT * FROM t WHERE id >= 5 FOR UPDATE", "INSERT INTO t VALUES (6, 0)", true},
		{rr, "SELECT * FROM t WHERE id < 3 FOR UPDATE", "INSERT INTO t VALUES (0, 0)", true},
		{rr, "SELECT * FROM t WHERE id < 3 FOR UPDATE", "INSERT INTO t VALUES (4, 0)", true},
		{rr, "SELECT * FROM t WHERE id < 3 FOR UPDATE", "INSERT INTO t VALUES (6, 0)", false},
		{rr, "SELECT * FROM t WHERE id <= 5 FOR UPDATE", "INSERT INTO t VALUES (6, 0)", false},
		{rr, "SELECT * FROM t WHERE id > 9 FOR UPDATE", "INSERT INTO t VALUES (100, 0)", true},
		{rr, "SELECT * FROM t WHERE id > 9 FOR UPDATE", "INSERT INTO t VALUES (8, 0)", false},
		{rr, "SELECT * FROM t WHERE id > 3 AND id < 7 FOR UPDATE", "INSERT INTO t VALUES (8, 0)", true},
		{rr, "SELECT * FROM t WHERE id > 3 AND id < 7 FOR UPDATE", "UPDATE t SET v = v WHERE id = 1", false},
		{rr, "SELECT * FROM t WHERE id IN (3, 5, 11) FOR UPDATE", "INSERT INTO t VALUES (2, 0)", true},
		{rr, "SELECT * FROM t WHERE id IN (3, 5, 11) FOR UPDATE", "INSERT INTO t VALUES (7, 0)", false},
		{rr, "SELECT * FROM t WHERE id IN (3, 5, 11) FOR UPDATE", "INSERT INTO t VALUES (12, 0)", true},
		{rr, "SELECT * FROM e WHERE id = 3 FOR UPDATE", "INSERT INTO e VALUES (100, 0)", true},
		// FOR SHARE: the same gaps; rows shared.
		{rr, "SELECT * FROM t WHERE id > 5 FOR SHARE", "INSERT INTO t VALUES (7, 0)", true},
		{rr, "SELECT * FROM t WHERE id > 5 FOR SHARE", "UPDATE t SET v = v WHERE id = 9", true},
		// ORDER BY the key with LIMIT: up to the last row read.
		{rr, "SELECT * FROM t ORDER BY id LIMIT 1 FOR UPDATE", "INSERT INTO t VALUES (0, 0)", true},
		{rr, "SELECT * FROM t ORDER BY id LIMIT 1 FOR UPDATE", "INSERT INTO t VALUES (3, 0)", false},
		{rr, "SELECT * FROM t ORDER BY id LIMIT 1 FOR UPDATE", "UPDATE t SET v = v WHERE id = 5", false},
		{rr, "SELECT * FROM t ORDER BY id DESC LIMIT 1 FOR UPDATE", "INSERT INTO t VALUES (100, 0)", true},
		{rr, "SELECT * FROM t ORDER BY id DESC LIMIT 1 FOR UPDATE", "INSERT INTO t VALUES (7, 0)", true},
		{rr, "SELECT * FROM t ORDER BY id DESC LIMIT 1 FOR UPDATE", "INSERT INTO t VALUES (3, 0)", false},
		{rr, "SELECT * FROM t ORDER BY id DESC LIMIT 1 FOR UPDATE", "UPDATE t SET v = v WHERE id = 5", false},
		// Without a key condition: the table whole.
		{rr, "SELECT * FROM t WHERE v = 50 FOR UPDATE", "INSERT INTO t VALUES (100, 0)", true},
		{rr, "SELECT * FROM t WHERE v = 50 FOR UPDATE", "UPDATE t SET v = v WHERE id = 1", true},
		{rr, "SELECT COUNT(*) FROM t FOR SHARE", "INSERT INTO t VALUES (100, 0)", true},
		// UPDATE and DELETE.
		{rr, "UPDATE t SET v = v + 1 WHERE id BETWEEN 2 AND 4", "INSERT INTO t VALUES (3, 0)", true},
		{rr, "UPDATE t SET v = v + 1 WHERE id BETWEEN 2 AND 4", "INSERT INTO t VALUES (7, 0)", false},
		{rr, "DELETE FROM t WHERE id = 3", "INSERT INTO t VALUES (3, 0)", true},
		{rr, "DELETE FROM t WHERE id = 3", "INSERT INTO t VALUES (7, 0)", false},
		{rr, "DELETE FROM t WHERE id >= 9", "INSERT INTO t VALUES (100, 0)", true},
		{rr, "DELETE FROM t WHERE id >= 9", "INSERT INTO t VALUES (6, 0)", false},
		{rr, "UPDATE t SET v = v + 1 WHERE v = 50", "INSERT INTO t VALUES (100, 0)", true},
		{rr, "UPDATE t SET v = v + 1 WHERE v = 50", "UPDATE t SET v = v WHERE id = 9", true},
		// SERIALIZABLE plain reads lock as FOR SHARE.
		{ser, "SELECT * FROM t WHERE id > 5", "INSERT INTO t VALUES (7, 0)", true},
		{ser, "SELECT * FROM t WHERE id > 5", "INSERT INTO t VALUES (4, 0)", false},
		// READ COMMITTED: rows only.
		{rc, "SELECT * FROM t WHERE id = 3 FOR UPDATE", "INSERT INTO t VALUES (3, 0)", false},
		{rc, "SELECT * FROM t WHERE v = 50 FOR UPDATE", "INSERT INTO t VALUES (100, 0)", false},
		{rc, "SELECT * FROM t WHERE v = 50 FOR UPDATE", "UPDATE t SET v = v WHERE id = 1", false},
	}
	for _, c := range cases {
		release := holdStmts(t, db, c.level, c.hold)
		got := waits(t, db, "", c.probe)
		release()
		if got != c.waits {
			t.Errorf("%s: %s; then %s: waits = %v, want %v", c.level, c.hold, c.probe, got, c.waits)
		}
		// Undo the probe's insert, if it ran.
		if _, err := db.Exec(ctx, "DELETE FROM t WHERE id NOT IN (1, 5, 9)"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "DELETE FROM e"); err != nil {
			t.Fatal(err)
		}
	}
}

// sessionRunner runs statements in one session on its own goroutine.
type sessionRunner struct {
	in  chan string
	out chan error
}

func newSessionRunner(db *DB) *sessionRunner {
	r := &sessionRunner{in: make(chan string), out: make(chan error)}
	go func() {
		ctx := WithSession(context.Background(), NewSession())
		for s := range r.in {
			var err error
			if strings.HasPrefix(s, "SELECT") {
				var rows *Rows
				if rows, err = db.Query(ctx, s); err == nil {
					rows.Close()
				}
			} else {
				_, err = db.Exec(ctx, s)
			}
			r.out <- err
		}
	}()
	return r
}

func (r *sessionRunner) run(t *testing.T, s string) {
	t.Helper()
	r.in <- s
	if err := <-r.out; err != nil {
		t.Fatalf("%s: %v", s, err)
	}
}

// TestGapLocksDeadlockAndOwnInserts: gap locks of two transactions on one
// gap coexist, a transaction inserts into its own gap freely, and two
// holders inserting into each other's gap deadlock (1213), as in InnoDB;
// a read through a secondary index locks the values it reads, and an
// autocommitted locking read waits for the locks it meets.
func TestGapLocksDeadlockAndOwnInserts(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "g.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1,10),(5,50),(9,90)",
		"CREATE TABLE k (id INT PRIMARY KEY, v INT, KEY kv (v))",
		"INSERT INTO k VALUES (1,10),(5,50),(9,90)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	a, b := newSessionRunner(db), newSessionRunner(db)
	defer close(a.in)
	defer close(b.in)
	for _, r := range []*sessionRunner{a, b} {
		r.run(t, "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
		r.run(t, "BEGIN")
	}
	a.run(t, "SELECT * FROM t WHERE id = 3 FOR UPDATE")
	b.run(t, "SELECT * FROM t WHERE id = 4 FOR UPDATE") // gap locks coexist
	a.in <- "INSERT INTO t VALUES (2, 0)"               // waits for b's gap lock
	b.in <- "INSERT INTO t VALUES (3, 0)"               // and b for a's: a cycle
	errA, errB := <-a.out, <-b.out
	switch {
	case errA == nil && errB != nil && strings.Contains(errB.Error(), "eadlock"):
	case errB == nil && errA != nil && strings.Contains(errA.Error(), "eadlock"):
	default:
		t.Fatalf("crossed gap inserts: %v / %v, want one deadlock", errA, errB)
	}
	// The victim's transaction is gone; end the other one.
	db.Exec(ctx, "SELECT 1")
	a.in <- "ROLLBACK"
	<-a.out
	b.in <- "ROLLBACK"
	<-b.out

	// Own gap: inserts go through; others wait.
	a.run(t, "BEGIN")
	a.run(t, "SELECT * FROM t WHERE id > 9 FOR UPDATE")
	a.run(t, "INSERT INTO t VALUES (10, 0)")
	a.run(t, "INSERT INTO t VALUES (11, 0)")
	if !waits(t, db, "", "INSERT INTO t VALUES (12, 0)") {
		t.Error("an insert into another transaction's gap did not wait")
	}
	// An autocommitted locking read waits for the rows it meets.
	a.run(t, "SELECT * FROM t WHERE id = 5 FOR UPDATE")
	if !queryWaits(t, db, "SELECT * FROM t WHERE id = 5 FOR SHARE") {
		t.Error("an autocommitted FOR SHARE did not wait for a locked row")
	}
	a.run(t, "ROLLBACK")
	if waits(t, db, "", "INSERT INTO t VALUES (12, 0)") {
		t.Error("an insert waited after the gap's holder rolled back")
	}

	// A secondary index read locks the values it reads.
	a.run(t, "BEGIN")
	a.run(t, "SELECT * FROM k WHERE v = 50 FOR UPDATE")
	if !waits(t, db, "", "INSERT INTO k VALUES (100, 50)") {
		t.Error("an insert of a locked value did not wait")
	}
	if waits(t, db, "", "INSERT INTO k VALUES (101, 95)") {
		t.Error("an insert of another value waited")
	}
	if !waits(t, db, "", "UPDATE k SET v = 50 WHERE id = 9") {
		t.Error("an update into a locked value did not wait")
	}
	a.run(t, "ROLLBACK")
}

// queryWaits reports whether the autocommitted query q is still waiting
// after 200 ms; it is cancelled then.
func queryWaits(t *testing.T, db *DB, q string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(WithSession(context.Background(), NewSession()), 200*time.Millisecond)
	defer cancel()
	rows, err := db.Query(ctx, q)
	if err == nil {
		rows.Close()
		return false
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%s: %v", q, err)
	}
	return true
}
