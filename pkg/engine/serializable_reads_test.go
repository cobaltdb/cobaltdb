package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// holdRead runs read in a transaction of a session at level on its own
// goroutine and keeps the transaction open until the returned release is
// called (which returns the COMMIT's error).
func holdRead(t *testing.T, db *DB, level, read string) (release func() error) {
	t.Helper()
	ready, done, finished := make(chan error, 1), make(chan struct{}), make(chan error, 1)
	go func() {
		ctx := WithSession(context.Background(), NewSession())
		if _, err := db.Exec(ctx, "SET SESSION TRANSACTION ISOLATION LEVEL "+level); err != nil {
			ready <- err
			return
		}
		if _, err := db.Exec(ctx, "BEGIN"); err != nil {
			ready <- err
			return
		}
		rows, err := db.Query(ctx, read)
		if err == nil {
			rows.Close()
		}
		ready <- err
		<-done
		_, err = db.Exec(ctx, "COMMIT")
		finished <- err
	}()
	if err := <-ready; err != nil {
		t.Fatalf("%s: %v", read, err)
	}
	return func() error {
		close(done)
		return <-finished
	}
}

// waits reports whether stmt, run in its own session (inside a
// transaction of level when level is set, else autocommitted), is still
// waiting after 200 ms; it is cancelled then.
func waits(t *testing.T, db *DB, level, stmt string) bool {
	t.Helper()
	res := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(WithSession(context.Background(), NewSession()), 200*time.Millisecond)
		defer cancel()
		if level != "" {
			db.Exec(ctx, "SET SESSION TRANSACTION ISOLATION LEVEL "+level)
			db.Exec(ctx, "BEGIN")
			defer db.Exec(context.Background(), "ROLLBACK")
		}
		var err error
		if level != "" {
			var rows *Rows
			if rows, err = db.Query(ctx, stmt); err == nil {
				rows.Close()
			}
		} else {
			_, err = db.Exec(ctx, stmt)
		}
		res <- err
	}()
	err := <-res
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%s: %v", stmt, err)
	}
	return err != nil
}

// TestSerializableReadsLockEveryBlock: a SERIALIZABLE transaction's plain
// SELECT locks the rows of every table it reads, through the aggregate
// fast paths (COUNT(*), SUM, MAX of the key, which skipped the locking
// block also for an explicit FOR SHARE), derived tables, CTEs merged into
// the outer query and set operations; a REPEATABLE READ one locks
// nothing; shared locks of two SERIALIZABLE readers coexist, also when
// a nested query's clause ended inside the outer one's.
func TestSerializableReadsLockEveryBlock(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "s.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1,10),(2,20)",
		"CREATE TABLE u (id INT PRIMARY KEY, w INT)",
		"INSERT INTO u VALUES (1,100)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		level, read, write string
		blocks             bool
	}{
		{"SERIALIZABLE", "SELECT v FROM t WHERE id = 1", "UPDATE t SET v = v + 1 WHERE id = 1", true},
		{"SERIALIZABLE", "SELECT v FROM t WHERE id = 1", "UPDATE t SET v = v + 1 WHERE id = 2", false},
		{"SERIALIZABLE", "SELECT COUNT(*) FROM t", "UPDATE t SET v = v + 1 WHERE id = 2", true},
		{"SERIALIZABLE", "SELECT SUM(v) FROM t", "UPDATE t SET v = v + 1 WHERE id = 2", true},
		{"SERIALIZABLE", "SELECT MAX(id) FROM t", "UPDATE t SET v = v + 1 WHERE id = 2", true},
		{"SERIALIZABLE", "SELECT x.w FROM (SELECT w FROM u) AS x", "UPDATE u SET w = w + 1", true},
		{"SERIALIZABLE", "WITH c AS (SELECT w FROM u) SELECT w FROM c", "UPDATE u SET w = w + 1", true},
		{"SERIALIZABLE", "SELECT v FROM t WHERE id = 1 UNION ALL SELECT w FROM u", "UPDATE u SET w = w + 1", true},
		{"SERIALIZABLE", "SELECT v FROM t WHERE id = (SELECT id FROM u)", "UPDATE u SET w = w + 1", true},
		{"SERIALIZABLE", "SELECT 1", "UPDATE t SET v = v + 1 WHERE id = 1", false},
		{"REPEATABLE READ", "SELECT COUNT(*) FROM t", "UPDATE t SET v = v + 1 WHERE id = 2", false},
		{"READ COMMITTED", "SELECT COUNT(*) FROM t FOR SHARE", "UPDATE t SET v = v + 1 WHERE id = 2", true},
		{"READ COMMITTED", "SELECT SUM(v) FROM t FOR UPDATE", "UPDATE t SET v = v + 1 WHERE id = 2", true},
	}
	for _, c := range cases {
		release := holdRead(t, db, c.level, c.read)
		got := waits(t, db, "", c.write)
		if err := release(); err != nil {
			t.Fatalf("%s: COMMIT: %v", c.read, err)
		}
		if got != c.blocks {
			t.Errorf("%s %q: %q waited %v, want %v", c.level, c.read, c.write, got, c.blocks)
		}
	}
	// Two SERIALIZABLE readers of a row share it, the second's subquery
	// included (its clause put the outer query's mode back).
	release := holdRead(t, db, "SERIALIZABLE", "SELECT v FROM t WHERE id = (SELECT id FROM u)")
	if waits(t, db, "SERIALIZABLE", "SELECT v FROM t WHERE id = (SELECT id FROM u)") {
		t.Error("a second SERIALIZABLE reader waited for the first")
	}
	if !waits(t, db, "SERIALIZABLE", "SELECT v FROM t WHERE id = 1 FOR UPDATE") {
		t.Error("FOR UPDATE did not wait for a SERIALIZABLE reader")
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
}
