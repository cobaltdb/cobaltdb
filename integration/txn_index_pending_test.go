package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

func openDiskDB(t *testing.T, name string) *engine.DB {
	t.Helper()
	db, err := engine.Open(filepath.Join(t.TempDir(), name), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// After a transaction's first write to a table, every statement on it
// stopped using indexes and the primary key (the index trees only learn the
// buffered writes at COMMIT) and scanned the whole table. Indexes are used
// again, with the transaction's own written rows added to the candidates;
// the results must still include its inserts and updates and leave out
// its deletes.
func TestIndexesServeTransactionsWithPendingWrites(t *testing.T) {
	db := openDiskDB(t, "pending.db")
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v TEXT)")
	mustExec(t, db, ctx, "CREATE INDEX t_k ON t (k)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 10, 'd')")

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{
		"UPDATE t SET k = 99 WHERE id = 1",
		"DELETE FROM t WHERE id = 2",
		"INSERT INTO t VALUES (5, 99, 'e')",
		"UPDATE t SET v = 'z' WHERE k = 99",
	} {
		if _, err := tx.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	query := func(q string) string {
		t.Helper()
		rows, err := tx.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var a, b interface{}
			if err := rows.Scan(&a, &b); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprint(a, ":", b))
		}
		return strings.Join(out, ",")
	}
	for q, want := range map[string]string{
		"SELECT id, v FROM t WHERE k = 99 ORDER BY id":             "1:z,5:z",
		"SELECT id, v FROM t WHERE k = 10 ORDER BY id":             "4:d",
		"SELECT id, v FROM t WHERE id = 2":                         "",
		"SELECT id, v FROM t WHERE id IN (1, 2, 5) ORDER BY id":    "1:z,5:z",
		"SELECT id, k FROM t WHERE id BETWEEN 1 AND 5 ORDER BY id": "1:99,3:30,4:10,5:99",
		"SELECT COUNT(*), SUM(k) FROM t WHERE id BETWEEN 1 AND 5":  "4:238",
	} {
		if got := query(q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, k, v FROM t ORDER BY id"); got != "1|99|z;3|30|c;4|10|d;5|99|z" {
		t.Errorf("after COMMIT: %s", got)
	}
}

// Concurrent transactions that DELETE and re-INSERT the same keys (some of
// them absent) must only ever fail with a retryable conflict: a duplicate
// key error made sysbench's oltp_read_write abort. A COMMIT applied a
// key's tombstone before its new row, so another statement could see it
// missing, and an INSERT of a key this transaction had found absent ran
// into a concurrent insert of it.
func TestConcurrentDeleteInsertSameKeysOnlyConflicts(t *testing.T) {
	db := openDiskDB(t, "delins.db")
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
	for i := 0; i < 10; i += 2 { // odd keys start absent
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO t VALUES (%d, 0)", i))
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				key := (w*7 + i) % 10
				tx, err := db.Begin(ctx)
				if err != nil {
					errs <- err
					return
				}
				_, err = tx.Exec(ctx, fmt.Sprintf("DELETE FROM t WHERE id = %d", key))
				if err == nil {
					_, err = tx.Exec(ctx, fmt.Sprintf("INSERT INTO t VALUES (%d, %d)", key, i))
				}
				if err == nil {
					err = tx.Commit()
				} else {
					_ = tx.Rollback()
				}
				if err != nil && !errors.Is(err, txn.ErrConflict) {
					errs <- fmt.Errorf("worker %d key %d: %w", w, key, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM t"); got != "10" {
		t.Errorf("rows: %s, want 10", got)
	}
}

// An SQL COMMIT no longer flushes the table trees (that rewrote whole
// trees on every COMMIT); the WAL alone makes it durable. A copy of the
// files taken right after COMMIT, without closing (a crash), must open
// with the committed rows.
func TestSQLCommitIsDurableWithoutFlush(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "commit.db")
	db, err := engine.Open(path, &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 'a')")
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"BEGIN", "UPDATE t SET v = 'b' WHERE id = 1", "INSERT INTO t VALUES (2, 'c')", "COMMIT"} {
		mustExec(t, db, ctx, s)
	}
	crash := filepath.Join(dir, "crash")
	if err := os.Mkdir(crash, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", ".wal", "-journal"} {
		b, err := os.ReadFile(path + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(crash, "commit.db"+suffix), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	reopened, err := engine.Open(filepath.Join(crash, "commit.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if got := rowsToStr(t, reopened, ctx, "SELECT id, v FROM t ORDER BY id"); got != "1|b;2|c" {
		t.Errorf("after a crash right after COMMIT: %s", got)
	}
}

// MySQL generates the next AUTO_INCREMENT value for 0 as for NULL, unless
// sql_mode has NO_AUTO_VALUE_ON_ZERO (which mysqldump sets to keep 0 ids);
// 0 was stored as given, so a second 0 was a duplicate key (sysbench's
// oltp_insert inserts 0).
func TestAutoIncrementZero(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE a (id INT PRIMARY KEY AUTO_INCREMENT, v TEXT)")
	mustExec(t, db, ctx, "INSERT INTO a (id, v) VALUES (0, 'x'), (0, 'y')")
	mustExec(t, db, ctx, "INSERT INTO a VALUES (NULL, 'z')")
	if _, err := db.Exec(ctx, "INSERT INTO a (id, v) VALUES (?, 'p')", 0); err != nil {
		t.Fatal(err)
	}
	sess := engine.NewSession()
	sctx := engine.WithSession(ctx, sess)
	mustExec(t, db, sctx, "SET sql_mode = 'NO_AUTO_VALUE_ON_ZERO'")
	mustExec(t, db, sctx, "INSERT INTO a (id, v) VALUES (0, 'zero')")
	if got := rowsToStr(t, db, ctx, "SELECT id, v FROM a ORDER BY id"); got != "0|zero;1|x;2|y;3|z;4|p" {
		t.Errorf("rows: %s", got)
	}
}
