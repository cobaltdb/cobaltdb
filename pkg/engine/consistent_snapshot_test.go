package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func queryOne(t *testing.T, db *DB, ctx context.Context, sql string) string {
	t.Helper()
	rows, err := db.Query(ctx, sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		vals := make([]interface{}, len(rows.Columns()))
		ptrs := make([]interface{}, len(vals))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, len(vals))
		for i, v := range vals {
			parts[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(parts, ","))
	}
	return strings.Join(out, ";")
}

// START TRANSACTION WITH CONSISTENT SNAPSHOT was accepted but every SELECT
// read committed data, so mysqldump --single-transaction dumped tables
// from different moments. The transaction's SELECTs now read the database
// as of its start, through every read path.
func TestConsistentSnapshotTransaction(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "snap.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER, tag TEXT)",
		"CREATE INDEX a_tag ON a (tag)",
		"CREATE TABLE b (id INTEGER PRIMARY KEY, a_id INTEGER, w INTEGER)",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 50; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO a VALUES (?, ?, ?)", i, i*10, fmt.Sprintf("t%d", i%5)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "INSERT INTO b VALUES (?, ?, ?)", i, i, 1); err != nil {
			t.Fatal(err)
		}
	}
	queries := []string{
		"SELECT COUNT(*), SUM(v) FROM a",
		"SELECT v FROM a WHERE id = 7",
		"SELECT id FROM a WHERE tag = 't3' ORDER BY id",
		"SELECT MIN(id), MAX(id) FROM a",
		"SELECT id, v FROM a ORDER BY id DESC LIMIT 3",
		"SELECT SUM(a.v * b.w) FROM a JOIN b ON b.a_id = a.id",
		"SELECT tag, COUNT(*) FROM a GROUP BY tag ORDER BY tag",
		"SELECT id FROM a WHERE id BETWEEN 45 AND 60 ORDER BY id",
		"SELECT COUNT(*) FROM b WHERE a_id IN (SELECT id FROM a WHERE v > 250)",
	}
	before := make([]string, len(queries))
	for i, q := range queries {
		before[i] = queryOne(t, db, ctx, q)
	}

	// The transaction runs on its own goroutine (transactions belong to
	// goroutines), the writes on this one.
	start, check, done := make(chan struct{}), make(chan struct{}), make(chan error)
	var inTxn []string
	go func() {
		if _, err := db.Exec(ctx, "START TRANSACTION WITH CONSISTENT SNAPSHOT"); err != nil {
			done <- err
			return
		}
		close(start)
		<-check
		for _, q := range queries {
			inTxn = append(inTxn, queryOne(t, db, ctx, q))
		}
		// Locking reads and own writes see current rows.
		inTxn = append(inTxn, queryOne(t, db, ctx, "SELECT v FROM a WHERE id = 7 FOR UPDATE"))
		if _, err := db.Exec(ctx, "INSERT INTO a VALUES (100, 1, 'own')"); err != nil {
			done <- err
			return
		}
		inTxn = append(inTxn, queryOne(t, db, ctx, "SELECT COUNT(*) FROM a WHERE id = 100"))
		_, err := db.Exec(ctx, "COMMIT")
		done <- err
	}()
	<-start
	for _, sql := range []string{
		"UPDATE a SET v = v + 1000 WHERE id = 7",
		"UPDATE a SET tag = 't3' WHERE id = 4",
		"DELETE FROM a WHERE id = 50",
		"INSERT INTO a VALUES (51, 9, 't3')",
		"UPDATE b SET w = 2 WHERE id < 10",
		"DELETE FROM b WHERE id = 20",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	close(check)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for i, q := range queries {
		if inTxn[i] != before[i] {
			t.Errorf("%s in the snapshot = %q, want %q (as at its start)", q, inTxn[i], before[i])
		}
	}
	if got := inTxn[len(queries)]; got != "1070" {
		t.Errorf("FOR UPDATE read %q, want the current 1070", got)
	}
	if got := inTxn[len(queries)+1]; got != "1" {
		t.Errorf("own insert not visible in the transaction: %q", got)
	}
	if got := queryOne(t, db, ctx, "SELECT v FROM a WHERE id = 7"); got != "1070" {
		t.Errorf("after commit v = %q", got)
	}
}

// A join disturbed by commits used to be rerun and finally run with every
// write excluded; it now reads a snapshot of its tables.
func TestDisturbedJoinReadsSnapshot(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "join.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE x (id INTEGER PRIMARY KEY, bal INTEGER)",
		"CREATE TABLE y (id INTEGER PRIMARY KEY, bal INTEGER)",
		"INSERT INTO x VALUES (1, 10), (2, 10)",
		"INSERT INTO y VALUES (1, 10), (2, 10)",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	// Every try is followed by a commit moving money between the tables
	// (on another goroutine, as a concurrent client).
	transfer := func() {
		done := make(chan error)
		go func() {
			tx, err := db.Begin(ctx)
			if err == nil {
				_, err = tx.Exec(ctx, "UPDATE x SET bal = bal - 1 WHERE id = 1")
			}
			if err == nil {
				_, err = tx.Exec(ctx, "UPDATE y SET bal = bal + 1 WHERE id = 2")
			}
			if err == nil {
				err = tx.Commit()
			}
			done <- err
		}()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	consistentReadTryHook = transfer
	defer func() { consistentReadTryHook = nil }()
	before := readsWithWritesExcluded.Load()
	for r := 0; r < 5; r++ {
		if got := queryOne(t, db, ctx, "SELECT SUM(x.bal) + SUM(y.bal) FROM x JOIN y ON y.id = x.id"); got != "40" {
			t.Fatalf("join total %s, want 40", got)
		}
	}
	if got := readsWithWritesExcluded.Load() - before; got != 0 {
		t.Fatalf("%d joins ran with writes excluded, want 0", got)
	}
}
