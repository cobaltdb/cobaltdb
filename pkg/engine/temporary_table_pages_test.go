package engine

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A session creating and dropping a temporary table per request grew the
// data file (and the buffer pool) by about 16 KiB per table until a
// restart: DROP left the trees' pages to the next open. Their pages are
// now freed at DROP, so the file stops growing once the free pages are
// reused. A temporary table's DDL no longer persists the schema either
// (a full flush and WAL truncation per statement).
func TestDroppedTemporaryTablesFreeTheirPages(t *testing.T) {
	// A database without a WAL runs DROP outside a transaction, where
	// reading the undo log took c.mu again and froze the session.
	t.Run("memory", func(t *testing.T) {
		ctx := WithSession(context.Background(), NewSession())
		db, err := Open(":memory:", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		before := catalog.TemporaryTreesDiscarded()
		for i := 0; i < 20; i++ {
			for _, q := range []string{
				"CREATE TEMPORARY TABLE m (id INT PRIMARY KEY, KEY k (id))",
				"INSERT INTO m VALUES (1), (2)",
				"DROP TEMPORARY TABLE m",
			} {
				if _, err := db.Exec(ctx, q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
		}
		if got := catalog.TemporaryTreesDiscarded() - before; got < 40 {
			t.Fatalf("%d trees freed for 20 temporary tables", got)
		}
	})
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "tmp.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sctx := WithSession(ctx, NewSession())
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(sctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE TABLE keep (id INT PRIMARY KEY, v VARCHAR(20))")
	exec("INSERT INTO keep VALUES (1, 'a'), (2, 'b')")
	round := func(n int) {
		for i := 0; i < n; i++ {
			exec("CREATE TEMPORARY TABLE rpt (id INT PRIMARY KEY, v VARCHAR(50), KEY kv (v))")
			exec("INSERT INTO rpt VALUES (1, 'a'), (2, 'b'), (3, 'c')")
			exec("INSERT INTO keep SELECT id + 100, v FROM rpt WHERE id = 1 ON DUPLICATE KEY UPDATE v = VALUES(v)")
			exec("DROP TEMPORARY TABLE rpt")
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	before := catalog.TemporaryTreesDiscarded()
	round(50)
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	size := st.Size()
	round(300)
	st, _ = os.Stat(path)
	if grown := st.Size() - size; grown > 256<<10 {
		t.Fatalf("300 temporary tables grew the file by %d KiB", grown>>10)
	}
	if got := catalog.TemporaryTreesDiscarded() - before; got < 350*2 {
		t.Fatalf("%d trees freed for 350 dropped temporary tables with an index", got)
	}

	// A temporary table written in a transaction and dropped before its
	// COMMIT keeps its trees (the COMMIT applies the buffered rows to
	// them); the other table's rows commit intact.
	exec("CREATE TEMPORARY TABLE tx (id INT PRIMARY KEY)")
	exec("BEGIN")
	exec("INSERT INTO tx VALUES (1), (2)")
	exec("INSERT INTO keep VALUES (3, 'c')")
	exec("DROP TEMPORARY TABLE tx")
	exec("CREATE TEMPORARY TABLE tx2 (id INT PRIMARY KEY)")
	exec("INSERT INTO tx2 VALUES (7)")
	exec("COMMIT")
	rows, err := db.Query(sctx, "SELECT COUNT(*), SUM(id) FROM keep")
	if err != nil {
		t.Fatal(err)
	}
	var n, sum int64
	for rows.Next() {
		if err := rows.Scan(&n, &sum); err != nil {
			t.Fatal(err)
		}
	}
	rows.Close()
	if n != 4 || sum != 1+2+3+101 {
		t.Fatalf("keep: %d rows summing to %d", n, sum)
	}
	rows, err = db.Query(sctx, "CHECK TABLE keep")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var tbl, op, typ, msg string
		if err := rows.Scan(&tbl, &op, &typ, &msg); err != nil {
			t.Fatal(err)
		}
		if msg != "OK" {
			t.Fatalf("CHECK TABLE keep: %s %s", typ, msg)
		}
	}
	rows.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rows, err = db2.Query(ctx, "SELECT COUNT(*) FROM keep")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		_ = rows.Scan(&n)
	}
	rows.Close()
	if n != 4 {
		t.Fatalf("keep after reopen: %d rows", n)
	}
}
