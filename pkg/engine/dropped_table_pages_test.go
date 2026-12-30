package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A workload creating and dropping a staging table per request grew the
// data file by about 8 KiB a table until a restart: a DROP left the trees'
// pages to the next open, since statements and transactions that began
// before it may still read them. They are now freed once those have ended
// (catalog_dropped_tree_pages.go), so the file stops growing.
func TestDroppedTablesFreeTheirPages(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stage.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE TABLE src (id INT PRIMARY KEY, v VARCHAR(40))")
	var sb strings.Builder
	sb.WriteString("INSERT INTO src VALUES ")
	for i := 0; i < 300; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, 'value-%d')", i, i)
	}
	exec(sb.String())
	round := func(n int) {
		for i := 0; i < n; i++ {
			exec("CREATE TABLE stg (id INT PRIMARY KEY, v VARCHAR(40), KEY kv (v))")
			exec("INSERT INTO stg SELECT id, v FROM src")
			exec("DROP TABLE stg")
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	before := catalog.DroppedTreesReclaimed()
	round(20)
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	size := st.Size()
	round(100)
	st, _ = os.Stat(path)
	if grown := st.Size() - size; grown > 256<<10 {
		t.Fatalf("100 dropped staging tables grew the file by %d KiB", grown>>10)
	}
	if got := catalog.DroppedTreesReclaimed() - before; got < 120*2 {
		t.Fatalf("%d trees freed for 120 dropped tables with an index", got)
	}
	if q := db.catalog.DroppedTreesQueued(); q != 0 {
		t.Fatalf("%d dropped trees still queued with no statement running", q)
	}

	// DROP INDEX frees the index's tree too; a rolled-back DROP frees
	// nothing and keeps the table whole.
	exec("CREATE TABLE keep (id INT PRIMARY KEY, v VARCHAR(40), KEY kv (v))")
	exec("INSERT INTO keep SELECT id, v FROM src")
	before = catalog.DroppedTreesReclaimed()
	exec("DROP INDEX kv ON keep")
	if got := catalog.DroppedTreesReclaimed() - before; got != 1 {
		t.Fatalf("DROP INDEX freed %d trees", got)
	}
	// (The embedded API keeps DDL transactional; a MySQL session's DDL
	// commits its transaction first.)
	bg := context.Background()
	txExec := func(tx *Tx, q string) {
		t.Helper()
		if _, err := tx.Exec(bg, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	before = catalog.DroppedTreesReclaimed()
	tx, err := db.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	txExec(tx, "SAVEPOINT s")
	txExec(tx, "DROP TABLE src")
	txExec(tx, "ROLLBACK TO SAVEPOINT s")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if tx, err = db.Begin(bg); err != nil {
		t.Fatal(err)
	}
	txExec(tx, "DROP TABLE keep")
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := catalog.DroppedTreesReclaimed() - before; got != 0 {
		t.Fatalf("rolled-back drops freed %d trees", got)
	}
	for _, q := range []string{"SELECT COUNT(*), SUM(id) FROM src", "SELECT COUNT(*), SUM(id) FROM keep"} {
		var n, sum int64
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			if err := rows.Scan(&n, &sum); err != nil {
				t.Fatal(err)
			}
		}
		rows.Close()
		if n != 300 || sum != 299*300/2 {
			t.Fatalf("%s: %d rows summing to %d", q, n, sum)
		}
	}

	// A transaction's DROP frees its trees at COMMIT, not before.
	if tx, err = db.Begin(bg); err != nil {
		t.Fatal(err)
	}
	txExec(tx, "DROP TABLE keep")
	if got := catalog.DroppedTreesReclaimed() - before; got != 0 {
		t.Fatalf("an uncommitted DROP freed %d trees", got)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := catalog.DroppedTreesReclaimed() - before; got != 1 {
		t.Fatalf("a committed DROP of a table without indexes freed %d trees", got)
	}

	// A partitioned table's partition trees leave the catalog with it:
	// restored by a rollback, freed by a committed DROP.
	exec("CREATE TABLE pt (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN MAXVALUE)")
	exec("INSERT INTO pt SELECT id, id FROM src")
	if tx, err = db.Begin(bg); err != nil {
		t.Fatal(err)
	}
	txExec(tx, "DROP TABLE pt")
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var n, sum int64
	rows, err := db.Query(ctx, "SELECT COUNT(*), SUM(v) FROM pt WHERE id >= 100")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		if err := rows.Scan(&n, &sum); err != nil {
			t.Fatal(err)
		}
	}
	rows.Close()
	if n != 200 || sum != (100+299)*200/2 {
		t.Fatalf("pt after a rolled-back DROP: %d rows summing to %d", n, sum)
	}
	before = catalog.DroppedTreesReclaimed()
	exec("DROP TABLE pt")
	if got := catalog.DroppedTreesReclaimed() - before; got != 3 {
		t.Fatalf("DROP of a table with two partitions freed %d trees, want its own and both partitions'", got)
	}
	if names := db.catalog.TableTreeNamesWithPrefix("pt:"); len(names) != 0 {
		t.Fatalf("partition trees still in the catalog after DROP: %v", names)
	}
}

// A streamed SELECT reads the table's pages while it sends its rows; a
// DROP TABLE committed meanwhile must not free them before it ends, or
// the tables written next reuse the pages under the scan.
func TestDroppedTableKeepsPagesForRunningScan(t *testing.T) {
	db, ctx := streamTestDB(t)
	before := catalog.DroppedTreesReclaimed()
	f := &fakeStreamer{at: 2000}
	f.during = func() {
		done := make(chan error, 1)
		go func() {
			sctx := WithSession(context.Background(), NewSession())
			_, err := db.Exec(sctx, "DROP TABLE big")
			for i := 0; err == nil && i < 20; i++ {
				_, err = db.Exec(sctx, fmt.Sprintf("CREATE TABLE fill%d (id INT PRIMARY KEY, s VARCHAR(40))", i))
				if err == nil {
					_, err = db.Exec(sctx, fmt.Sprintf("INSERT INTO fill%d SELECT seq, CONCAT('fill', seq) FROM (WITH RECURSIVE r(seq) AS (SELECT 1 UNION ALL SELECT seq + 1 FROM r WHERE seq < 1000) SELECT seq FROM r) x", i))
				}
			}
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("DROP and refill during the scan: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("DROP TABLE waited for the streamed scan")
		}
		if got := catalog.DroppedTreesReclaimed() - before; got != 0 {
			t.Errorf("the dropped table's trees were freed under a running scan (%d)", got)
		}
		if db.catalog.DroppedTreesQueued() == 0 {
			t.Error("the dropped table's trees were not queued")
		}
	}
	rows, err := db.Query(WithRowStreamer(ctx, f), "SELECT id, v, s FROM big")
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if !rows.Streamed() || len(f.rows) != 10000 {
		t.Fatalf("streamed %v, %d rows", rows.Streamed(), len(f.rows))
	}
	for i, r := range f.rows {
		if want := fmt.Sprintf("[%d 1 s%d]", i, i); r != want {
			t.Fatalf("row %d: %s, want %s", i, r, want)
		}
	}
	if got := catalog.DroppedTreesReclaimed() - before; got != 1 {
		t.Fatalf("%d trees freed once the scan ended", got)
	}
}
