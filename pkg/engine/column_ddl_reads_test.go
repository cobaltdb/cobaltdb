package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// Column DDL and ADD/DROP PRIMARY KEY rewrite their table's rows (and
// its indexes, for the primary key) under the shared catalog lock
// (catalog_column_ddl_phase.go), so statements on other tables go on while
// it runs. Reads of the table itself must still see it whole: they wait at
// the table's applyGuard (DB.consistentRead) or, holding the catalog lock
// when the DDL begins, finish before any row is rewritten. Every read here
// must succeed and see the rows with the columns its statement names.
func TestColumnDDLKeepsReadsOfTableWhole(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "c.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	must := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	const n = 5000
	must("CREATE TABLE t (id INT PRIMARY KEY, a INT, b VARCHAR(10))")
	must("CREATE TABLE u (id INT PRIMARY KEY, t_id INT)")
	must("CREATE INDEX ta ON t (a)")
	for i := 0; i < n; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO t VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, 1, 'v')", j)
		}
		must(sb.String())
	}
	for i := 0; i < 100; i++ {
		must(fmt.Sprintf("INSERT INTO u VALUES (%d, %d)", i, i*7))
	}

	reads := []struct{ sql, want string }{
		{"SELECT COUNT(*), SUM(a) FROM t", fmt.Sprintf("[[%d %d]]", n, n)},
		{"SELECT a, b FROM t WHERE id = 77", "[[1 v]]"},
		{"SELECT COUNT(*) FROM t JOIN u ON u.t_id = t.id WHERE t.a = 1", "[[100]]"},
		{"SELECT COUNT(*) FROM t WHERE id IN (SELECT t_id FROM u) AND b = 'v'", "[[100]]"},
	}
	var stop atomic.Bool
	var done atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rctx := WithSession(context.Background(), NewSession())
			for i := w; !stop.Load(); i++ {
				r := reads[i%len(reads)]
				rows, err := db.Query(rctx, r.sql)
				if err != nil {
					t.Errorf("%s: %v", r.sql, err)
					stop.Store(true)
					return
				}
				got := fmt.Sprint(rows.rows)
				rows.Close()
				if got != r.want {
					t.Errorf("%s = %s, want %s", r.sql, got, r.want)
					stop.Store(true)
					return
				}
				done.Add(1)
			}
		}(w)
	}
	for round := 0; round < 3 && !stop.Load(); round++ {
		for _, q := range []string{
			"ALTER TABLE t ADD COLUMN d INT DEFAULT 3",
			"ALTER TABLE t MODIFY COLUMN a BIGINT",
			"ALTER TABLE t MODIFY COLUMN d INT FIRST",
			"ALTER TABLE t MODIFY COLUMN a INT",
			"ALTER TABLE t DROP COLUMN d",
			"ALTER TABLE t DROP PRIMARY KEY",
			"ALTER TABLE t ADD PRIMARY KEY (id)",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (id, a)",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (id)",
		} {
			must(q)
		}
	}
	stop.Store(true)
	wg.Wait()
	if done.Load() == 0 {
		t.Fatal("no read ran")
	}
	rows, err := db.Query(ctx, "CHECK TABLE t")
	if err != nil {
		t.Fatal(err)
	}
	got := fmt.Sprint(rows.rows)
	rows.Close()
	if !strings.Contains(got, "OK") {
		t.Fatalf("CHECK TABLE t = %s", got)
	}
}
