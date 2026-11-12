package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestParallelGroupByMatchesSequential checks that GROUP BY over more rows
// than the parallel threshold (rows decoded once, in the workers) returns
// what the sequential path returns, deleted rows and WHERE included.
func TestParallelGroupByMatchesSequential(t *testing.T) {
	run := func(workers int) []string {
		opts := engine.DefaultOptions()
		opts.InMemory = true
		opts.ParallelQuery.Workers = workers
		opts.ParallelQuery.Threshold = 500
		db, err := engine.Open(":memory:", opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE g (id INT PRIMARY KEY, k VARCHAR(5), v INT)")
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 3000; i++ {
			if _, err := tx.Exec(ctx, "INSERT INTO g VALUES (?, ?, ?)", i, fmt.Sprintf("k%d", i%7), i%11); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		mustExec(t, db, ctx, "DELETE FROM g WHERE id % 5 = 0")
		var out []string
		for _, q := range []string{
			"SELECT k, COUNT(*), SUM(v) FROM g GROUP BY k ORDER BY k",
			"SELECT k, COUNT(*) FROM g WHERE v > 3 GROUP BY k HAVING COUNT(*) > 10 ORDER BY 2 DESC, k",
			"SELECT v % 3, MAX(id), MIN(k) FROM g GROUP BY v % 3 ORDER BY 1",
		} {
			out = append(out, rowsToStr(t, db, ctx, q))
		}
		return out
	}
	seq, par := run(0), run(4)
	for i := range seq {
		if seq[i] != par[i] {
			t.Errorf("query %d: parallel %s, sequential %s", i, par[i], seq[i])
		}
	}
}
