package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A single-table scan with window functions keeps, for each row, only the
// columns the statement names (joinReadColumns), detached, and reuses its
// decode buffers. Every shape gives the rows it gives with every column
// kept: window arguments, PARTITION BY and ORDER BY expressions over
// columns the select list leaves out, named windows, subqueries reading
// the row, stars.
func TestWindowRowsKeepReadColumns(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "w.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec("CREATE TABLE w (id INT PRIMARY KEY, g INT, s VARCHAR(20), d DECIMAL(10, 2), pad VARCHAR(50))")
	exec("CREATE TABLE u (id INT PRIMARY KEY, g INT)")
	var sb strings.Builder
	sb.WriteString("INSERT INTO w VALUES ")
	for i := 0; i < 3000; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		s := fmt.Sprintf("'s%d'", i%17)
		if i%23 == 0 {
			s = "NULL"
		}
		fmt.Fprintf(&sb, "(%d, %d, %s, %d.%02d, 'pad%d')", i, i%7, s, i%50, i%100, i)
	}
	exec(sb.String())
	exec("INSERT INTO u VALUES (1, 1), (2, 3), (3, 5)")
	queries := []string{
		"SELECT id, ROW_NUMBER() OVER (ORDER BY s, id) FROM w",
		"SELECT id, RANK() OVER (PARTITION BY g ORDER BY d DESC) FROM w WHERE id % 3 = 0",
		"SELECT id, LAG(s, 2) OVER (ORDER BY id), LEAD(pad) OVER (ORDER BY id) FROM w",
		"SELECT id, SUM(d) OVER (PARTITION BY g % 3 ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM w",
		"SELECT g, FIRST_VALUE(UPPER(s)) OVER win, COUNT(*) OVER win FROM w WINDOW win AS (PARTITION BY g ORDER BY id)",
		"SELECT id, ROW_NUMBER() OVER (ORDER BY d), (SELECT COUNT(*) FROM u WHERE u.g = w.g) FROM w ORDER BY id LIMIT 50",
		"SELECT *, DENSE_RANK() OVER (ORDER BY g) FROM w WHERE id < 100",
		"SELECT w.id, NTILE(4) OVER (ORDER BY w.pad) FROM w WHERE w.s IS NOT NULL",
		"SELECT id, AVG(d) OVER () FROM w WHERE g = 2",
		"SELECT id, PERCENT_RANK() OVER (ORDER BY LENGTH(pad), id) FROM w ORDER BY 2 DESC, id LIMIT 30",
	}
	run := func() []string {
		var out []string
		for _, q := range queries {
			out = append(out, strings.Join(materialized(t, db, ctx, q), ";"))
		}
		return out
	}
	pruned := run()
	restore := catalog.SetJoinColumnPruning(false)
	whole := run()
	restore()
	for i := range queries {
		if pruned[i] != whole[i] {
			t.Errorf("%s: rows differ with every column kept", queries[i])
		}
		if pruned[i] == "" {
			t.Errorf("%s: no rows", queries[i])
		}
	}
}
