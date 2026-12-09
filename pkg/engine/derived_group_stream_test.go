package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestDerivedGroupedRowsStream compares outer queries over grouped derived
// tables, whose streamed groups pass their rows to the outer query a batch
// at a time (catalog_group_emit.go), with the held derived result: held
// groups, groups spilled to runs and put back in first-appearance or key
// order by an external sort (spilled too), HAVING inside, the empty-input
// row, and shapes whose grouped rows are still returned whole.
func TestDerivedGroupedRowsStream(t *testing.T) {
	path := filepath.Join(t.TempDir(), "g.db")
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	if _, err := db.Exec(ctx, `CREATE TABLE g (id INT PRIMARY KEY, a INT, b VARCHAR(10) COLLATE utf8mb4_general_ci,
		x DECIMAL(8,2), f DOUBLE, KEY ka (a))`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20000; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO g VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			a := fmt.Sprint((j * 7919) % 2999)
			if j%101 == 0 {
				a = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %s, '%s%d', %d.%02d, %d.1e0)", j, a, []string{"Ab", "aB", "ab"}[j%3], j%70, j%500, j%100, j%50)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	// emitted: the grouped rows reach the outer query through the sink
	// (at least two batches).
	queries := []struct {
		q       string
		emitted bool
	}{
		{"SELECT COUNT(*) FROM (SELECT id % 9000 AS q, COUNT(*) AS c FROM g GROUP BY q) t", true},
		{"SELECT * FROM (SELECT id % 9000 AS q, COUNT(*), SUM(x), MIN(b) FROM g GROUP BY q) t", true},
		{"SELECT SUM(fs), MAX(q) FROM (SELECT id % 9000 AS q, SUM(id) * 1.1e0 AS fs FROM g GROUP BY q) t", true},
		{"SELECT SUM(s), COUNT(*) FROM (SELECT id % 7000 AS q, SUM(f) AS s FROM g GROUP BY q) t", true},
		{"SELECT * FROM (SELECT a, COUNT(*) AS c, MIN(b), SUM(x) FROM g GROUP BY a) t", true},
		{"SELECT * FROM (SELECT id DIV 2 AS q, b, COUNT(*) FROM g GROUP BY q) t WHERE b <> 'ab3' LIMIT 3000 OFFSET 10", true},
		{"SELECT * FROM (SELECT b, COUNT(*), MAX(a) FROM g GROUP BY b) t", false},
		{"SELECT q, c FROM (SELECT id % 5000 AS q, COUNT(*) AS c, MAX(id) AS m FROM g WHERE b <> 'x' GROUP BY q HAVING m % 3 = 0) t", true},
		{"SELECT COUNT(*), MAX(c) FROM (SELECT COUNT(*) AS c FROM g WHERE id < 0) t", false},
		{"SELECT * FROM (SELECT a, COUNT(*) FROM g WHERE id < 0 GROUP BY a) t", false},
		// returned whole: ORDER BY/LIMIT, DISTINCT, a hidden HAVING aggregate
		{"SELECT q, c FROM (SELECT id % 5000 AS q, COUNT(*) AS c FROM g GROUP BY q HAVING SUM(id) % 3 = 0) t", false},
		{"SELECT * FROM (SELECT id % 9000 AS q, COUNT(*) AS c FROM g GROUP BY q ORDER BY c DESC, q LIMIT 4000) t", false},
		{"SELECT COUNT(*) FROM (SELECT DISTINCT a % 9, COUNT(*) FROM g GROUP BY a) t", false},
		// joins
		{"SELECT COUNT(*), SUM(c) FROM (SELECT p.id % 9000 AS q, COUNT(*) AS c FROM g p JOIN g r ON r.id = p.id GROUP BY q) t", true},
		{"SELECT * FROM (SELECT p.a, COUNT(*), MIN(r.b), SUM(r.x), SUM(r.f) FROM g p LEFT JOIN g r ON r.id = p.id + 1 GROUP BY p.a) t", true},
		{"SELECT q, c FROM (SELECT p.id % 5000 AS q, COUNT(*) AS c, MAX(r.id) AS m FROM g p JOIN g r ON r.id = p.id GROUP BY q HAVING m % 3 = 0) t", true},
		{"SELECT * FROM (SELECT p.a, COUNT(DISTINCT r.b), MAX(r.a) FROM g p JOIN g r ON r.id = p.id GROUP BY p.a) t", true},
		{"SELECT * FROM (SELECT p.id % 3000 AS q, COUNT(DISTINCT r.a) FROM g p JOIN g r ON r.id = p.id GROUP BY q) t", false},
		{"SELECT COUNT(*), MAX(c) FROM (SELECT COUNT(*) AS c FROM g p JOIN g r ON r.id = p.id WHERE p.id < 0) t", false},
		{"SELECT COUNT(*), MAX(c) FROM (SELECT COUNT(*) AS c FROM g p JOIN g r ON r.id = p.id WHERE p.id < 0 HAVING c > 0) t", false},
		{"SELECT * FROM (SELECT p.a, COUNT(*) FROM g p JOIN g r ON r.id = p.id WHERE p.id < 0 GROUP BY p.a) t", false},
		{"SELECT * FROM (SELECT p.id % 9000 AS q, COUNT(*) AS c FROM g p JOIN g r ON r.id = p.id GROUP BY q ORDER BY c DESC, q LIMIT 4000) t", false},
	}
	show := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var sb strings.Builder
		for _, r := range rows.rows {
			for _, v := range r {
				// Scanned text is a StringBox or a string, by path.
				fmt.Fprintf(&sb, "%s:%v,", strings.Replace(fmt.Sprintf("%T", v), "catalog.StringBox", "string", 1), v)
			}
			sb.WriteString(";")
		}
		return sb.String()
	}
	want := map[string]string{}
	restore := catalog.SetDerivedStreaming(false)
	for _, c := range queries {
		want[c.q] = show(c.q)
	}
	restore()
	for _, b := range []struct{ group, sort int64 }{{32 << 20, 32 << 20}, {1, 32 << 20}, {1, 1}} {
		restoreGroup := catalog.SetGroupSpillBytes(b.group)
		restoreSort := catalog.SetSortSpillBytes(b.sort)
		groupRuns, sortRuns := catalog.GroupSpillRunCount(), catalog.SortRunCount()
		for _, c := range queries {
			before := catalog.DerivedStreamedBatches()
			if got := show(c.q); got != want[c.q] {
				t.Errorf("budgets %v: %s: rows differ from the held result\n got %.300s\nwant %.300s", b, c.q, got, want[c.q])
			}
			if n := catalog.DerivedStreamedBatches() - before; c.emitted && n < 2 {
				t.Errorf("budgets %v: %s: %d derived batches", b, c.q, n)
			}
		}
		if b.group == 1 && catalog.GroupSpillRunCount() == groupRuns {
			t.Errorf("budgets %v: no group runs written", b)
		}
		if b.sort == 1 && catalog.SortRunCount() == sortRuns {
			t.Errorf("budgets %v: no placement runs written", b)
		}
		restoreSort()
		restoreGroup()
	}
	if left, _ := filepath.Glob(path + ".spill-*"); len(left) > 0 {
		t.Errorf("scratch files left: %v", left)
	}
}
