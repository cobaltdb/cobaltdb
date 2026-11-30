package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A streamed ORDER BY sorts its rows on the way to the client, writing
// sorted runs to a scratch file past the sort's memory budget and merging
// them (catalog_order_spill.go). Whatever the budget (all in memory, a few
// runs, a run per row with merges of merged runs), every shape gives the
// rows the materialized query gives, in the same order: NULLs, DESC,
// case-insensitive, ENUM, DECIMAL, DOUBLE, JSON and binary keys, hidden
// and expression keys, ties in scan order (reversed for a backward index
// scan), OFFSET and LIMIT; and the scratch file goes with the statement.
func TestStreamedOrderBySortsExternally(t *testing.T) {
	path := filepath.Join(t.TempDir(), "o.db")
	db, err := Open(path, DefaultOptions())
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
	exec(`CREATE TABLE o (id INT PRIMARY KEY, v INT, s VARCHAR(20) COLLATE utf8mb4_general_ci,
		e ENUM('b', 'a', 'c'), d DECIMAL(30, 2), f DOUBLE, j JSON, b VARBINARY(8), KEY kv (v))`)
	const n = 6000
	for i := 0; i < n; i += 500 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO o VALUES ")
		for k := i; k < i+500; k++ {
			if k > i {
				sb.WriteString(",")
			}
			v := fmt.Sprint(k % 37)
			if k%11 == 0 {
				v = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %s, '%s', '%s', %d123456789012345.%02d, %d.5e0, '{\"a\": %d}', x'%02x')",
				k, v, []string{"abc", "ABC", "Abd", "x", "é"}[k%5], []string{"a", "b", "c"}[k%3],
				k%13, k%100, k%7-3, k%5, k%256)
		}
		exec(sb.String())
	}
	queries := []string{
		"SELECT * FROM o ORDER BY v",
		"SELECT id, v, s FROM o ORDER BY v DESC, s",
		"SELECT id, s FROM o ORDER BY s",
		"SELECT id FROM o ORDER BY s DESC", // hidden key column
		"SELECT id, e FROM o ORDER BY e, id DESC",
		"SELECT id, d FROM o ORDER BY d DESC",
		"SELECT id, f FROM o ORDER BY f",
		"SELECT id, j FROM o ORDER BY j->'$.a'",
		"SELECT id, b FROM o ORDER BY b",
		"SELECT id, v + 1 AS w FROM o ORDER BY w DESC",
		"SELECT id FROM o ORDER BY v * 2, LOWER(s)",
		"SELECT id, v FROM o WHERE id % 3 = 0 ORDER BY v",
		"SELECT id, v FROM o ORDER BY v LIMIT 70000 OFFSET 3",
		"SELECT id, v FROM o ORDER BY v DESC LIMIT 100000", // backward index ties
		"SELECT id, v FROM o ORDER BY v LIMIT 5000 OFFSET 900",
		"SELECT id, v FROM o ORDER BY v NULLS LAST",
	}
	want := map[string]string{}
	large := map[string]bool{}
	for _, q := range queries {
		rows := materialized(t, db, ctx, q)
		want[q] = strings.Join(rows, ";")
		// A page of up to 65,536 rows stays with top-N (not streamed).
		large[q] = len(rows) > streamFirstRows && !strings.Contains(q, "LIMIT 5000")
	}
	for _, budget := range []int64{32 << 20, 64 << 10, 1} {
		restore := catalog.SetSortSpillBytes(budget)
		before := catalog.SortRunCount()
		for _, q := range queries {
			f := &fakeStreamer{}
			rows, got := streamed(t, db, ctx, q, f)
			if rows.Streamed() != large[q] {
				t.Errorf("budget %d: %s: streamed %v", budget, q, rows.Streamed())
			}
			if g := strings.Join(got, ";"); g != want[q] {
				t.Errorf("budget %d: %s: %d rows differ from the materialized ones (streamed %v)", budget, q, len(got), rows.Streamed())
			}
		}
		runs := catalog.SortRunCount() - before
		if budget == 32<<20 && runs != 0 {
			t.Errorf("budget %d: %d runs written", budget, runs)
		}
		if budget < 32<<20 && runs == 0 {
			t.Errorf("budget %d: no run written", budget)
		}
		restore()
		if m, _ := filepath.Glob(path + ".spill-*"); len(m) != 0 {
			t.Fatalf("budget %d: scratch files left: %v", budget, m)
		}
	}
}
