package integration

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestOrderedWalkFromRangeBound checks `WHERE col <op> v ORDER BY col
// [DESC] LIMIT n` on indexed text and DATETIME columns, which now walk
// the index from the bound (and serve ascending order over a nullable
// column when the WHERE compares it), against the values computed here:
// the walk started at the first entry and gave up half way, so such
// queries read and sorted the whole range (45 ms for 10 rows of 50,000).
func TestOrderedWalkFromRangeBound(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE w (id INT PRIMARY KEY, s VARCHAR(10), u VARCHAR(10), d DATETIME, k INT, KEY (s), UNIQUE KEY (u), KEY (d))")
	var ss, us, ds []string
	for i := 1; i <= 600; i++ {
		s := fmt.Sprintf("'x%d'", i%37)
		d := fmt.Sprintf("'2024-01-%02d 00:00:%02d'", 1+i%28, i%60)
		if i%11 == 0 {
			s, d = "NULL", "NULL"
		} else {
			ss = append(ss, strings.Trim(s, "'"))
			ds = append(ds, strings.Trim(d, "'"))
		}
		u := fmt.Sprintf("u%03d", i)
		us = append(us, u)
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO w VALUES (%d, %s, '%s', %s, %d)", i, s, u, d, i%5))
	}
	sort.Strings(ss)
	sort.Strings(us)
	sort.Strings(ds)
	pick := func(vals []string, keep func(string) bool, desc bool, n int) string {
		var out []string
		for _, v := range vals {
			if keep(v) {
				out = append(out, v)
			}
		}
		if desc {
			sort.Sort(sort.Reverse(sort.StringSlice(out)))
		}
		if len(out) > n {
			out = out[:n]
		}
		return strings.Join(out, ";")
	}
	cases := []struct {
		col   string
		vals  []string
		op    string
		bound string
		desc  bool
	}{
		{"s", ss, ">=", "x27", false}, {"s", ss, ">", "x27", false}, {"s", ss, "<=", "x27", true},
		{"s", ss, "<", "x27", true}, {"s", ss, ">=", "x3", false}, {"s", ss, "<", "x3", true},
		{"u", us, ">=", "u300", false}, {"u", us, ">", "u300", false}, {"u", us, "<=", "u300", true},
		{"u", us, "<", "u300", true},
		{"d", ds, ">=", "2024-01-27 00:00:00", false}, {"d", ds, ">", "2024-01-27 00:00:30", false},
		{"d", ds, "<=", "2024-01-02 00:00:00", true}, {"d", ds, "<", "2024-01-03", true},
	}
	for _, c := range cases {
		dir := ""
		if c.desc {
			dir = " DESC"
		}
		bound := c.bound
		keep := func(v string) bool {
			switch c.op {
			case ">=":
				return v >= bound
			case ">":
				return v > bound
			case "<=":
				return v <= bound
			}
			return v < bound
		}
		if c.col == "d" && len(bound) == 10 {
			b := bound + " 00:00:00"
			keep = func(v string) bool { return v < b }
		}
		for _, n := range []int{1, 7, 50} {
			q := fmt.Sprintf("SELECT %s FROM w WHERE %s %s '%s' ORDER BY %s%s LIMIT %d", c.col, c.col, c.op, c.bound, c.col, dir, n)
			runCases(t, db, ctx, []struct{ name, sql, want string }{{q, q, pick(c.vals, keep, c.desc, n)}})
		}
	}
	// Another condition rejecting rows, and OFFSET.
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"extra condition", "SELECT COUNT(*) FROM (SELECT id FROM w WHERE s >= 'x30' AND k = 3 ORDER BY s LIMIT 5) t", "5"},
		{"offset", "SELECT u FROM w WHERE u >= 'u590' ORDER BY u LIMIT 2 OFFSET 3", "u593;u594"},
	})
}
