package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// An aggregate inside CAST makes the query an aggregate query, as in MySQL:
// Leantime totals timesheets with CAST(SUM(hours) AS DECIMAL(10,2)) in a
// derived table it LEFT JOINs; the SUM was evaluated as a scalar function
// ("unknown function: SUM") and the join swallowed that error, reporting a
// bare "table not found". Grouped columns a window reads but the SELECT
// list leaves out are computed per group (the window saw NULLs and gave
// every row the partition total), and a window inside an expression of a
// grouped query is evaluated (it was NULL).
func TestCastOfAggregateAndGroupedWindows(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE tk (id INT PRIMARY KEY, p INT)",
		"CREATE TABLE ts (id INT PRIMARY KEY, t INT, h DOUBLE)",
		"INSERT INTO tk VALUES (1, 1), (2, 2), (3, 1)",
		"INSERT INTO ts VALUES (1, 1, 2.5), (2, 1, 1.25), (3, 2, 4)",
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT t, CAST(SUM(h) AS DECIMAL(10,2)), CAST(COUNT(*) AS CHAR) FROM ts GROUP BY t ORDER BY t", "1|3.75|2;2|4|1"},
		{"SELECT tk.id, a.total FROM tk LEFT JOIN (SELECT t, CAST(SUM(h) AS DECIMAL(10,2)) AS total FROM ts GROUP BY t) AS a ON tk.id = a.t GROUP BY tk.id, a.total ORDER BY tk.id", "1|3.75;2|4;3|NULL"},
		{"SELECT t FROM ts GROUP BY t ORDER BY CAST(SUM(h) * 10 AS SIGNED) DESC", "2;1"},
		{"SELECT t, h, SUM(h) OVER (ORDER BY id) FROM ts GROUP BY t, h, id ORDER BY id", "1|2.5|2.5;1|1.25|3.75;2|4|7.75"},
		{"SELECT t, SUM(h) OVER (ORDER BY id) + 0 FROM ts GROUP BY t, h, id ORDER BY id", "1|2.5;1|3.75;2|7.75"},
		{"SELECT id FROM tk WHERE EXISTS (SELECT 1 FROM ts WHERE CAST(ts.t AS CHAR) = CAST(tk.id AS CHAR)) ORDER BY id", "1;2"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
