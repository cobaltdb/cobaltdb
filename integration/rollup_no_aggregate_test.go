package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestRollupWithoutAggregate pins WITH ROLLUP of a select list without an
// aggregate (SELECT g, g + 1 ... or ANY_VALUE(id)): the grand total level
// ran without GROUP BY and returned one row per table row instead of one.
func TestRollupWithoutAggregate(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ru (id INT PRIMARY KEY, g INT)")
	if got := rowsToStr(t, db, ctx, "SELECT g, COUNT(*) FROM ru GROUP BY g WITH ROLLUP"); got != "" {
		t.Errorf("ROLLUP over no rows = %q, want no rows", got)
	}
	mustExec(t, db, ctx, "INSERT INTO ru VALUES (1, 1), (2, 2), (3, 2)")
	for _, c := range []struct{ q, want string }{
		{"SELECT g, g + 1 FROM ru GROUP BY g WITH ROLLUP", "1|2;2|3;NULL|NULL"},
		{"SELECT 5 FROM ru GROUP BY g WITH ROLLUP", "5;5;5"},
		{"SELECT g, ANY_VALUE(id) IS NOT NULL, GROUPING(g) FROM ru GROUP BY g WITH ROLLUP", "1|true|0;2|true|0;NULL|true|1"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
