package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestScalarSubqueryOneColumn pins MySQL's 1241 for a scalar subquery
// selecting more than one column: CobaltDB returned the first column and
// ignored the rest. Row comparisons, IN and EXISTS over several columns
// keep working.
func TestScalarSubqueryOneColumn(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE s (id INT PRIMARY KEY, v INT)")
	mustExec(t, db, ctx, "INSERT INTO s VALUES (1, 10), (2, 20)")
	for _, q := range []string{
		"SELECT (SELECT id, v FROM s WHERE id = 1)",
		"SELECT id FROM s WHERE v = (SELECT id, v FROM s WHERE id = 1)",
		"SELECT (SELECT * FROM s WHERE id = 1)",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			_ = rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "Operand should contain 1 column(s)") {
			t.Errorf("%s: err = %v, want 1241", q, err)
		}
	}
	cases := []struct{ q, want string }{
		{"SELECT (SELECT v FROM s WHERE id = 2)", "20"},
		{"SELECT id FROM s WHERE (id, v) IN (SELECT id, v FROM s WHERE v = 20)", "2"},
		{"SELECT id FROM s WHERE EXISTS (SELECT id, v FROM s WHERE v = 10) ORDER BY id", "1;2"},
		{"SELECT x FROM (SELECT id AS x, v FROM s) d WHERE x = 1", "1"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
