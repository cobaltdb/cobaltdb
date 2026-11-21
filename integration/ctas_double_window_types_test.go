package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCTASDoubleBranchAndWindowSumTypes pins MySQL 8.4's types: a
// COALESCE with a DOUBLE argument is a DOUBLE (it was DECIMAL(65,2)), and
// SUM(d) OVER () of a DECIMAL(6,2) is DECIMAL(28,2) like SUM(d) (it was
// DECIMAL(65,2)).
func TestCTASDoubleBranchAndWindowSumTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE s (id INT PRIMARY KEY, x DOUBLE, d DECIMAL(6,2))")
	mustExec(t, db, ctx, "INSERT INTO s VALUES (1, 1.5, 2.25)")
	mustExec(t, db, ctx, "CREATE TABLE c1 AS SELECT COALESCE(x, d) AS cx, SUM(d) OVER () AS w FROM s")
	ddl := rowsToStr(t, db, ctx, "SHOW CREATE TABLE c1")
	for _, want := range []string{"`cx` double", "`w` decimal(28,2)"} {
		if !strings.Contains(ddl, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, ddl)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT cx FROM c1"), "1.5"; got != want {
		t.Errorf("cx = %q, want %q", got, want)
	}
}
