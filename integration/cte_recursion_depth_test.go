package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCTEMaxRecursionDepthAndAndAnd pins MySQL 8.4's results: a recursive
// CTE stops after @@cte_max_recursion_depth iterations (1000 by default)
// with MySQL's message, and SET cte_max_recursion_depth raises it (it was
// a fixed limit, so a 2000-row series failed in every session); a
// recursive CTE may hold more than 100,000 rows; && is AND (a parse
// error).
func TestCTEMaxRecursionDepthAndAndAnd(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	series := "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 2000) SELECT COUNT(*) FROM c"
	if _, err := db.Query(ctx, series); err == nil || !strings.Contains(err.Error(), "Recursive query aborted after 1001 iterations") {
		t.Fatalf("default limit: err = %v", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT @@cte_max_recursion_depth"); got != "1000" {
		t.Errorf("default @@cte_max_recursion_depth = %s", got)
	}
	mustExec(t, db, ctx, "SET SESSION cte_max_recursion_depth = 5000")
	if got := rowsToStr(t, db, ctx, series); got != "2000" {
		t.Errorf("after SET: %s", got)
	}
	mustExec(t, db, ctx, "SET cte_max_recursion_depth = 200000")
	wide := "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 150000) SELECT COUNT(*), SUM(n) FROM c"
	if got := rowsToStr(t, db, ctx, wide); got != "150000|11250075000" {
		t.Errorf("150000-row series: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT 1 && 1, 1 && 0, NULL && 0"); got != "true|false|false" {
		t.Errorf("&&: %s", got)
	}
}
