package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestWindowOverAggregates pins window functions reading aggregates, with
// MySQL 8.4's results. An aggregate of an expression (SUM(c / d)) or an
// expression over an aggregate (SUM(c) / 2) inside a window over grouped
// rows read NULL, and a query whose only aggregate is inside a window
// (RANK() OVER (ORDER BY AVG(a))) returned a row per table row instead
// of the one group.
func TestWindowOverAggregates(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (a INT, b INT, c INT, d INT)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1,1,1,1), (2,2,2,1), (3,3,3,1)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"agg of expr", "SELECT a, LAST_VALUE(SUM(c * d)) OVER (ORDER BY a) FROM t GROUP BY a, b ORDER BY a", "1|1;2|2;3|3"},
		{"expr of agg", "SELECT a, FIRST_VALUE(SUM(c) * 2) OVER (ORDER BY a) FROM t GROUP BY a ORDER BY a", "1|2;2|2;3|2"},
		{"rank of avg", "SELECT RANK() OVER (ORDER BY AVG(a)) FROM t", "1"},
		{"sum of max", "SELECT SUM(MAX(a)) OVER () FROM t", "3"},
	})
}

// TestWindowInExpressionWithoutFrom pins a window function inside an
// expression of a SELECT without FROM (MySQL's one-row DUAL); it was
// evaluated as a scalar and read NULL.
func TestWindowInExpressionWithoutFrom(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	runCases(t, db, context.Background(), []struct{ name, sql, want string }{
		{"concat", "SELECT CONCAT(ROW_NUMBER() OVER (), 1)", "11"},
		{"arith", "SELECT 1 + 1, ROW_NUMBER() OVER () * 10", "2|10"},
		{"addtime", "SELECT ADDTIME(FIRST_VALUE(TIME '18:00:00') OVER (ORDER BY NULL), '01:00:00')", "19:00:00"},
	})
}
