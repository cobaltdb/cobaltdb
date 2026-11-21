package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDoubleSumIsFloatArithmetic pins MySQL 8.4: SUM/AVG of a DOUBLE
// column (or a double expression) is float arithmetic - 0.1 + 0.2 is
// 0.30000000000000004 - on every path (grouped, ungrouped fast path,
// windows); DECIMAL columns keep exact decimal sums. The double sums were
// rounded to the values' decimals (0.3).
func TestDoubleSumIsFloatArithmetic(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE r (id INT PRIMARY KEY, x DOUBLE, d DECIMAL(5,2), g INT)")
	mustExec(t, db, ctx, "INSERT INTO r VALUES (1, 0.1, 0.10, 1), (2, 0.2, 0.20, 1), (3, 0.3, 0.30, 2)")
	for q, want := range map[string]string{
		"SELECT SUM(x), AVG(x) FROM r WHERE g = 1":            "0.30000000000000004|0.15000000000000002",
		"SELECT SUM(x) FROM r":                                "0.6000000000000001",
		"SELECT g, SUM(x) FROM r GROUP BY g ORDER BY g":       "1|0.30000000000000004;2|0.3",
		"SELECT SUM(x) OVER (ORDER BY id) FROM r ORDER BY id": "0.1;0.30000000000000004;0.6000000000000001",
		"SELECT SUM(d), AVG(d) FROM r WHERE g = 1":            "0.3|0.15",
		"SELECT SUM(x * 1e0) FROM r WHERE g = 1":              "0.30000000000000004",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
