package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// DECIMAL values are float64 inside the engine, so 0.1 + 0.2 = 0.3 was false,
// a reconciliation like WHERE price * qty = total missed rows, and SUM/AVG of
// 3,000 prices of 0.10 was 299.99999999999... MySQL computes DECIMAL
// arithmetic exactly; +, -, * and SUM/AVG now round to the decimals of their
// operands. Covers the scalar, fast-path, grouped, parallel, derived and
// window aggregate paths.
func TestDecimalArithmeticIsExact(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dm (id INT PRIMARY KEY, g INT, p DECIMAL(10,2), q INT, tot DECIMAL(10,2))")
	var sb strings.Builder
	sb.WriteString("INSERT INTO dm VALUES ")
	for i := 1; i <= 3000; i++ {
		if i > 1 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "(%d, %d, 0.10, 3, 0.30)", i, i%3)
	}
	mustExec(t, db, ctx, sb.String())
	mustExec(t, db, ctx, "UPDATE dm SET p = 19.99, tot = 59.97 WHERE id = 1")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT 0.1 + 0.2 = 0.3, 0.1 + 0.2, 1.1 * 1.1, 0.3 - 0.1, 3 * 1.10", "true|0.3|1.21|0.2|3.3"},
		{"SELECT COUNT(*) FROM dm WHERE p * q = tot", "3000"},
		{"SELECT COUNT(*) FROM dm WHERE p + p + p = tot", "3000"},
		{"SELECT SUM(p), AVG(p) FROM dm", "319.89|0.10663"},
		{"SELECT SUM(p) FROM dm WHERE id > 1", "299.9"},
		{"SELECT AVG(p) FROM dm WHERE id > 1", "0.1"},
		{"SELECT g, SUM(p), AVG(p) FROM dm WHERE id > 1 GROUP BY g ORDER BY g", "0|100|0.1;1|99.9|0.1;2|100|0.1"},
		{"SELECT SUM(p) FROM (SELECT p FROM dm WHERE id > 1) x", "299.9"},
		{"SELECT g FROM dm WHERE id > 1 GROUP BY g HAVING SUM(p) = 100 ORDER BY g", "0;2"},
		{"SELECT DISTINCT SUM(p) OVER (PARTITION BY g), AVG(p) OVER (PARTITION BY g) FROM dm WHERE g = 0", "100|0.1"},
		{"SELECT s FROM (SELECT id, SUM(p) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s FROM dm) w WHERE id = 3000", "0.3"},
		// Computed DOUBLEs (more than 15 decimals) are left alone.
		{"SELECT 1e0 / 3 + 0.1 = 0.43333333333333335", "true"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
