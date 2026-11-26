package integration

import "testing"

// A derived table, CTE or view materializes an AVG or a division as a
// DECIMAL at its scale, as MySQL 8.4 does: SELECT a * 3 FROM (SELECT
// AVG(g) a ...) d reads a as 1.3333 and is 3.9999 (it computed on
// 1.3333333333333333 and gave 4.0000), and a = 1.3333 holds.
func TestDerivedAvgKeepsItsScale(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE av1 (k INT, g INT, d DECIMAL(6,2))")
	mustExec(t, db, ctx, "INSERT INTO av1 VALUES (1, 1, 1.00), (1, 1, 1.00), (1, 2, 2.50), (2, 5, 0.10)")
	mustExec(t, db, ctx, "CREATE VIEW avv AS SELECT k, AVG(g) a FROM av1 GROUP BY k")
	for _, c := range []struct{ sql, want string }{
		{"SELECT a * 3, CONCAT(a), a = 1.3333 FROM (SELECT AVG(g) a FROM av1 WHERE k = 1) d", "3.9999|1.3333|true"},
		{"WITH c AS (SELECT AVG(g) a, AVG(d) ad FROM av1 WHERE k = 1) SELECT a * 3, ad * 3 FROM c", "3.9999|4.5"},
		{"SELECT JSON_ARRAYAGG(a) FROM (SELECT AVG(g) a FROM av1 GROUP BY k) x", "[1.3333, 5.0000]"},
		{"SELECT k, a * 3 FROM avv ORDER BY k", "1|3.9999;2|15"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
