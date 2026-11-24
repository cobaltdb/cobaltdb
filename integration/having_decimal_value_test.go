package integration

import "testing"

// A DECIMAL value past float64's digits substituted into HAVING (an
// aggregate or an alias) keeps its value: valueToLiteral turned a
// query.Decimal into the number 0, so HAVING SUM(d) > 100 dropped the
// group.
func TestHavingKeepsDecimalValues(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE bz (g INT, d DECIMAL(30,2))")
	mustExec(t, db, ctx, "INSERT INTO bz VALUES (1, 1234567890123456789.25), (1, 1), (2, 5)")
	for _, q := range []string{
		"SELECT g, SUM(d) s FROM bz GROUP BY g HAVING s > 100",
		"SELECT g, SUM(d) s FROM bz GROUP BY g HAVING SUM(d) > 100",
	} {
		if got := rowsToStr(t, db, ctx, q); got != "1|1234567890123456790.25" {
			t.Errorf("%s = %q, want 1|1234567890123456790.25", q, got)
		}
	}
}
