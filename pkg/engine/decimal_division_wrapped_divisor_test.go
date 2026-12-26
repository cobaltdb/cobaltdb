package engine

import "testing"

// A DECIMAL divisor wrapped in ABS, IFNULL, COALESCE, GREATEST, IF, CASE
// or a scalar subquery divides with the value it passes on, as MySQL's
// do_div_mod reads it (1/ABS(1/3) divides by 0.333333333, not by the
// shown 0.3333: 3.000000003000000003, it was 3.0003).
func TestDecimalDivisionByWrappedQuotient(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CAST(1/ABS(1/3) AS DECIMAL(40,30)), CAST(1/IFNULL(1/3, 0) AS DECIMAL(40,30)), " +
		"CAST(1/GREATEST(1/3, 0) AS DECIMAL(40,30)), CAST(1/IF(1, 1/3, 0) AS DECIMAL(40,30)), " +
		"CAST(1/CASE WHEN 1 THEN 1/3 END AS DECIMAL(40,30)), CAST(1/(SELECT 1/3) AS DECIMAL(40,30))"
	want := "3.000000003000000003,3.000000003000000003,3.000000003000000003," +
		"3.000000003000000003,3.000000003000000003,3.000000003000000003"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Errorf("got %s", got)
	}
}
