package engine

import "testing"

// A DOUBLE divided by (or dividing) an exact DECIMAL value (more than 15
// significant digits) is a DOUBLE, as MySQL computes it: 1e0 / d kept
// DECIMAL division's four fraction digits (-0.0002).
func TestDoubleDividedByExactDecimal(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE dd (f DOUBLE, a DECIMAL(32,12))",
		"INSERT INTO dd VALUES (2, -4686.815405198383)")
	for q, want := range map[string]string{
		"SELECT 1e0 / a FROM dd":                    "-0.00021336449455441528",
		"SELECT f / a, a / f FROM dd":               "-0.00042672898910883056,-2343.4077025991915",
		"SELECT a / 3 FROM dd":                      "-1562.271801732794333333",
		"SELECT SUM(64184132.90 - 1e0 / a) FROM dd": "6.418413290021336e+07",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
