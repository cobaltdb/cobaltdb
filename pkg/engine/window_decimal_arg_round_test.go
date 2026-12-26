package engine

import "testing"

// A window SUM/AVG of a DECIMAL expression adds each value at the
// expression's scale, as MySQL keeps the running sum in a field of that
// type: 0.1 / b (scale 5) adds 0.1 / 949.9 as 0.00011.
func TestWindowDecimalArgumentRoundedToScale(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE dz (id INT PRIMARY KEY, g INT, b DECIMAL(20,6))",
		"INSERT INTO dz VALUES (1, 1, 949.9), (2, 1, 33.505244), (3, 2, 3), (4, 2, 7)")
	for q, want := range map[string]string{
		"SELECT AVG(0.1 / b) OVER () FROM dz ORDER BY id LIMIT 1":               "0.0126775",
		"SELECT SUM(0.1 / b) OVER (ORDER BY id) FROM dz ORDER BY id":            "0.00011 0.00309 0.03642 0.05071",
		"SELECT AVG(0.1 / b) OVER (PARTITION BY g) FROM dz ORDER BY id LIMIT 1": "0.001545",
		"SELECT AVG(0.1 / b) FROM dz":                                           "0.012677232320719759",
		// A constant argument is not stored in MySQL's window table, so
		// its whole quotient is added.
		"SELECT SUM(CAST(0.333333333333 AS DECIMAL(30,12)) / 12345678.123456789) OVER () FROM dz LIMIT 1": "0.000000108000007775892569692", // MySQL sends 0.0000001080000078 at scale 16
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
