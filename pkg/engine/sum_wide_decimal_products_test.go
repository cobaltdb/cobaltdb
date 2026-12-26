package engine

import (
	"fmt"
	"testing"
)

// SUM of DECIMAL products with more decimals than a float64 carries is
// exact, as MySQL's: -0.00000771000256999743, not ...97431 (MySQL 8.4).
func TestSumWideDecimalProductsIsExact(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE sw (id INT PRIMARY KEY, g INT, d DECIMAL(65,30))")
	for i := 1; i <= 8; i++ {
		v := "0.000000000000333333"
		if i%2 == 0 {
			v = "0.000001"
		}
		execAll(t, db, ctx, fmt.Sprintf("INSERT INTO sw VALUES (%d, %d, %s)", i, i%2, v))
	}
	want := "-7.71000256999743e-06"
	for _, q := range []string{
		"SELECT SUM(d * (1.0725 - 3)) FROM sw",
		"SELECT SUM(d * (1.0725 - 3)) FROM sw GROUP BY 'x'",
		"SELECT SUM(d * (1.0725 - 3)) OVER () FROM sw LIMIT 1",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %s, want %s", q, got, want)
		}
	}
}
