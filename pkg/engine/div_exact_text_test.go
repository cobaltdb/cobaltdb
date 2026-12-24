package engine

import (
	"strings"
	"testing"
)

// DIV reads numbers written as text exactly, an integer literal past
// BIGINT is BIGINT UNSIGNED, and 1690 names the expression (MySQL 8.4).
func TestDivExactTextAndUnsignedLiterals(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT 1000000000000000001 DIV '7', '1000000000000000001' DIV 7, -9223372036854775807 DIV '-7', '12x' DIV 5, 7 DIV '2.5'"
	if got, want := queryRowsText(t, db, ctx, q), "142857142857142857,142857142857142857,1317624576693539401,2,2"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	for q, want := range map[string]string{
		"SELECT 9223372036854775808 DIV -1":   "BIGINT UNSIGNED value is out of range in '(9223372036854775808 DIV -(1))'",
		"SELECT 18446744073709551615 DIV -35": "BIGINT UNSIGNED value is out of range in '(18446744073709551615 DIV -(35))'",
		"SELECT 9223372036854775807 DIV 0.5":  "BIGINT value is out of range in '(9223372036854775807 DIV 0.5)'",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %s", q, err, want)
		}
	}
}
