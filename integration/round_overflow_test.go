package integration

import (
	"strings"
	"testing"
)

// ROUND of a BIGINT with negative digits whose result does not fit a
// BIGINT is 1690, as in MySQL 8.4 (it came back as a DOUBLE,
// 9.223372036854776e18); results that fit stay exact integers.
func TestRoundIntegerOverflow(t *testing.T) {
	db, ctx := p2db(t)
	for _, q := range []string{
		"SELECT ROUND(9223372036854775806, -1)", "SELECT ROUND(-9223372036854775808, -1)",
		"SELECT ROUND(9223372036854775807, -19)", "SELECT ROUND(-5555555555555555555, -19)",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "BIGINT value is out of range") {
			t.Errorf("%s: err = %v, want BIGINT out of range", q, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT ROUND(9223372036854775807, -2), ROUND(4555555555555555555, -19), "+
		"ROUND(9223372036854775807, -20), ROUND(15, -1), ROUND(-15, -1)"),
		"9223372036854775800|0|0|20|-20"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
