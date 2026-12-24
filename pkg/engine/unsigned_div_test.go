package engine

import (
	"strings"
	"testing"
)

// A DIV with an unsigned operand and a negative quotient is 1690, as in
// MySQL 8.4; a zero quotient, or signed operands, are not.
func TestUnsignedDivOutOfRange(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT CAST(1 AS UNSIGNED) DIV -1":                    "(cast(1 as unsigned) DIV -(1))",
		"SELECT 0x41 DIV -1":                                   "(0x41 DIV -(1))",
		"SELECT CAST(18446744073709551615 AS UNSIGNED) DIV -1": "DIV -(1))",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want 1690 %q", q, err, want)
		}
	}
	q := "SELECT 5 DIV CAST(1 AS UNSIGNED), CAST(1 AS UNSIGNED) DIV -2, -5 DIV 2, b'11' DIV -1"
	if got, want := queryRowsText(t, db, ctx, q), "5,0,-2,-3"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
