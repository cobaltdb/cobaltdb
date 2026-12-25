package engine

import (
	"strings"
	"testing"
)

// GREATEST/LEAST of numbers and strings (a hex literal is one) compare
// and return strings, as MySQL 8.4 does: a DECIMAL keeps its scale
// ('1.50'), and arithmetic on the result is DOUBLE, not DECIMAL.
func TestMixedGreatestLeastAreStrings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT LEAST(1.50, 0x41), CONCAT(LEAST(1.50, 'z')), LEAST(-0.0, 'a'), GREATEST(1, 2.50)": "1.50,1.50,0.0,2.5",
		"SELECT 1 % LEAST(0.1, 0x41), 1 / LEAST(0.3, 0x41)":                                       "0.09999999999999995,3.3333333333333335",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	// FORMAT reads a DATE/DATETIME/TIME argument as a DOUBLE, rounded
	// half to even.
	if got, want := queryRowsText(t, db, ctx, "SELECT FORMAT(ADDDATE('2024-02-29 13:45:10.5', -1), 0), FORMAT(TIME('10:00:00.5'), 0), FORMAT(TIME('10:00:00.25'), 1)"), "20,240,228,134,510,100,000,100,000.2"; got != want {
		t.Errorf("FORMAT of temporal values = %q, want %q", got, want)
	}
	rows, err := db.Query(ctx, "SELECT 1 % LEAST(0.1, 0x41), 1 / LEAST(0.3, 0x41), GREATEST(1, 2.50)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
	}
	hints := rows.ColumnTypeHints()
	if len(hints) != 3 || strings.HasPrefix(hints[0], "DECIMAL") || strings.HasPrefix(hints[1], "DECIMAL") || !strings.HasPrefix(hints[2], "DECIMAL") {
		t.Errorf("hints = %q, want no DECIMAL for the string LEAST", hints)
	}
}
