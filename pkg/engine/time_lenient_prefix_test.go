package engine

import (
	"fmt"
	"testing"
)

// A non-strict write of text to a TIME column keeps the time the text
// starts with, its fraction included and rounded to the column's digits,
// and stores 00:00:00 when an exponent follows the time's digits, as
// MySQL 8.4's str_to_time reads it.
func TestLenientTimePrefixFractionAndExponent(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE tq (k INT PRIMARY KEY, c TIME(1))")
	values := []struct{ in, want string }{
		{"1.5x", "00:00:01.5"},
		{"12e", "00:00:12.0"},
		{"12e5x", "00:00:00.0"},
		{"1.5e1x", "00:00:00.0"},
		{"3.25e", "00:00:03.3"},
		{"12:30e1", "00:00:00.0"},
		{"12:30.5x", "12:30:00.5"},
		{"12:30:15.25x", "12:30:15.3"},
		{"-1.5x", "-00:00:01.5"},
		{"1.e1", "00:00:01.0"},
		{"1.x", "00:00:01.0"},
		{"12:30:15e1", "00:00:00.0"},
		{"1.5e+x", "00:00:01.5"},
		{"838:59:59.99x", "838:59:59.0"},
	}
	for i, v := range values {
		if _, err := db.Exec(ctx, "INSERT IGNORE INTO tq VALUES (?, ?)", i, v.in); err != nil {
			t.Fatalf("%s: %v", v.in, err)
		}
		if got := queryRowsText(t, db, ctx, fmt.Sprintf("SELECT c FROM tq WHERE k = %d", i)); got != v.want {
			t.Errorf("%q stored %s, want %s", v.in, got, v.want)
		}
	}
}
