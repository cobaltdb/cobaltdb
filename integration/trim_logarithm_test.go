package integration

import (
	"strings"
	"testing"
)

// TRIM, LTRIM and RTRIM remove spaces only, as MySQL does (tabs and
// newlines stayed in MySQL and were dropped here). LN/LOG/LOG2/LOG10 of a
// value that is not positive (or LOG of base 1) are NULL in queries and
// MySQL's 3020 "Invalid argument for logarithm" in a strict data change.
func TestTrimSpacesAndInvalidLogarithm(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, tc := range []struct{ expr, want string }{
		{"HEX(TRIM(CONCAT(CHAR(9), 'a', CHAR(10))))", "09610A"},
		{"HEX(LTRIM(CONCAT(CHAR(9), ' a')))", "092061"},
		{"HEX(RTRIM(CONCAT('a ', CHAR(13))))", "61200D"},
		{"CONCAT('[', TRIM('  a  '), ']')", "[a]"},
		{"LN(0)", "NULL"},
		{"LOG(1, 8)", "NULL"},
		{"LOG2(-1)", "NULL"},
		{"LOG(2, 8)", "3"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+tc.expr); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE lg (id INT PRIMARY KEY, a DOUBLE)")
	for _, q := range []string{
		"INSERT INTO lg VALUES (1, LN(0))",
		"INSERT INTO lg VALUES (1, LOG10(-5))",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "Invalid argument for logarithm") {
			t.Errorf("%s: %v, want Invalid argument for logarithm", q, err)
		}
	}
	mustExec(t, db, ctx, "INSERT IGNORE INTO lg VALUES (2, LOG2(0))")
	if got := rowsToStr(t, db, ctx, "SELECT id, a FROM lg"); got != "2|NULL" {
		t.Errorf("INSERT IGNORE of LOG2(0): %q, want 2|NULL", got)
	}
}
