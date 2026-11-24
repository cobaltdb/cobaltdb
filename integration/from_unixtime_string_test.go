package integration

import "testing"

// FROM_UNIXTIME of a string has six fractional digits, as MySQL 8.4 types
// it (a string's decimals are not fixed), with or without a fraction in
// the text; a number keeps its own decimals.
func TestFromUnixtimeOfString(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE fu (s VARCHAR(20))")
	mustExec(t, db, ctx, "INSERT INTO fu VALUES ('1700000000')")
	for _, tc := range []struct{ expr, want string }{
		{"FROM_UNIXTIME('1700000000')", "2023-11-14 22:13:20.000000"},
		{"FROM_UNIXTIME(s)", "2023-11-14 22:13:20.000000"},
		{"FROM_UNIXTIME(1700000000)", "2023-11-14 22:13:20"},
		{"FROM_UNIXTIME(1.5)", "1970-01-01 00:00:01.5"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+tc.expr+" FROM fu"); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
}
