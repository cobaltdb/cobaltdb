package engine

import "testing"

// TIME functions give an IF/CASE/COALESCE argument its branches' type's
// fractional digits, whichever branch gives the value, and a constant
// string function compared with a DATE expression is folded first, as
// MySQL 8.4 does.
func TestBranchTimeScaleAndFoldedStringConstants(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT SEC_TO_TIME(IF(1, 2.5, 1.25)), SEC_TO_TIME(IF(1, FALSE, 2.5)), TIME(IF(1, 5, 0.5)), SEC_TO_TIME(COALESCE(NULL, 7, 0.5)), SEC_TO_TIME(IF(1, 2, 1e0))"
	if got, want := queryRowsText(t, db, ctx, q), "00:00:02.50,00:00:00.0,00:00:05.0,00:00:07.0,00:00:02.000000"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	queryFails(t, db, ctx, map[string]string{
		"SELECT QUOTE('x') = CURDATE()": "Incorrect DATE value: ''x''",
		"SELECT HEX('a') = CURDATE()":   "Incorrect DATE value: '61'",
	})
}

// LPAD, RPAD and INSERT work on characters or bytes by the string they
// change, not by a binary pad or insertion, as MySQL 8.4 does.
func TestPadAndInsertFollowTheirString(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT HEX(LPAD('ß', 3, 0x616263)), HEX(LPAD(0xC39F, 3, 'a')), HEX(RPAD('ß', 4, 0x61)), HEX(INSERT('ßa', 2, 1, 0x62))"
	if got, want := queryRowsText(t, db, ctx, q), "6162C39F,61C39F,C39F616161,C39F62"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
