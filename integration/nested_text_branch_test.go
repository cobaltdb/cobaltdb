package integration

import "testing"

// An IF/IFNULL/COALESCE/CASE is a string when a branch is a string
// function or a nested IF/IFNULL/COALESCE/NULLIF/CASE with a string
// branch, not only a string literal, so its number branches are text, as
// in MySQL 8.4: HEX(IFNULL(100, IF(c, 0, ”))) is '313030' (it was '64')
// and IF(1, 10, LEFT('abc', 1)) < '9' compares strings.
func TestNestedTextTypedBranches(t *testing.T) {
	db, ctx := p2db(t)
	got := rowsToStr(t, db, ctx, "SELECT HEX(IFNULL(100, IF(1, 0, ''))), HEX(IF(1, 100, IF(0, 1, 'x'))), "+
		"HEX(COALESCE(100, CASE WHEN 1 THEN 'a' END)), HEX(IFNULL(100, CONCAT('a'))), "+
		"HEX(CASE WHEN 1 THEN 100 ELSE COALESCE(NULL, 'x') END), HEX(IF(1, 100, NULLIF('a', 'b'))), "+
		"HEX(IF(1, 100, IF(0, 1, 2))), IF(1, 10, LEFT('abc', 1)) < '9'")
	if want := "313030|313030|313030|313030|313030|313030|64|true"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
