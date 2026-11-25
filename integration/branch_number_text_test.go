package integration

import "testing"

// A number branch of an IF/CASE/COALESCE/IFNULL that also has a string
// literal branch is returned as text, MySQL 8.4's string result type:
// HEX(IF(FALSE, 'x', -1)) is 2D31 (it was the number's FFFFFFFFFFFFFFFF)
// and '-3.5e1' < IF(FALSE, ' 5 ', -1) compares strings; TRUE is '1'.
// GREATEST/LEAST of DECIMALs show the larger scale (CONCAT(GREATEST(1,
// 2.50)) is '2.50').
func TestNumberBranchOfStringTypedIf(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{"SELECT HEX(IF(FALSE, 'x', -1)), HEX(COALESCE(NULL, 2, 'a')), HEX(CASE WHEN 0 THEN 'a' ELSE 3.5 END), HEX(IF(0, 'a', 1e0))", "2D31|32|332E35|31"},
		{"SELECT HEX(CASE WHEN 1 THEN TRUE ELSE 'x' END), HEX(IF(1, FALSE, 'x'))", "31|30"},
		// GREATEST/LEAST keep their DECIMAL arguments' larger scale.
		{"SELECT CONCAT(GREATEST(1, 2.50)), MD5(GREATEST(-0.75, 2.5)) = MD5('2.50')", "2.50|true"},
		{"SELECT '-3.5e1' < IF(FALSE, ' 5 ', -1), NULLIF('é', ('-3.5e1' < IF(FALSE, ' 5 ', -1))), IF(1, 'a', 2) + 1", "false|NULL|1"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
