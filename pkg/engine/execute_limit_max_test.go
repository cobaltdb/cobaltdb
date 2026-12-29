package engine

import "testing"

// TestExecuteLimitMaxUnsigned pins EXECUTE ... USING of LIMIT ? with
// 18446744073709551615, MySQL's "all rows", which is capped as a literal
// LIMIT is instead of failing.
func TestExecuteLimitMaxUnsigned(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"PREPARE s FROM 'SELECT 5 FROM (SELECT 1 UNION ALL SELECT 2) t LIMIT ?'",
		"SET @lim = 18446744073709551615")
	if got := queryRowsText(t, db, ctx, "EXECUTE s USING @lim"); got != "5 5" {
		t.Errorf("EXECUTE: %q", got)
	}
}
