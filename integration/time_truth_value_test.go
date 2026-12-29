package integration

import "testing"

// A TIME value as a condition is its number, as in MySQL 8.4:
// '00:00:05' is 5, true (as text it had no leading number and was
// false), in WHERE, AND/OR/NOT/XOR, IS TRUE, IF and CASE.
func TestTimeValuesAsConditions(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE tt (id INT, c TIME)")
	mustExec(t, db, ctx, "INSERT INTO tt VALUES (1, '00:00:05'), (2, '00:00:00'), (3, '-00:00:05')")
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM tt WHERE c ORDER BY id", "1;3"},
		{"SELECT id FROM tt WHERE TIME(c) ORDER BY id", "1;3"},
		{"SELECT COUNT(*) FROM tt WHERE SEC_TO_TIME(id)", "3"},
		{"SELECT id FROM tt WHERE NOT c", "2"},
		{"SELECT MICROSECOND(TRUE) OR TIME(3.14159), IF(TIME('00:00:03'), 'y', 'n'), IF(SEC_TO_TIME(45), 'y', 'n')", "true|y|y"},
		{"SELECT CASE WHEN SEC_TO_TIME(0) THEN 'y' ELSE 'n' END, TIME('00:00:00.5') IS TRUE, TIME('00:00:00.5') XOR 0", "n|true|true"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
