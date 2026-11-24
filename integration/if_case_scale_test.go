package integration

import "testing"

// An IF or CASE select item is written with the scale of the branch that
// produced the row's value, as MySQL 8.4 prints it: IF(paid, d, 0) is
// '2.500' for a DECIMAL(6,3) d and '0' otherwise; CASE WHEN 0 THEN 1
// ELSE 2.50 END is '2.50'. The value lost its trailing zeros. Comparisons
// over the result (HAVING an alias of it) still see the number.
func TestIfCaseSelectItemsKeepBranchScale(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE cz (id INT PRIMARY KEY, i INT, d DECIMAL(6,3), paid TINYINT, f DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO cz VALUES (1, 1, 2.5, 1, 0.5), (2, 2, 10, 0, 1.5)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT IF(paid, d, 0), IF(paid, 0, d), CASE WHEN paid THEN d ELSE i END FROM cz ORDER BY id", "2.500|0|2.500;0|10.000|2"},
		{"SELECT CASE WHEN 0 THEN 1 ELSE 2.50 END, IF(0, 1, 2.0), IF(1, 1, 2.5)", "2.50|2.0|1"},
		{"SELECT id, IF(paid, d, 0) v FROM cz GROUP BY id, v HAVING v > 0", "1|2.500"},
		{"SELECT SUM(IF(paid, d, 0)) + 0 FROM cz", "2.5"},
		// A DOUBLE branch makes the result a DOUBLE: no scale.
		{"SELECT CASE WHEN paid THEN d ELSE f END FROM cz ORDER BY id", "2.5;1.5"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
