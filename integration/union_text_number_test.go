package integration

import "testing"

// A set operation column with text on one side and numbers on the other
// is a string column, as in MySQL 8.4: the numbers become their text
// before rows are compared, so 1 and '1' are one row, and a DECIMAL side
// keeps its scale ('1.50', '2.00').
func TestUnionOfTextAndNumbers(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE ua (id INT, d DECIMAL(5,2), s VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO ua VALUES (1, 1.50, '1'), (2, 2.00, 'b')")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT id FROM ua UNION SELECT s FROM ua ORDER BY 1", "1;2;b"},
		{"SELECT d FROM ua UNION ALL SELECT s FROM ua", "1.50;2.00;1;b"},
		{"SELECT s FROM ua INTERSECT SELECT id FROM ua", "1"},
		{"SELECT id FROM ua UNION SELECT id FROM ua ORDER BY 1", "1;2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// The same holds for set operations in derived tables and CTEs.
func TestDerivedUnionOfTextAndNumbers(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE ub (id INT, d DECIMAL(5,2), s VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO ub VALUES (1, 1.50, '1'), (2, 2.00, 'b')")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT COUNT(*) FROM (SELECT id FROM ub UNION SELECT s FROM ub) t", "3"},
		{"SELECT * FROM (SELECT d FROM ub UNION ALL SELECT s FROM ub) t", "1.50;2.00;1;b"},
		{"WITH c AS (SELECT id FROM ub UNION SELECT s FROM ub) SELECT * FROM c ORDER BY 1", "1;2;b"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
