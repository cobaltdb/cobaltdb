package integration

import "testing"

// A text column joined with a number column compares as numbers, as in
// MySQL 8.4: ' 1', '1abc' and '1.0' equal 1 and 'abc' equals 0. The hash
// join keyed text by its exact form and lost those rows (a LEFT JOIN
// padded them with NULLs); text joined with text still compares as text.
func TestJoinTextWithNumber(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE jt (id INT PRIMARY KEY, s VARCHAR(5))")
	mustExec(t, db, ctx, "CREATE TABLE jn (id INT PRIMARY KEY, s VARCHAR(5), n INT, f DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO jt VALUES (1, '1'), (2, '1.0'), (3, ' 1'), (4, '1abc'), (5, 'abc'), (6, '0')")
	mustExec(t, db, ctx, "INSERT INTO jn VALUES (1, '1', 1, 1.0), (2, '1.00', 0, 0.0)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT jt.id, jn.id FROM jt JOIN jn ON jt.s = jn.n ORDER BY 1, 2", "1|1;2|1;3|1;4|1;5|2;6|2"},
		{"SELECT jt.id, jn.id FROM jt JOIN jn ON jt.s = jn.f ORDER BY 1, 2", "1|1;2|1;3|1;4|1;5|2;6|2"},
		{"SELECT jt.id, jn.id FROM jt LEFT JOIN jn ON jn.n = jt.s ORDER BY 1, 2", "1|1;2|1;3|1;4|1;5|2;6|2"},
		{"SELECT jn.id, COUNT(*) FROM jt JOIN jn ON jt.s = jn.n GROUP BY jn.id ORDER BY 1", "1|4;2|2"},
		{"SELECT jt.id, jn.id FROM jt JOIN jn ON jt.s = jn.s ORDER BY 1, 2", "1|1"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
