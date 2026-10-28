package integration

import "testing"

// TestOrderByExpressionInJoinAndAlias: in a JOIN, an ORDER BY expression
// (ORDER BY b.x - a.x, or ORDER BY 1 on an expression column, which the
// parser rewrites to the expression) had no column to sort by and was
// silently ignored. A SELECT alias inside an ORDER BY expression
// (ORDER BY k * -1) failed with "column not found".
func TestOrderByExpressionInJoinAndAlias(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE a (id INT PRIMARY KEY, x INT)`)
	mustExec(t, db, ctx, `INSERT INTO a VALUES (1, 1), (2, 2)`)
	mustExec(t, db, ctx, `CREATE TABLE b (id INT PRIMARY KEY, x INT)`)
	mustExec(t, db, ctx, `INSERT INTO b VALUES (1, 2), (2, 3), (3, 5)`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT a.x * 10 + b.x FROM a JOIN b ON 1 = 1 ORDER BY 1 DESC`, "25;23;22;15;13;12"},
		{`SELECT a.id, b.id FROM a JOIN b ON 1 = 1 ORDER BY b.x - a.x, a.id, b.id`, "2|1;1|1;2|2;1|2;2|3;1|3"},
		{`SELECT a.id, b.id FROM a JOIN b ON 1 = 1 ORDER BY ROW_NUMBER() OVER (ORDER BY b.x DESC, a.id) LIMIT 3`, "1|3;2|3;1|2"},
		{`SELECT a.x + b.x AS k FROM a JOIN b ON 1 = 1 ORDER BY k * -1`, "7;6;5;4;4;3"},
		{`SELECT x, SUM(id) AS s FROM b GROUP BY x ORDER BY s * -1`, "5|3;3|2;2|1"},
		{`SELECT id, ROW_NUMBER() OVER (ORDER BY x) AS rn FROM b ORDER BY -rn`, "3|3;2|2;1|1"},
		{`SELECT id, x AS k FROM b ORDER BY ABS(k - 3), id`, "2|3;1|2;3|5"},
		// A qualified column that is not selected (single table).
		{`SELECT b.id FROM b ORDER BY b.x DESC`, "3;2;1"},
		{`SELECT id FROM b ORDER BY b.x % 2, b.id DESC`, "1;3;2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
