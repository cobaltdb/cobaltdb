package integration

import "testing"

// TestCTEWithParenthesizedMainQuery pins MySQL's WITH whose main query is
// parenthesized: `WITH c AS (...) (SELECT ... ORDER BY ... LIMIT 3) LIMIT
// 2`, also as a set operation's first operand. The parser required SELECT
// right after the CTE definitions.
func TestCTEWithParenthesizedMainQuery(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t1 (i INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1), (2), (3), (4), (5)")
	for _, c := range []struct{ sql, want string }{
		{"WITH cte AS (SELECT 1) (SELECT * FROM t1 ORDER BY i DESC LIMIT 3) LIMIT 2", "5;4"},
		{"WITH c AS (SELECT i FROM t1 WHERE i > 3) (SELECT i FROM c ORDER BY i)", "4;5"},
		{"WITH c AS (SELECT i FROM t1 WHERE i > 3) (SELECT i FROM c) UNION (SELECT 1) ORDER BY i", "1;4;5"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
