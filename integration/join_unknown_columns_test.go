package integration

import (
	"strings"
	"testing"
)

// A join's qualified column that its table lacks is MySQL's 1054 naming
// the clause; an unknown d.id of a derived table read another table's id,
// so the join returned rows, and an unknown ORDER BY column was ignored.
// ORDER BY / GROUP BY positions past the select list are 1054 too
// (aggregate queries sorted by nothing, set operations said 1105).
func TestJoinUnknownColumnsAndPositions(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE j1 (id INT, b INT)")
	mustExec(t, db, ctx, "CREATE TABLE j2 (b INT)")
	mustExec(t, db, ctx, "INSERT INTO j1 VALUES (1, 1)")
	mustExec(t, db, ctx, "INSERT INTO j2 VALUES (1)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT * FROM j1 JOIN (SELECT b FROM j2) d ON d.id = j1.b", "Unknown column 'd.id' in 'on clause'"},
		{"SELECT * FROM j1 JOIN j2 ON j1.b = j2.b ORDER BY j2.qq", "Unknown column 'j2.qq' in 'order clause'"},
		{"SELECT * FROM j1 JOIN j2 ON j1.b = j2.b WHERE j2.nope = 1", "Unknown column 'j2.nope' in 'where clause'"},
		{"SELECT COUNT(*) FROM j1 ORDER BY 2", "Unknown column '2' in 'order clause'"},
		{"SELECT b FROM j1 GROUP BY 2", "Unknown column '2' in 'group statement'"},
		{"SELECT b FROM j1 UNION SELECT b FROM j2 ORDER BY 2", "Unknown column '2' in 'order clause'"},
	} {
		if _, err := db.Query(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT 5 FROM j1 ORDER BY 1", "5"},
		{"SELECT a.b FROM j1 a JOIN j2 USING (b) ORDER BY 1", "1"},
		{"SELECT d.b FROM j1 JOIN (SELECT b AS b FROM j2) d ON d.b = j1.b", "1"},
		{"SELECT id FROM j1 WHERE EXISTS (SELECT 1 FROM j2 JOIN j1 x ON x.b = j2.b WHERE j2.b = j1.id)", "1"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
}
