package integration

import (
	"strings"
	"testing"
)

// A join with a view over UNION, or a derived set operation, checks its
// qualified names against the first branch's columns, as MySQL 8.4 does:
// ON x.d of (SELECT a ... UNION SELECT d ...) x is 1054 (it read the other
// table's d and returned rows).
func TestUnionViewJoinColumns(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE ua (id INT, a INT)",
		"CREATE TABLE ub (b INT, d INT)",
		"INSERT INTO ua VALUES (1, 10)",
		"INSERT INTO ub VALUES (10, 1)",
		"CREATE VIEW uv AS SELECT a FROM ua UNION SELECT d FROM ub",
	} {
		mustExec(t, db, ctx, s)
	}
	for sql, want := range map[string]string{
		"SELECT * FROM uv v JOIN ub ON v.d = ub.b":                                        "Unknown column 'v.d' in 'on clause'",
		"SELECT * FROM (SELECT a FROM ua UNION SELECT d FROM ub) x JOIN ub ON x.d = ub.b": "Unknown column 'x.d' in 'on clause'",
	} {
		if got := rowsToStr(t, db, ctx, sql); !strings.Contains(got, want) {
			t.Errorf("%s = %q, want %q", sql, got, want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT * FROM uv v JOIN ub ON v.a = ub.b ORDER BY 1"); got != "10|10|1" {
		t.Errorf("join = %q", got)
	}
}
