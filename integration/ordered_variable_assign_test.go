package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestVariableAssignmentsFollowOrderBy pins MySQL 8.4's ranking idiom:
// select items assigning user variables are evaluated in ORDER BY order
// (`@r := @r + 1 ... ORDER BY score DESC` numbers the rows as returned).
// They were evaluated while scanning, in table order.
func TestVariableAssignmentsFollowOrderBy(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE rk (id INT PRIMARY KEY, score INT)")
	mustExec(t, db, ctx, "INSERT INTO rk VALUES (1, 30), (2, 10), (3, 20), (4, 40)")
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, score, @r := @r + 1 AS rnk FROM rk ORDER BY score DESC", "4|40|1;1|30|2;3|20|3;2|10|4"},
		{"SELECT id, @r := @r + 1 FROM rk ORDER BY id DESC", "4|1;3|2;2|3;1|4"},
		{"SELECT x.id, @r := @r + 1 FROM rk x WHERE x.score > 15 ORDER BY x.score LIMIT 2", "3|1;1|2"},
		{"SELECT id, @r := @r + 1 AS r FROM rk ORDER BY score DESC LIMIT 2 OFFSET 1", "1|1;3|2"},
	} {
		mustExec(t, db, ctx, "SET @r = 0")
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
