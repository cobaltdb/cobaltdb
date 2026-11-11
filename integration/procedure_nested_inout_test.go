package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestProcedureNestedInoutAndSubqueryArgs pins two MySQL CALL behaviors:
// an OUT/INOUT parameter of a CALL inside a stored program writes back to
// the program's variable given for it (incr(INOUT x) calling inc(x)
// left x unchanged), and a CALL argument may be a subquery (it failed
// with "unsupported expression type: *query.SubqueryExpr").
func TestProcedureNestedInoutAndSubqueryArgs(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, s := range []string{
		"CREATE TABLE spt (id VARCHAR(20), data INT)",
		"CREATE PROCEDURE inc(INOUT x INT) SET x = x + 1",
		"CREATE PROCEDURE incr(INOUT x INT) CALL inc(x)",
		"CREATE PROCEDURE twice(OUT r INT) BEGIN DECLARE v INT DEFAULT 5; CALL inc(v); CALL inc(v); SET r = v; END",
		"SET @zap = 1",
		"CALL incr(@zap)",
		"CALL twice(@r)",
		"CREATE PROCEDURE sub1(id CHAR(16), x INT) INSERT INTO spt VALUES (id, x)",
		"CALL sub1('a', (SELECT 7))",
		"CALL sub1('b', (SELECT MAX(data) + 1 FROM spt))",
		"CALL sub1('c', 2 + (SELECT COUNT(*) FROM spt))",
	} {
		mustExec(t, db, ctx, s)
	}
	if got := rowsToStr(t, db, ctx, "SELECT @zap, @r"); got != "2|7" {
		t.Fatalf("@zap, @r = %s, want 2|7", got)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, data FROM spt ORDER BY id"), "a|7;b|8;c|4"; got != want {
		t.Fatalf("spt = %s, want %s", got, want)
	}
}
