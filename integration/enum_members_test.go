package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestEnumMembersAndNumbers pins MySQL's ENUM/SET rules: members (and an
// ENUM/SET DEFAULT) lose their trailing spaces at definition, so a value
// written with trailing spaces matches its member; a number that is no
// position (0 included) is 1265 in strict mode and the empty error value
// outside it. The members kept their spaces (the implied check then
// refused 'b ' and showed in SHOW CREATE TABLE as a named CHECK), and 0
// was stored as '0' because the implied check compared 0 = 'a' as numbers.
func TestEnumMembersAndNumbers(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t1 (a ENUM(' ', 'a', 'b ') NOT NULL DEFAULT 'b ')")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES ('b '), ('a'), (' '), ('')")
	mustExec(t, db, ctx, "INSERT INTO t1 () VALUES ()")
	if got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE t1"); !strings.Contains(got, "`a` enum('','a','b') NOT NULL DEFAULT 'b'\n)") {
		t.Errorf("SHOW CREATE TABLE = %s", got)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"trimmed values", "SELECT CONCAT('[', a, ']'), a + 0 FROM t1 ORDER BY a + 0, a", "[]|1;[]|1;[a]|2;[b]|3;[b]|3"},
	})
	mustExec(t, db, ctx, "CREATE TABLE t2 (a ENUM('a', 'b', 'c', 'd'))")
	for _, sql := range []string{"INSERT INTO t2 VALUES (0)", "INSERT INTO t2 VALUES (5)"} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "Data truncated") {
			t.Errorf("%s: err = %v, want Data truncated", sql, err)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (4), (1)")
	mustExec(t, db, ctx, "SET sql_mode = ''")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (0), (9)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"numbers", "SELECT CONCAT('[', a, ']'), a + 0 FROM t2 ORDER BY a + 0, a", "[]|0;[]|0;[a]|1;[d]|4"},
	})
	mustExec(t, db, ctx, "SET sql_mode = DEFAULT")
	mustExec(t, db, ctx, "CREATE TABLE t3 (s SET('x ', 'y') DEFAULT 'x ')")
	mustExec(t, db, ctx, "INSERT INTO t3 VALUES ('x,y')")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"set", "SELECT CONCAT('[', s, ']'), s + 0 FROM t3", "[x,y]|3"},
	})
}
