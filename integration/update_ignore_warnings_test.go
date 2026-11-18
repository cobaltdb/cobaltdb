package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpdateIgnoreWarningsAndRowCount pins two MySQL 8.4 session details:
// a row UPDATE IGNORE skips for a duplicate key or a CHECK leaves a
// warning (the error it would have raised; they were silent), and
// ROW_COUNT() is -1 after any statement returning rows (SHOW too; it kept
// the previous INSERT's count) and 0 after SET or DDL (it was -1).
func TestUpdateIgnoreWarningsAndRowCount(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE u (id INT PRIMARY KEY, nick VARCHAR(20) UNIQUE, n INT CHECK (n >= 0))")
	mustExec(t, db, ctx, "INSERT INTO u VALUES (1, 'a', 1), (2, 'b', 1)")
	steps := []struct{ exec, query, want string }{
		{"UPDATE IGNORE u SET nick = 'a' WHERE id = 2", "SHOW WARNINGS", "Warning|1062|Duplicate entry 'a' for key 'u.nick'"},
		{"UPDATE IGNORE u SET n = -1 WHERE id = 2", "SHOW WARNINGS", "Warning|3819|Check constraint 'u_chk_1' is violated."},
		{"UPDATE IGNORE u SET id = 1 WHERE id = 2", "SHOW WARNINGS", "Warning|1062|Duplicate entry '1' for key 'u.PRIMARY'"},
		{"INSERT INTO u VALUES (3, 'c', 1)", "SHOW TABLES", "u"},
		{"", "SELECT ROW_COUNT()", "-1"},
		{"SET @a = 1", "SELECT ROW_COUNT()", "0"},
		{"CREATE TABLE z (id INT)", "SELECT ROW_COUNT()", "0"},
		{"UPDATE u SET n = 5", "SELECT ROW_COUNT()", "3"},
	}
	for _, s := range steps {
		if s.exec != "" {
			mustExec(t, db, ctx, s.exec)
		}
		if got := rowsToStr(t, db, ctx, s.query); got != s.want {
			t.Errorf("%s; %s = %s, want %s", s.exec, s.query, got, s.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, nick, n FROM u ORDER BY id"); got != "1|a|5;2|b|5;3|c|5" {
		t.Errorf("rows = %s", got)
	}
}
