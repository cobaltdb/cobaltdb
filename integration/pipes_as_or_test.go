package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestPipesAreOrInMySQLSessions pins MySQL 8.4's || in a MySQL session:
// logical OR unless sql_mode has PIPES_AS_CONCAT (or ANSI). It
// concatenated, so WHERE name = 'root' || name = 'b' matched every row
// ('01' and '10' are true). The engine API keeps || as concatenation.
func TestPipesAreOrInMySQLSessions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := engine.NewSession()
	sess.SetDoubleQuotedStrings(true) // what the MySQL server sets
	ctx := engine.WithSession(context.Background(), sess)
	mustExec(t, db, ctx, "CREATE TABLE n (id INT PRIMARY KEY, name VARCHAR(10))")
	mustExec(t, db, ctx, "INSERT INTO n VALUES (1, 'root'), (2, 'a'), (5, 'b'), (6, 'b1')")
	for q, want := range map[string]string{
		"SELECT id FROM n WHERE name = 'root' || name = 'b' ORDER BY id": "1;5",
		"SELECT 1 || 0, 0 || 0, 'a' || 'b'":                              "true|false|false",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
	mustExec(t, db, ctx, "SET sql_mode = 'PIPES_AS_CONCAT'")
	if got := rowsToStr(t, db, ctx, "SELECT 'a' || 'b'"); got != "ab" {
		t.Errorf("PIPES_AS_CONCAT: 'a' || 'b' = %s", got)
	}
	if got := rowsToStr(t, db, context.Background(), "SELECT 'a' || 'b'"); got != "ab" {
		t.Errorf("engine API: 'a' || 'b' = %s", got)
	}
}
