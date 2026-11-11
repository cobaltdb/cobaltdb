package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestTriggerBodiesUseSessionVariables pins that a trigger body reads and
// sets the user variables of the session whose statement fires it, as in
// MySQL (SET @sum = @sum + NEW.amount); such SETs failed with "unsupported
// trigger statement type". It also pins that a CREATE TRIGGER run while the
// session has variables keeps @sum in its body instead of its value at
// creation time, and that N'...' is a string literal.
func TestTriggerBodiesUseSessionVariables(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE t1 (i INT)")
	mustExec(t, db, ctx, "CREATE TABLE lg (v INT)")
	mustExec(t, db, ctx, "SET @sum = 0")
	mustExec(t, db, ctx, "CREATE TRIGGER trg AFTER INSERT ON t1 FOR EACH ROW SET @sum = @sum + NEW.i")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (5), (7)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"accumulated", "SELECT @sum", "12"},
	})
	mustExec(t, db, ctx, "DROP TRIGGER trg")
	mustExec(t, db, ctx, "CREATE TRIGGER trg BEFORE INSERT ON t1 FOR EACH ROW SET @a := NEW.i")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (123)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"assign with :=", "SELECT @a", "123"},
	})
	mustExec(t, db, ctx, "DROP TRIGGER trg")
	mustExec(t, db, ctx, "CREATE TRIGGER trg AFTER INSERT ON t1 FOR EACH ROW INSERT INTO lg VALUES (@sum + NEW.i)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1)")
	mustExec(t, db, ctx, "DROP TRIGGER trg")
	mustExec(t, db, ctx, "CREATE TRIGGER trg BEFORE INSERT ON t1 FOR EACH ROW IF NEW.i < 0 THEN SET NEW.i = 0; SET @neg = @neg + 1; END IF")
	mustExec(t, db, ctx, "SET @neg = 0")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (-5), (3), (-1)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"read in body", "SELECT v FROM lg", "13"},
		{"if body", "SELECT @neg, MIN(i) FROM t1", "2|0"},
		{"national string", "SELECT N'Cote d\\'Ivoire', n'x'", "Cote d'Ivoire|x"},
	})
}
