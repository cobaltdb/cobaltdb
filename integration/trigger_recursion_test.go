package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A trigger that fires itself must stop with an error, not overflow the
// stack. The depth used to be a catalog-wide counter that concurrent
// statements raced on; it now travels with the statement.
func TestTriggerRecursionIsBounded(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE r (id INT AUTO_INCREMENT PRIMARY KEY, n INT)")
	mustExec(t, db, ctx, "CREATE TRIGGER r_ai AFTER INSERT ON r FOR EACH ROW INSERT INTO r (n) VALUES (NEW.n + 1)")
	if _, err := db.Exec(ctx, "INSERT INTO r (n) VALUES (1)"); err == nil || !strings.Contains(err.Error(), "recursion depth exceeded") {
		t.Fatalf("self-firing trigger: %v", err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM r"); got != "0" {
		t.Errorf("rows after the failed statement: %s", got)
	}
	mustExec(t, db, ctx, "DROP TRIGGER r_ai")
	mustExec(t, db, ctx, "CREATE TRIGGER r_ai AFTER INSERT ON r FOR EACH ROW BEGIN IF NEW.n < 5 THEN INSERT INTO r (n) VALUES (NEW.n + 1); END IF; END")
	mustExec(t, db, ctx, "INSERT INTO r (n) VALUES (1)")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM r"); got != "5" {
		t.Errorf("bounded recursion: %s rows, want 5", got)
	}
}
