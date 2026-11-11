package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestRoutineConditionsAndAlter pins DECLARE name CONDITION FOR (an error
// number or an SQLSTATE) used in DECLARE ... HANDLER FOR name and SIGNAL
// name, and ALTER PROCEDURE/FUNCTION (characteristics only: it checks the
// routine exists). Both used to fail to parse.
func TestRoutineConditionsAndAlter(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT PRIMARY KEY)")
	mustExec(t, db, ctx, `CREATE PROCEDURE h1(v INT)
BEGIN
  DECLARE x INT DEFAULT 0;
  DECLARE dup CONDITION FOR 1062;
  DECLARE custom CONDITION FOR SQLSTATE '45000';
  DECLARE CONTINUE HANDLER FOR dup SET x = 1;
  DECLARE CONTINUE HANDLER FOR custom SET x = x + 10;
  INSERT INTO t1 VALUES (v);
  INSERT INTO t1 VALUES (v);
  SIGNAL custom;
  SELECT x;
END`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"handlers by condition name", "CALL h1(1)", "11"},
	})
	mustExec(t, db, ctx, "ALTER PROCEDURE h1 SQL SECURITY INVOKER COMMENT 'hello'")
	if _, err := db.Exec(ctx, "ALTER PROCEDURE nosuch COMMENT 'x'"); err == nil || !strings.Contains(err.Error(), "nosuch") {
		t.Errorf("ALTER PROCEDURE of a missing procedure: err = %v", err)
	}
	if _, err := db.Exec(ctx, "ALTER FUNCTION nosuchf NO SQL"); err == nil {
		t.Error("ALTER FUNCTION of a missing function must fail")
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"still callable", "CALL h1(2)", "11"},
	})
}
