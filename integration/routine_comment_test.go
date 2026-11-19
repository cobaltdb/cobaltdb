package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestRoutineCommentAndSecurity pins information_schema.ROUTINES'
// ROUTINE_COMMENT and SECURITY_TYPE, which SHOW PROCEDURE/FUNCTION STATUS
// and admin tools read: the COMMENT characteristic was dropped and
// SQL SECURITY INVOKER reported as DEFINER.
func TestRoutineCommentAndSecurity(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE PROCEDURE rc1(IN a INT) COMMENT 'demo proc' BEGIN SELECT a; END")
	mustExec(t, db, ctx, "CREATE FUNCTION rc2(a INT) RETURNS INT DETERMINISTIC SQL SECURITY INVOKER COMMENT 'it''s fn' RETURN a * 2")
	mustExec(t, db, ctx, "CREATE PROCEDURE rc3() SELECT 1")
	got := rowsToStr(t, db, ctx, "SELECT ROUTINE_NAME, ROUTINE_COMMENT, SECURITY_TYPE FROM information_schema.ROUTINES ORDER BY ROUTINE_NAME")
	if want := "rc1|demo proc|DEFINER;rc2|it's fn|INVOKER;rc3||DEFINER"; got != want {
		t.Errorf("ROUTINES = %s, want %s", got, want)
	}
}
