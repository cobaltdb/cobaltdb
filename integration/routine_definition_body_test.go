package integration

import (
	"context"
	"testing"
)

// TestRoutineDefinitionBody pins MySQL 8.4's information_schema.ROUTINES.
// ROUTINE_DEFINITION: the body after the parameter list, a function's
// RETURNS type and the characteristics. The parameter list ended at its
// first ')' (VARCHAR(10) left ", OUT b ...) SELECT a"), characteristics
// stayed in front, and a function's BEGIN ... END body started at RETURN.
func TestRoutineDefinitionBody(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE PROCEDURE p1(IN a VARCHAR(10), OUT b DECIMAL(5,2)) SELECT a",
		"CREATE PROCEDURE p2() COMMENT 'c)' DETERMINISTIC SQL SECURITY INVOKER READS SQL DATA BEGIN SELECT 1; SELECT ')'; END",
		"CREATE PROCEDURE p3(x INT) LANGUAGE SQL NOT DETERMINISTIC CONTAINS SQL SELECT x + 1",
		"CREATE PROCEDURE p4(s VARCHAR(5) CHARSET utf8mb4, t ENUM('a)','b')) COMMENT 'it''s' SELECT s",
		"CREATE FUNCTION f2(a INT) RETURNS INT COMMENT 'f' NO SQL BEGIN RETURN a * 2; END",
		"CREATE FUNCTION f3(a VARCHAR(10)) RETURNS VARCHAR(20) CHARSET utf8mb4 DETERMINISTIC RETURN CONCAT(a, ')')",
		"CREATE FUNCTION f4(a DECIMAL(5,2)) RETURNS DECIMAL(6,2) UNSIGNED NO SQL RETURN a + 1",
		"CREATE FUNCTION f5() RETURNS DOUBLE PRECISION RETURN 1.5",
	} {
		mustExec(t, db, ctx, q)
	}
	got := rowsToStr(t, db, ctx, "SELECT ROUTINE_NAME, ROUTINE_DEFINITION FROM information_schema.ROUTINES ORDER BY 1")
	want := "f2|BEGIN RETURN a * 2; END;f3|RETURN CONCAT(a, ')');f4|RETURN a + 1;f5|RETURN 1.5;" +
		"p1|SELECT a;p2|BEGIN SELECT 1; SELECT ')'; END;p3|SELECT x + 1;p4|SELECT s"
	if got != want {
		t.Errorf("ROUTINE_DEFINITION = %s, want %s", got, want)
	}
}
