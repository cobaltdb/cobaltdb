package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestRoutineParameterTypes pins MySQL 8.4's handling of stored program
// parameters: they have their declared types. Procedure IN/INOUT
// arguments are converted (2.4 for an INT is 2), OUT parameters start NULL
// whatever the caller's variable holds (they started with it), SET keeps
// the type, a DECIMAL(p,s) OUT parameter reaches its user variable with
// its scale, and stored function arguments are converted too (g(2.6) of
// an INT parameter read 2.6, a VARCHAR(2) parameter took 'abc'). User
// variables set from a DECIMAL keep its scale (SET @v = 7.50; SELECT @v
// printed 7.5). Errors name the variable (they named 'variable').
func TestRoutineParameterTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE PROCEDURE pr1(OUT a DECIMAL(10,2), OUT b INT, OUT d DATE, INOUT f DECIMAL(6,3)) BEGIN SET a = 7, b = 2.6, d = '2024-01-05 10:00:00', f = f + 1; END")
	mustExec(t, db, ctx, "CREATE PROCEDURE pr2(IN a INT, OUT b INT) BEGIN SELECT a, b INTO @seen_a, @seen_b; SET b = a * 2; END")
	mustExec(t, db, ctx, "CREATE FUNCTION g1(p INT) RETURNS VARCHAR(20) DETERMINISTIC RETURN CONCAT('[', p, ']')")
	mustExec(t, db, ctx, "CREATE FUNCTION g2(p DECIMAL(5,2)) RETURNS VARCHAR(20) DETERMINISTIC RETURN CONCAT('[', p, ']')")
	mustExec(t, db, ctx, "CREATE FUNCTION g3(p DATE) RETURNS VARCHAR(20) DETERMINISTIC RETURN CONCAT('[', p, ']')")
	mustExec(t, db, ctx, "CREATE FUNCTION g4(p VARCHAR(2)) RETURNS VARCHAR(20) DETERMINISTIC RETURN CONCAT('[', p, ']')")
	mustExec(t, db, ctx, "SET @f = 1.5")
	mustExec(t, db, ctx, "CALL pr1(@a, @b, @d, @f)")
	if got := rowsToStr(t, db, ctx, "SELECT CONCAT(@a), @b, @d, CONCAT(@f)"); got != "7.00|3|2024-01-05|2.500" {
		t.Errorf("OUT parameters = %s, want 7.00|3|2024-01-05|2.500", got)
	}
	mustExec(t, db, ctx, "SET @b = 99")
	mustExec(t, db, ctx, "CALL pr2(2.4, @b)")
	if got := rowsToStr(t, db, ctx, "SELECT @seen_a, @seen_b, @b"); got != "2|NULL|4" {
		t.Errorf("IN/OUT parameters = %s, want 2|NULL|4", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT g1(2.6), g2(3), g2(1.005), g3('2024-01-05 10:11:12'), g1('7')"); got != "[3]|[3.00]|[1.01]|[2024-01-05]|[7]" {
		t.Errorf("function arguments = %s", got)
	}
	if _, err := db.Query(ctx, "SELECT g4('abc')"); err == nil || !strings.Contains(err.Error(), "'p'") {
		t.Errorf("g4('abc'): err = %v, want data too long for column 'p'", err)
	}
	mustExec(t, db, ctx, "SET @x = CAST(7 AS DECIMAL(10,2)), @y = 7.50, @z = 2.5 * 1, @w = 3")
	if got := rowsToStr(t, db, ctx, "SELECT CONCAT(@x), CONCAT(@y), CONCAT(@z), CONCAT(@w)"); got != "7.00|7.50|2.5|3" {
		t.Errorf("DECIMAL user variables = %s, want 7.00|7.50|2.5|3", got)
	}
	// EXECUTE ... USING reads a DECIMAL variable's plain value (the
	// scaled form is only for statements that name @v).
	mustExec(t, db, ctx, "SET @p = 0.5")
	mustExec(t, db, ctx, "PREPARE sp FROM 'SELECT ? + 1, ? * 2'")
	if got := rowsToStr(t, db, ctx, "EXECUTE sp USING @p, @x"); got != "1.5|14" {
		t.Errorf("EXECUTE USING decimal variables = %s, want 1.5|14", got)
	}
	mustExec(t, db, ctx, "SET @y = 'a'")
	if got := rowsToStr(t, db, ctx, "SELECT @y"); got != "a" {
		t.Errorf("@y after SET 'a' = %s", got)
	}
}
