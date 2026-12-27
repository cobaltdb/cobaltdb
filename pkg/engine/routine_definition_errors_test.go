package engine

import (
	"strings"
	"testing"
)

// Stored program definitions MySQL refuses when they are created are
// refused here too (sp_head's checks), and cursor and CALL argument
// errors carry MySQL's texts.
func TestRoutineDefinitionErrors(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for stmt, want := range map[string]string{
		"CREATE PROCEDURE p() BEGIN DECLARE x INT; DECLARE x INT; END":                                                           "Duplicate variable: x",
		"CREATE PROCEDURE p() BEGIN DECLARE c CURSOR FOR SELECT 1; DECLARE x INT; END":                                           "Variable or condition declaration after cursor or handler declaration",
		"CREATE PROCEDURE p() BEGIN DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET @x = 1; DECLARE c CURSOR FOR SELECT 1; END":    "Cursor declaration after handler declaration",
		"CREATE PROCEDURE p() BEGIN LEAVE nope; END":                                                                             "LEAVE with no matching label: nope",
		"CREATE PROCEDURE p() l: BEGIN ITERATE l; END":                                                                           "ITERATE with no matching label: l",
		"CREATE PROCEDURE p() BEGIN lbl: LOOP lbl: LOOP LEAVE lbl; END LOOP; END LOOP; END":                                      "Redefining label lbl",
		"CREATE PROCEDURE p() lbl: LOOP LEAVE lbl; END LOOP lbl2":                                                                "End-label lbl2 without match",
		"CREATE PROCEDURE p() BEGIN RETURN 1; END":                                                                               "RETURN is only allowed in a FUNCTION",
		"CREATE FUNCTION f() RETURNS INT BEGIN END":                                                                              "No RETURN found in FUNCTION cobaltdb.f",
		"CREATE FUNCTION f() RETURNS INT BEGIN SELECT 1; RETURN 1; END":                                                          "Not allowed to return a result set from a function",
		"CREATE PROCEDURE p() BEGIN FETCH nope INTO @x; END":                                                                     "Undefined CURSOR: nope",
		"CREATE PROCEDURE p() BEGIN DECLARE c CURSOR FOR SELECT 1; DECLARE c CURSOR FOR SELECT 2; END":                           "Duplicate cursor: c",
		"CREATE PROCEDURE p() BEGIN DECLARE CONTINUE HANDLER FOR 1062 SET @x = 1; DECLARE EXIT HANDLER FOR 1062 SET @x = 2; END": "Duplicate handler declared in the same block",
		"CREATE PROCEDURE p() BEGIN DECLARE e CONDITION FOR 1062; DECLARE e CONDITION FOR 1063; END":                             "Duplicate condition: e",
		"CREATE PROCEDURE p() BEGIN DECLARE CONTINUE HANDLER FOR nope SET @x = 1; END":                                           "Undefined CONDITION: nope",
		"CREATE PROCEDURE p() BEGIN DECLARE CONTINUE HANDLER FOR SQLSTATE '00000' SET @x = 1; END":                               "Bad SQLSTATE: '00000'",
	} {
		if _, err := db.Exec(ctx, stmt); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", stmt, err, want)
		}
	}
	execAll(t, db, ctx,
		"CREATE PROCEDURE ok1() BEGIN DECLARE x INT; DECLARE e CONDITION FOR 1062; DECLARE c CURSOR FOR SELECT 1; DECLARE CONTINUE HANDLER FOR e SET x = 1; BEGIN DECLARE x INT; END; l: LOOP LEAVE l; END LOOP l; END",
		"CREATE FUNCTION ok2(a INT) RETURNS INT DETERMINISTIC BEGIN DECLARE r INT; SELECT a INTO r; RETURN r; END",
		"CREATE PROCEDURE fetch2() BEGIN DECLARE x INT; DECLARE c CURSOR FOR SELECT 1, 2; OPEN c; FETCH c INTO x; END",
		"CREATE PROCEDURE out1(OUT a INT) SET a = 1")
	for stmt, want := range map[string]string{
		"CALL fetch2()":                   "Incorrect number of FETCH variables",
		"CALL out1(1)":                    "OUT or INOUT argument 1 for routine cobaltdb.out1 is not a variable",
		"CREATE PROCEDURE ok1() SELECT 1": "PROCEDURE ok1 already exists",
	} {
		if _, err := db.Exec(ctx, stmt); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", stmt, err, want)
		}
	}
}

// Stored functions at run time: a recursive call is 1424, falling off the
// end of the body 1321, a RETURNS ENUM value outside its members 1265;
// ENUM types keep their quoted members (ENUM(a,b) lost them).
func TestStoredFunctionRuntimeErrors(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE FUNCTION fact(n INT) RETURNS INT DETERMINISTIC RETURN IF(n <= 1, 1, n * fact(n - 1))",
		"CREATE FUNCTION nret(x INT) RETURNS INT DETERMINISTIC BEGIN IF x > 0 THEN RETURN 1; END IF; END",
		"CREATE FUNCTION en(x VARCHAR(5)) RETURNS ENUM('a','b') DETERMINISTIC RETURN x",
		"CREATE FUNCTION cs(x ENUM('a','b')) RETURNS VARCHAR(3) CHARSET latin1 DETERMINISTIC RETURN x")
	for q, want := range map[string]string{
		"SELECT fact(5)": "Recursive stored functions and triggers are not allowed.",
		"SELECT nret(0)": "FUNCTION nret ended without RETURN",
		"SELECT en('c')": "Data truncated for column 'return'",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", q, err, want)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT nret(1), en('B'), cs('a')"); got != "1,b,a" {
		t.Errorf("values: %q", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT ORDINAL_POSITION, DTD_IDENTIFIER, CHARACTER_SET_NAME FROM information_schema.PARAMETERS WHERE SPECIFIC_NAME = 'cs' ORDER BY ORDINAL_POSITION"); got != "0,varchar(3),latin1 1,enum('a','b'),utf8mb4" {
		t.Errorf("PARAMETERS: %q", got)
	}
}

// EXECUTE of a prepared SELECT in a procedure is a result set of the
// CALL, and each body statement starts a new diagnostics area: the CALL
// reports the warnings of its last statement only.
func TestProcedureExecuteAndWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE PROCEDURE px(n INT) BEGIN SET @n = n; PREPARE s FROM 'SELECT ? + 1'; EXECUTE s USING @n; DEALLOCATE PREPARE s; END",
		"CREATE PROCEDURE pw1() BEGIN SIGNAL SQLSTATE '01000' SET MESSAGE_TEXT = 'warn'; SET @x = 1; END",
		"CREATE PROCEDURE pw2() BEGIN SET @x = 1; SIGNAL SQLSTATE '01000' SET MESSAGE_TEXT = 'warn'; END")
	if got := queryRowsText(t, db, ctx, "CALL px(4)"); got != "5" {
		t.Errorf("CALL px(4): %q", got)
	}
	for call, want := range map[string]string{"CALL pw1()": "", "CALL pw2()": "warn"} {
		execAll(t, db, ctx, call)
		if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); (want == "") != (got == "") || !strings.Contains(got, want) {
			t.Errorf("%s: warnings %q, want %q", call, got, want)
		}
	}
}
