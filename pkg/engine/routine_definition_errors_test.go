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
