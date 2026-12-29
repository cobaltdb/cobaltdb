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

// Procedure variables keep their declared types where a literal would
// lose them: DATE/TIME/DATETIME read as their numbers, DOUBLE and FLOAT
// as approximate numbers, UNSIGNED integers stay unsigned.
func TestProcedureVariablesKeepTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE PROCEDURE pt() BEGIN DECLARE d DATE DEFAULT '2024-01-02'; DECLARE tm TIME DEFAULT '10:00:00'; DECLARE f DOUBLE DEFAULT 0.1; DECLARE g FLOAT DEFAULT 1.1; SELECT d + 0, tm + 0, f + 0.2, g * 3; END",
		"CREATE PROCEDURE pu() BEGIN DECLARE u INT UNSIGNED DEFAULT 1; SELECT u - 2; END",
		"CREATE PROCEDURE pl() BEGIN DECLARE u INT UNSIGNED DEFAULT 2; SELECT a FROM (SELECT 1 a UNION SELECT 2 UNION SELECT 3) t ORDER BY a LIMIT u; END")
	if got := queryRowsText(t, db, ctx, "CALL pt()"); got != "20240102,100000,0.30000000000000004,3.3000000715255737" {
		t.Errorf("CALL pt(): %q", got)
	}
	if _, err := db.Query(ctx, "CALL pu()"); err == nil || !strings.Contains(err.Error(), "BIGINT UNSIGNED value is out of range") {
		t.Errorf("CALL pu(): %v", err)
	}
	if got := queryRowsText(t, db, ctx, "CALL pl()"); got != "1 2" {
		t.Errorf("CALL pl(): %q", got)
	}
}

// SHOW CREATE PROCEDURE/FUNCTION print MySQL's form: definer, quoted
// name, parameters and body as written, canonical RETURNS type and one
// line per characteristic; the text creates the routine again.
func TestShowCreateRoutineMySQLForm(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"create procedure p2() language sql deterministic contains sql comment 'it''s' modifies sql data select 1",
		"create function f2(s varchar(5) charset latin1) returns varchar(20) charset latin1 collate latin1_bin not deterministic reads sql data sql security definer return s",
		"create function f6() returns int(11) zerofill deterministic return 1")
	for q, want := range map[string]string{
		"SHOW CREATE PROCEDURE p2": "CREATE DEFINER=`root`@`localhost` PROCEDURE `p2`()\n    MODIFIES SQL DATA\n    DETERMINISTIC\n    COMMENT 'it''s'\nselect 1",
		"SHOW CREATE FUNCTION f2":  "CREATE DEFINER=`root`@`localhost` FUNCTION `f2`(s varchar(5) charset latin1) RETURNS varchar(20) CHARSET latin1 COLLATE latin1_bin\n    READS SQL DATA\nreturn s",
		"SHOW CREATE FUNCTION f6":  "CREATE DEFINER=`root`@`localhost` FUNCTION `f6`() RETURNS int(11) unsigned zerofill\n    DETERMINISTIC\nreturn 1",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var got string
		for rows.Next() {
			var name, mode, text, a, b, c interface{}
			if err := rows.Scan(&name, &mode, &text, &a, &b, &c); err != nil {
				t.Fatal(err)
			}
			got = text.(string)
		}
		rows.Close()
		if got != want {
			t.Errorf("%s:\n%q\nwant\n%q", q, got, want)
			continue
		}
		name := strings.Fields(q)[3]
		kind := strings.Fields(q)[2]
		execAll(t, db, ctx, "DROP "+kind+" "+name, got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT f2('ab'), f6()"); got != "ab,1" {
		t.Errorf("recreated functions: %q", got)
	}
}

// SIGNAL, FETCH and handler diagnostics follow MySQL's rules: a condition
// declared for an error number cannot be signalled (1646), an item may be
// set once (1641) to a literal or variable, MYSQL_ERRNO must be 1..65535
// (1231), FETCH checks its variable count before reading (1328) and
// assigns local variables only, and ROW_COUNT is -1 after a failed
// statement.
func TestSignalFetchAndRowCountRules(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE t1 (a INT PRIMARY KEY)")
	for body, want := range map[string]string{
		"BEGIN DECLARE e CONDITION FOR 1062; SIGNAL e; END":                             "can only use a CONDITION defined with SQLSTATE",
		"BEGIN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'a', MESSAGE_TEXT = 'b'; END": "Duplicate condition information item 'MESSAGE_TEXT'",
		"BEGIN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = REPEAT('x', 2); END":          "SIGNAL takes a literal or a variable",
		"BEGIN DECLARE c CURSOR FOR SELECT a FROM t1; FETCH c INTO @x; END":             "FETCH INTO a user variable",
	} {
		if _, err := db.Exec(ctx, "CREATE PROCEDURE bad() "+body); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", body, err, want)
		}
	}
	execAll(t, db, ctx,
		"CREATE PROCEDURE e0() BEGIN SIGNAL SQLSTATE '45000' SET MYSQL_ERRNO = 0; END",
		"CREATE PROCEDURE f2() BEGIN DECLARE x, y INT; DECLARE c CURSOR FOR SELECT a, a FROM t1; OPEN c; FETCH c INTO x; END",
		"CREATE PROCEDURE rc() BEGIN DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN GET DIAGNOSTICS @n = NUMBER, @r = ROW_COUNT; SELECT @n, @r; END; INSERT INTO t1 VALUES (1); INSERT INTO t1 VALUES (1); END")
	if _, err := db.Exec(ctx, "CALL e0()"); err == nil || !strings.Contains(err.Error(), "Variable 'MYSQL_ERRNO' can't be set to the value of '0'") {
		t.Errorf("MYSQL_ERRNO = 0: %v", err)
	}
	if _, err := db.Exec(ctx, "CALL f2()"); err == nil || !strings.Contains(err.Error(), "Incorrect number of FETCH variables") {
		t.Errorf("FETCH of an empty cursor into too few variables: %v", err)
	}
	if got := queryRowsText(t, db, ctx, "CALL rc()"); got != "1,-1" {
		t.Errorf("handler ROW_COUNT: %q", got)
	}
}

// ALTER PROCEDURE/FUNCTION change the characteristics SHOW CREATE and
// ROUTINES report; routine names may be qualified by the database; and
// MySQL's definition checks and notes apply (1330, 1064 for a function
// parameter mode or a name the lexer reads as a function token, notes
// 1304, 1305 and 1585).
func TestRoutineAlterAndNames(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE PROCEDURE ap1() SELECT 1",
		"CREATE FUNCTION af1() RETURNS INT DETERMINISTIC RETURN 1",
		"ALTER PROCEDURE ap1 COMMENT 'hi' SQL SECURITY INVOKER READS SQL DATA",
		"ALTER FUNCTION af1 NO SQL COMMENT 'f'")
	if got := queryRowsText(t, db, ctx, "SELECT ROUTINE_NAME, ROUTINE_COMMENT, SECURITY_TYPE, SQL_DATA_ACCESS, IS_DETERMINISTIC FROM information_schema.ROUTINES ORDER BY 1"); got != "af1,f,DEFINER,NO SQL,YES ap1,hi,INVOKER,READS SQL DATA,NO" {
		t.Errorf("ROUTINES after ALTER: %q", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT cobaltdb.af1()"); got != "1" {
		t.Errorf("qualified function call: %q", got)
	}
	if got := queryRowsText(t, db, ctx, "CALL cobaltdb.ap1()"); got != "1" {
		t.Errorf("qualified CALL: %q", got)
	}
	for q, want := range map[string]string{
		"ALTER PROCEDURE ap1 DETERMINISTIC":                                    "DETERMINISTIC",
		"CREATE PROCEDURE ap2(a INT, A INT) SELECT 1":                          "Duplicate parameter: A",
		"CREATE FUNCTION af2(a INT, a INT) RETURNS INT DETERMINISTIC RETURN 1": "Duplicate parameter: a",
		"CREATE FUNCTION af3(OUT a INT) RETURNS INT DETERMINISTIC RETURN 1":    "takes no OUT",
		"CREATE FUNCTION sum() RETURNS INT DETERMINISTIC RETURN 1":             "no function name",
		"CREATE FUNCTION replace() RETURNS INT DETERMINISTIC RETURN 1":         "no function name",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	execAll(t, db, ctx, "CREATE FUNCTION `sum`() RETURNS INT DETERMINISTIC RETURN 1", "CREATE FUNCTION abs() RETURNS INT DETERMINISTIC RETURN 1")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "This function 'abs' has the same name as a native function") {
		t.Errorf("note 1585: %q", got)
	}
	execAll(t, db, ctx, "CREATE PROCEDURE IF NOT EXISTS ap1() SELECT 2")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "PROCEDURE ap1 already exists") {
		t.Errorf("note 1304: %q", got)
	}
	execAll(t, db, ctx, "DROP EVENT IF EXISTS nope")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "Event nope does not exist") {
		t.Errorf("note 1305: %q", got)
	}
}
