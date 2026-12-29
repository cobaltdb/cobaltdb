package protocol

import (
	"errors"
	"testing"
)

// The errors a SET of lc_time_names, sql_mode or a character set or
// collation variable gives carry MySQL's codes and SQLSTATEs.
func TestMySQLSetValueErrorCodes(t *testing.T) {
	for _, c := range []struct {
		msg   string
		code  uint16
		state string
	}{
		{"Unknown locale: 'xx'", 1649, "HY000"},
		{"Incorrect argument type to variable 'sql_mode'", 1232, "42000"},
		{"sql_mode=0x00000100 is not supported.", 3899, "HY000"},
		{"Unknown collation: '999'", 1273, "HY000"},
		{"Unknown character set: '999'", 1115, "42000"},
		{"Variable 'sql_mode' can't be set to the value of '-1'", 1231, "42000"},
		{"Unknown storage engine 'nope'", 1286, "42000"},
		{"parse error: Window name 'w' is not defined.", 3579, "HY000"},
		{"parse error: There is a circularity in the window dependency graph.", 3580, "HY000"},
		{"parse error: A window which depends on another cannot define partitioning.", 3581, "HY000"},
		{"parse error: Window 'v' has a frame definition, so cannot be referenced by another window.", 3582, "HY000"},
		{"parse error: Window '<unnamed window>' cannot inherit 'v' since both contain an ORDER BY clause.", 3583, "HY000"},
		{"parse error: Window 'w' is defined twice.", 3591, "HY000"},
		{"parse error: Unresolved table name `nope` in locking clause.", 3568, "HY000"},
		{"parse error: Table `se` appears in multiple locking clauses.", 3569, "HY000"},
		{"Expression #1 of ORDER BY clause is not in SELECT list, references column 'db.t.b' which is not in SELECT list; this is incompatible with DISTINCT", 3065, "HY000"},
		{"REPLACE DELAYED is no longer supported. The statement was converted to REPLACE.", 3005, "HY000"},
		{"Column 'a' cannot be part of FULLTEXT index", 1283, "HY000"},
		{"Using storage engine InnoDB for table 't'", 1266, "HY000"},
	} {
		err := errors.New(c.msg)
		if code := mysqlErrorCode(err); code != c.code {
			t.Errorf("mysqlErrorCode(%q) = %d, want %d", c.msg, code, c.code)
		}
		if state := mysqlSQLState(c.code); state != c.state {
			t.Errorf("mysqlSQLState(%d) = %q, want %q", c.code, state, c.state)
		}
	}
}
