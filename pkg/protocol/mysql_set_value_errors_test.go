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
