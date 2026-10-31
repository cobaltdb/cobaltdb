package protocol

import (
	"errors"
	"testing"
)

// Duplicate-key errors went out as "UNIQUE constraint failed: code";
// clients read the key name from MySQL's wording (Prisma's P2002 target).
func TestMySQLDuplicateEntryMessage(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"UNIQUE constraint failed: code (duplicate value 'm')", "Duplicate entry 'm' for key 'code'"},
		{"UNIQUE constraint failed: duplicate primary key value '7'", "Duplicate entry '7' for key 'PRIMARY'"},
		{"UNIQUE constraint failed: duplicate value 'x' in index users_email", "Duplicate entry 'x' for key 'users_email'"},
		{"commit conflict: UNIQUE constraint failed: index users_email", "Duplicate entry '' for key 'users_email'"},
		{"duplicate entry '3' for key 'PRIMARY'", "Duplicate entry '3' for key 'PRIMARY'"},
		{"Duplicate entry 'a' for key 't.k'", "Duplicate entry 'a' for key 't.k'"},
	} {
		if got := mysqlDuplicateEntryMessage(tc.in); got != tc.want {
			t.Errorf("%q -> %q, want %q", tc.in, got, tc.want)
		}
	}
}

// Errors the engine words like MySQL get MySQL's codes: integer overflow
// (1690), an invalid ENUM value (1265), a negative UNSIGNED value (1264).
func TestMySQLErrorCodesForTypeErrors(t *testing.T) {
	for _, tc := range []struct {
		msg   string
		code  uint16
		state string
	}{
		{"BIGINT value is out of range in '(9223372036854775807 + 1)'", 1690, "22003"},
		{"column 's': Data truncated for column 's'", 1265, "01000"},
		{"Out of range value for column 'u'", 1264, "22003"},
		{"Operand should contain 2 column(s)", 1241, "21000"},
		{"Column 'a' has a generated column dependency.", 3108, "HY000"},
		{"Duplicate key name 'uq'", 1061, "42000"},
		{"Unknown table 'nope': table not found", 1051, "42S02"},
		{"Key 'nope' doesn't exist in table 'ri'", 1176, "42000"},
		{"Cannot truncate a table referenced in a foreign key constraint (`tc`, CONSTRAINT `fk`)", 1701, "42000"},
	} {
		code := mysqlErrorCode(errors.New(tc.msg))
		if code != tc.code || mysqlSQLState(code) != tc.state {
			t.Errorf("%q -> %d/%s, want %d/%s", tc.msg, code, mysqlSQLState(code), tc.code, tc.state)
		}
	}
}

func TestMySQLNotNullMessage(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"NOT NULL constraint failed: column 'qty' cannot be null", "Column 'qty' cannot be null"},
		{"Column 'qty' cannot be null", "Column 'qty' cannot be null"},
		{"NOT NULL constraint failed", "NOT NULL constraint failed"},
	} {
		if got := mysqlNotNullMessage(tc.in); got != tc.want {
			t.Errorf("%q -> %q, want %q", tc.in, got, tc.want)
		}
	}
	if code := mysqlErrorCode(errors.New("NOT NULL constraint failed: column 'qty' cannot be null")); code != 1048 {
		t.Errorf("code %d, want 1048", code)
	}
}
