package protocol

import (
	"errors"
	"testing"
)

// A primary key column declared NULL is MySQL's 1171 with SQLSTATE 42000.
func TestMySQLPrimaryKeyNullCode(t *testing.T) {
	code := mysqlErrorCode(errors.New("All parts of a PRIMARY KEY must be NOT NULL; if you need NULL in a key, use UNIQUE instead"))
	if code != 1171 || mysqlSQLState(code) != "42000" {
		t.Errorf("got %d/%s, want 1171/42000", code, mysqlSQLState(code))
	}
}
