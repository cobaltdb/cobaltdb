package protocol

import (
	"errors"
	"testing"
)

func TestMySQLErrorUnknownSystemVariable1193(t *testing.T) {
	err := errors.New("Unknown system variable 'expire_logs_days'")
	if code := mysqlErrorCode(err); code != 1193 {
		t.Fatalf("mysqlErrorCode(%q) = %d, want 1193", err, code)
	}
	if state := mysqlSQLState(1193); state != "HY000" {
		t.Fatalf("mysqlSQLState(1193) = %q, want HY000", state)
	}
}
