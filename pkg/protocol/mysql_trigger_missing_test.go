package protocol

import (
	"errors"
	"testing"
)

// DROP TRIGGER of a missing trigger is MySQL's 1360 "Trigger does not
// exist" (SQLSTATE HY000); it went out as 1105.
func TestMySQLErrorCodeMissingTrigger(t *testing.T) {
	err := errors.New("trigger inv_bu not found")
	code := mysqlErrorCode(err)
	if code != 1360 {
		t.Fatalf("code %d, want 1360", code)
	}
	if got := mysqlStandardMessage(code, err.Error(), "db"); got != "Trigger does not exist" {
		t.Fatalf("message %q", got)
	}
	if state := mysqlSQLState(1360); state != "HY000" {
		t.Fatalf("SQLSTATE %s", state)
	}
}
