package protocol

import (
	"errors"
	"testing"
)

// An invalid logarithm argument is MySQL's 3020 with SQLSTATE 2201E.
func TestInvalidLogarithmCode(t *testing.T) {
	err := errors.New("Invalid argument for logarithm")
	if code, msg := mysqlErrorText(err, "db"); code != 3020 || msg != "Invalid argument for logarithm" {
		t.Errorf("got %d %q, want 3020 Invalid argument for logarithm", code, msg)
	}
	if mysqlSQLStates[3020] != "2201E" {
		t.Errorf("SQLSTATE of 3020 = %q, want 2201E", mysqlSQLStates[3020])
	}
}
