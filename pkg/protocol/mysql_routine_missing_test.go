package protocol

import (
	"errors"
	"testing"
)

// TestMissingRoutineMessages pins MySQL's 1305 text for a missing procedure
// and a missing stored function: the catalog keys functions as
// "function:name", which leaked into "PROCEDURE db.function:f".
func TestMissingRoutineMessages(t *testing.T) {
	for _, tc := range []struct{ msg, want string }{
		{"procedure p not found", "PROCEDURE db.p does not exist"},
		{"procedure function:f not found", "FUNCTION db.f does not exist"},
	} {
		code := mysqlErrorCode(errors.New(tc.msg))
		if code != 1305 {
			t.Errorf("%s: code %d", tc.msg, code)
		}
		if got := mysqlStandardMessage(code, tc.msg, "db"); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.msg, got, tc.want)
		}
	}
}
