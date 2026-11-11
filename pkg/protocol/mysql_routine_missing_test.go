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

// TestStatementErrorTexts pins MySQL's codes and texts for a scalar
// subquery returning several rows (1242) and an unknown ORDER BY column of
// a limited DELETE/UPDATE and an unknown UPDATE ... SET column (1054; the
// latter was sent as 1072 "Key column ... doesn't exist").
func TestStatementErrorTexts(t *testing.T) {
	for _, tc := range []struct {
		msg  string
		code uint16
		want string
	}{
		{"WHERE evaluation error: scalar subquery returned 3 rows instead of 1", 1242, "Subquery returns more than 1 row"},
		{"column not found in ORDER BY: x", 1054, "Unknown column 'x' in 'order clause'"},
		{"Unknown column 'nosuch' in 'field list'", 1054, "Unknown column 'nosuch' in 'field list'"},
	} {
		code := mysqlErrorCode(errors.New(tc.msg))
		if code != tc.code {
			t.Errorf("%s: code %d, want %d", tc.msg, code, tc.code)
		}
		if got := mysqlStandardMessage(code, tc.msg, "db"); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.msg, got, tc.want)
		}
	}
}

// TestCheckOptionErrorText pins MySQL's 1369 text: the view qualified by
// the database.
func TestCheckOptionErrorText(t *testing.T) {
	msg := "CHECK OPTION failed 'v1'"
	code := mysqlErrorCode(errors.New(msg))
	if code != 1369 {
		t.Fatalf("code %d", code)
	}
	if got := mysqlStandardMessage(code, msg, "db"); got != "CHECK OPTION failed 'db.v1'" {
		t.Errorf("%q", got)
	}
}
