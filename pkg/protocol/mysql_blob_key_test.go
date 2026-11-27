package protocol

import (
	"errors"
	"testing"
)

// Keys over whole TEXT/BLOB columns are MySQL's 1170, over JSON 3152.
func TestBlobKeyErrorCodes(t *testing.T) {
	for _, c := range []struct {
		msg  string
		code uint16
	}{
		{"BLOB/TEXT column 't' used in key specification without a key length", 1170},
		{"JSON column 'j' supports indexing only via generated columns on a specified JSON path.", 3152},
	} {
		if code, got := mysqlErrorText(errors.New(c.msg), "db"); code != c.code || got != c.msg {
			t.Errorf("%s: got %d %q", c.msg, code, got)
		}
	}
}
