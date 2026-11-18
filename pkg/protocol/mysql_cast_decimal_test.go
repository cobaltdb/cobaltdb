package protocol

import (
	"errors"
	"testing"
)

// TestCastDecimalErrorsAreNotSyntaxErrors pins the codes of the parser's
// CAST ... AS DECIMAL(M,D) checks: 1425/1426/1427 with MySQL's message, not
// 1064 "parse error: ...".
func TestCastDecimalErrorsAreNotSyntaxErrors(t *testing.T) {
	for msg, code := range map[string]uint16{
		"parse error: Too big scale 35 specified for column '1/3'. Maximum is 30.":              1425,
		"parse error: Too-big precision 70 specified for '1'. Maximum is 65.":                   1426,
		"parse error: For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column '').": 1427,
	} {
		got, text := mysqlErrorText(errors.New(msg), "d")
		if got != code || text != msg[len("parse error: "):] {
			t.Errorf("%q -> %d %q, want %d", msg, got, text, code)
		}
	}
}
