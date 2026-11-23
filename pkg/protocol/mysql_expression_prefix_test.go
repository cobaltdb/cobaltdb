package protocol

import (
	"errors"
	"testing"
)

// INSERT wraps a value expression's error with its column, and INSERT ...
// SELECT with its own prefix; MySQL sends the expression's message alone
// (1690 "DOUBLE value is out of range in '(1e308 * 10)'").
func TestExpressionErrorPrefixesStripped(t *testing.T) {
	const want = "DOUBLE value is out of range in '(1e308 * 10)'"
	for _, msg := range []string{
		"failed to evaluate value for column 'd': " + want,
		"INSERT...SELECT failed: " + want,
		"failed to evaluate SET expression for column 'd': " + want,
	} {
		if got := sanitizeMySQLError(errors.New(msg)); got != want {
			t.Errorf("%q: got %q", msg, got)
		}
	}
}
