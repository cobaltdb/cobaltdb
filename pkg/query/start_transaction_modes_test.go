package query

import (
	"errors"
	"testing"
)

// TestStartTransactionCharacteristicErrors pins MySQL's 1064 for READ
// ONLY with READ WRITE and for a comma before nothing.
func TestStartTransactionCharacteristicErrors(t *testing.T) {
	for _, q := range []string{"START TRANSACTION READ ONLY, READ WRITE", "START TRANSACTION READ ONLY,"} {
		_, err := Parse(q)
		var se *SyntaxError
		if !errors.As(err, &se) {
			t.Errorf("%s: %v, want a syntax error", q, err)
		}
	}
	for _, q := range []string{"START TRANSACTION READ WRITE, READ WRITE", "START TRANSACTION READ ONLY, WITH CONSISTENT SNAPSHOT"} {
		if _, err := Parse(q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
}
