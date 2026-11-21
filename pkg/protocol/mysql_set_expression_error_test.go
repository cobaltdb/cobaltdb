package protocol

import (
	"errors"
	"fmt"
	"testing"
)

// TestSetExpressionErrorText pins MySQL's text for an error in an UPDATE's
// SET expression: the expression's own message, without the engine's
// "failed to evaluate SET expression for column" prefix.
func TestSetExpressionErrorText(t *testing.T) {
	inner := errors.New("BIGINT UNSIGNED value is out of range in '(`qty` - 1)'")
	err := fmt.Errorf("failed to evaluate SET expression for column 'qty': %w", inner)
	code, msg := mysqlErrorText(err, "db")
	if code != 1690 || msg != inner.Error() {
		t.Errorf("got %d %q, want 1690 %q", code, msg, inner.Error())
	}
}
