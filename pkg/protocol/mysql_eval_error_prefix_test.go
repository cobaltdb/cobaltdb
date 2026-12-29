package protocol

import (
	"errors"
	"fmt"
	"testing"
)

// WHERE, GROUP BY and aggregate argument errors reach the client with
// the expression's own message, as MySQL sends them: the engine's
// wrappers named the clause ("failed to evaluate aggregate expression in
// table t: BIGINT UNSIGNED value is out of range in ...").
func TestEvaluationWrappersAreNotSent(t *testing.T) {
	inner := errors.New("BIGINT UNSIGNED value is out of range in '(`u` - 1)'")
	for _, wrap := range []string{
		"failed to evaluate aggregate expression in table q1: %w",
		"group by: failed to evaluate WHERE in table q1: %w",
		"group by: failed to evaluate GROUP BY expression in table q1: %w",
		"failed to evaluate SUM argument: %w",
		"WHERE evaluation error: %w",
		"failed to evaluate ON UPDATE for column 'c': %w",
	} {
		code, msg := mysqlErrorText(fmt.Errorf(wrap, inner), "")
		if code != 1690 || msg != inner.Error() {
			t.Errorf("%s: got %d %q", wrap, code, msg)
		}
	}
}
