package protocol

import (
	"errors"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// TestNativeFunctionAccessAndGeneratedOrderCodes pins MySQL's 3566 for a
// data dictionary function a statement calls (also behind CREATE VIEW's
// prefix) and 3107 for a generated column reading a later one.
func TestNativeFunctionAccessAndGeneratedOrderCodes(t *testing.T) {
	internal := &query.InternalFunctionError{Name: "can_access_column"}
	for _, c := range []struct {
		err  error
		code uint16
		want string
	}{
		{internal, 3566, "Access to native function 'can_access_column' is rejected."},
		{fmt.Errorf("failed to parse view query: %w", internal), 3566, "Access to native function 'can_access_column' is rejected."},
		{errors.New("Generated column can refer only to generated columns defined prior to it."), 3107, "Generated column can refer only to generated columns defined prior to it."},
	} {
		code, got := mysqlErrorText(c.err, "d")
		if code != c.code || got != c.want {
			t.Errorf("%v -> %d %q, want %d %q", c.err, code, got, c.code, c.want)
		}
	}
}
