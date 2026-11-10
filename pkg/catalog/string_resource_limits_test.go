package catalog

import (
	"math"
	"strings"
	"testing"
)

// String functions never allocate past maxStringResultLen. REPEAT, LPAD,
// RPAD and SPACE answer NULL past it, as MySQL does past
// max_allowed_packet; ZEROBLOB fails.
func TestStringAllocationFunctionsRejectUnsafeSizes(t *testing.T) {
	nullCases := []struct {
		name string
		res  funcResult
	}{
		{"repeat infinite count", evalStringRepeat([]interface{}{"x", math.Inf(1)})},
		{"repeat oversized count", evalStringRepeat([]interface{}{"xx", float64(maxStringResultLen)})},
		{"lpad infinite target", evalStringLPad([]interface{}{"x", math.Inf(1), "0"})},
		{"rpad NaN target", evalStringRPad([]interface{}{"x", math.NaN(), "0"})},
	}
	for _, tt := range nullCases {
		if tt.res.err != nil || tt.res.val != nil {
			t.Errorf("%s: got %v, %v; want NULL", tt.name, tt.res.val, tt.res.err)
		}
	}
	if v, err := scalarFunctionHandlers["SPACE"]([]interface{}{float64(maxStringResultLen) + 1}); err != nil || v != nil {
		t.Errorf("SPACE past the limit: %v, %v; want NULL", v, err)
	}
	_, err := scalarFunctionHandlers["ZEROBLOB"]([]interface{}{math.Inf(1)})
	if err == nil || !strings.Contains(err.Error(), "exceeds maximum allowed size") {
		t.Fatalf("ZEROBLOB: expected size limit error, got %v", err)
	}
}
