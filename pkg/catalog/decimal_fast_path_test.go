package catalog

import (
	"reflect"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// TestDecimalFastPathsMatchRatPaths checks that roundToDeclScale and
// exactScale, which read a canonical Decimal's scale from its text, give
// what the big.Rat round trip gives.
func TestDecimalFastPathsMatchRatPaths(t *testing.T) {
	values := []query.Decimal{
		"123123456789012345.67", "-123123456789012345.6", "1234567890123456789",
		"0.1234567890123456789", "-0.0000000000000000012", "12345678901234567.89",
		"1.50", "+12345678901234567.8", "0012345678901234567.8", "1e20", "abc",
	}
	for _, d := range values {
		for scale := 0; scale <= 20; scale++ {
			got := roundToDeclScale(d, scale)
			want := query.ExactFraction(query.RoundRat(d.Rat(), scale))
			if !reflect.DeepEqual(got, want) {
				t.Errorf("roundToDeclScale(%q, %d) = %#v, want %#v", d, scale, got, want)
			}
		}
		r, ok := exactRat(d)
		if !ok {
			continue
		}
		if got, want := exactScale(d, r), ratDecimals(r); got != want {
			t.Errorf("exactScale(%q) = %d, want %d", d, got, want)
		}
	}
}
