package catalog

import (
	"math"
	"math/rand"
	"strconv"
	"strings"
	"testing"
)

// decimalPlaces must agree with the shortest decimal form strconv prints
// (for values whose decimal units fit float64's exact integer range).
func TestDecimalPlacesMatchesShortestForm(t *testing.T) {
	want := func(f float64) (int, bool) {
		if f == math.Trunc(f) {
			return 0, true
		}
		s := strconv.FormatFloat(f, 'f', -1, 64)
		n := len(s) - strings.IndexByte(s, '.') - 1
		// Past 2^53 units the scaled value is not exact: treated as a DOUBLE.
		return n, n <= maxExactDecimals && math.Abs(f)*math.Pow10(n) < 1<<53
	}
	r := rand.New(rand.NewSource(1))
	values := []float64{0.1, 0.2, 0.3, 1.1, 19.99, 1.005, -0.07, 123456.789, 0.000001, 1e-15, 1e-16, 1.0 / 3, 2.0 / 3, 0.30000000000000004, 4503599627370495.5, 99999999999.99}
	for i := 0; i < 20000; i++ {
		digits := r.Intn(16)
		v := float64(r.Int63n(1_000_000_000_000)) / math.Pow10(digits)
		if r.Intn(2) == 0 {
			v = -v
		}
		values = append(values, v, r.Float64()*1000)
	}
	for _, f := range values {
		gotN, gotOK := decimalPlaces(f)
		wantN, wantOK := want(f)
		if gotOK != wantOK || (gotOK && gotN != wantN) {
			t.Fatalf("decimalPlaces(%v) = %d,%v; shortest form %s gives %d,%v", f, gotN, gotOK, strconv.FormatFloat(f, 'f', -1, 64), wantN, wantOK)
		}
	}
}
