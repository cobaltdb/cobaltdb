package query

import (
	"math/big"
	"math/rand"
	"strconv"
	"testing"
)

// TestFastDecimalQuotientMatchesExact checks the 128-bit path against the
// exact one over random operands.
func TestFastDecimalQuotientMatchesExact(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 200000; i++ {
		fa, fb := rng.Intn(7), rng.Intn(5)
		a := rng.Int63n(2_000_000_000) - 1_000_000_000
		b := rng.Int63n(20_000_000) - 10_000_000
		if b == 0 {
			continue
		}
		var left, right interface{} = a, b
		if fa > 0 {
			left, _ = strconv.ParseFloat(new(big.Rat).SetFrac64(a, int64(pow10Uint[fa])).FloatString(fa), 64)
		}
		if fb > 0 {
			right, _ = strconv.ParseFloat(new(big.Rat).SetFrac64(b, int64(pow10Uint[fb])).FloatString(fb), 64)
		}
		frac := divisionFrac(fa, fb)
		got, ok := fastDecimalQuotient(left, right, fa, fb, frac)
		if !ok {
			continue
		}
		ra, _ := exactOperandRat(left, fa)
		rb, _ := exactOperandRat(right, fb)
		want := ExactFraction(truncateRat(new(big.Rat).Quo(ra, rb), frac))
		if got != want {
			t.Fatalf("%v/%v (fa=%d fb=%d): fast %v, exact %v", left, right, fa, fb, got, want)
		}
	}
}
