package catalog

import (
	"math"
	"math/rand"
	"testing"
)

// TestPreciseTrigMatchesBigFloat checks the double-double SIN/COS/TAN
// against the 256-bit series (preciseCosSin) over random arguments.
func TestPreciseTrigMatchesBigFloat(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 3000; i++ {
		var a float64
		switch i % 3 {
		case 0:
			a = (rng.Float64() - 0.5) * 20
		case 1:
			a = (rng.Float64() - 0.5) * 2e5
		default:
			a = rng.NormFloat64() * 1e-3
		}
		wc, ws := preciseCosSin(a)
		if got := preciseSin(a); got != ws {
			t.Fatalf("sin(%v) = %v, want %v", a, got, ws)
		}
		if got := preciseCos(a); got != wc {
			t.Fatalf("cos(%v) = %v, want %v", a, got, wc)
		}
	}
	// MySQL 8.4 (glibc) values Go's math.Tan misses by one unit.
	for a, want := range map[float64]float64{1: 1.5574077246549023, 10: 0.6483608274590866, 100: -0.5872139151569291} {
		if got := preciseTan(a); got != want {
			t.Errorf("tan(%v) = %v, want %v", a, got, want)
		}
	}
	if got := preciseSin(math.Inf(1)); !math.IsNaN(got) {
		t.Errorf("sin(+Inf) = %v, want NaN", got)
	}
}

func BenchmarkPreciseSin(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = preciseSin(float64(i) * 0.37)
	}
}
