package catalog

import (
	"fmt"
	"math"
	"testing"
)

func TestRegressionF114(t *testing.T) {
	check := func(i int) (bool, string) {
		a := [][]float64{{1}, {1e200}, {1e-200}, {1e200, 0}, {0, 0}}[i]
		b := append([]float64(nil), a...)
		want := 1.0
		if i == 3 {
			b = []float64{-1e200, 0}
			want = -1
		}
		if i == 4 {
			want = 0
		}
		got := cosineSimilarity(a, b)
		return !math.IsNaN(got) && math.Abs(got-want) < 1e-14, fmt.Sprintf("want %g got %g", want, got)
	}
	for i := 0; i < 5; i++ {
		ok, actual := check(i)
		fmt.Println("EXPECTED: true ACTUAL:", ok, actual)
		if !ok {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
