package catalog

import (
	"fmt"
	"math"
	"testing"
)

func TestRegressionF113(t *testing.T) {
	check := func(i int) (bool, string) {
		a := [][]float64{{3, 4}, {1e200}, {1e-200}, {3e200, 4e200}}[i]
		want := []float64{5, 1e200, 1e-200, 5e200}[i]
		got := l2Distance(a, make([]float64, len(a)))
		return math.Abs(got/want-1) < 1e-14, fmt.Sprintf("want %g got %g", want, got)
	}
	for i := 0; i < 4; i++ {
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
