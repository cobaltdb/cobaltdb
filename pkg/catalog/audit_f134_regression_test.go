package catalog

import (
	"fmt"
	"math"
	"testing"
)

func TestRegressionF134(t *testing.T) {
	check := func(i int) (bool, string) {
		values := [][]interface{}{{float64(-3), float64(3)}, {float64(-1e200), float64(1e200)}, {float64(-1e-200), float64(1e-200)}, {float64(-1e200), float64(1e200)}, {float64(-1e200), float64(1e200)}}
		fn := []string{"STDDEV_POP", "STDDEV_POP", "STDDEV_POP", "STDDEV_SAMP", "VAR_POP"}
		wants := []float64{3, 1e200, 1e-200, math.Sqrt2 * 1e200, math.Inf(1)}
		v := computeStdevVar(values[i], fn[i], true)
		got, ok := v.(float64)
		want := wants[i]
		good := ok && (got == want || math.Abs(got/want-1) < 1e-14)
		return good, fmt.Sprintf("want %g got %v", want, v)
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
