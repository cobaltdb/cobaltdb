package catalog

import (
	"fmt"
	"math"
	"testing"
)

func TestRegressionF128(t *testing.T) {
	check := func(i int) (bool, string) {
		as := [][]float64{{2, 3}, {1e200, 1e200}, {math.MaxFloat64, math.MaxFloat64, -math.MaxFloat64}, {1e200, 1e200, 1}}
		bs := [][]float64{{4, 5}, {1e200, -1e200}, {1, 1, 1}, {1e200, -1e200, 1}}
		wants := []float64{23, 0, math.MaxFloat64, 1}
		got := innerProduct(as[i], bs[i])
		return got == wants[i], fmt.Sprintf("want %g got %g", wants[i], got)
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
