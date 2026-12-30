package metrics

import (
	"fmt"
	"testing"
)

func TestRegressionF33(t *testing.T) {
	check := func(i int) (string, string) {
		buckets := [][]float64{{1, 2}, {1, 1, 2}, {1, 2, 1}, {1, 1, 1}}[i]
		h := NewHistogram("h", "", nil, buckets)
		h.Observe(0.5)
		s := h.GetSnapshot()
		return fmt.Sprint(s.Buckets["1.00"]), fmt.Sprint(s.Count)
	}
	for i := 0; i < 4; i++ {
		got, want := check(i)
		fmt.Println("EXPECTED:", want, "ACTUAL:", got)
		if got != want {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
