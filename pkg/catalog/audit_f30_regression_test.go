package catalog

import (
	"fmt"
	"math"
	"testing"
)

func TestRegressionF30(t *testing.T) {
	for i, pos := range []float64{1, math.NaN(), math.Inf(1), math.Inf(-1), 0} {
		got := func() (v any) {
			defer func() {
				if p := recover(); p != nil {
					v = fmt.Sprint(p)
				}
			}()
			r := evalStringLocate([]any{"a", "abc", pos})
			if r.err != nil {
				t.Fatal(r.err)
			}
			return r.val
		}()
		want := int64(1)
		if i > 0 {
			want = 0
		}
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
