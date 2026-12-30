package catalog

import (
	"fmt"
	"math"
	"testing"
)

func TestRegressionF130(t *testing.T) {
	check := func(i int) (bool, string) {
		values := []int64{7, 9007199254740993, math.MaxInt64, -9007199254740993}
		want := fmt.Sprint(values[i])
		r := evalStringPrintf([]interface{}{"%d", values[i]})
		return r.err == nil && r.val == want, fmt.Sprintf("want %s got %v", want, r.val)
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
