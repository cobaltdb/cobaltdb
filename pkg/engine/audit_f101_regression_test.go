package engine

import (
	"fmt"
	"math"
	"testing"
)

func TestRegressionF101(t *testing.T) {
	check := func(i int) (string, string) {
		var value interface{} = int64(7)
		switch i {
		case 1:
			value = uint64(7)
		case 2:
			value = uint64(math.MaxUint64)
		case 3:
			value = uint32(7)
		case 4:
			value = uint64(math.MaxInt64)
		case 5:
			value = uint64(math.MaxInt64) + 1
		}
		r := NewRows([]string{"v"}, [][]interface{}{{value}})
		defer r.Close()
		if !r.Next() {
			t.Fatal("empty")
		}
		good := false
		if i < 4 {
			var f float64
			e := r.Scan(&f)
			want := float64(7)
			if i == 2 {
				want = float64(uint64(math.MaxUint64))
			}
			good = e == nil && f == want
		} else {
			var n int64 = 17
			e := r.Scan(&n)
			if i == 4 {
				good = e == nil && n == math.MaxInt64
			} else {
				good = e != nil && n == 17
			}
		}
		return fmt.Sprint(good), "true"
	}
	for i := 0; i < 6; i++ {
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
