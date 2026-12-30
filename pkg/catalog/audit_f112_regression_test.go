package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF112(t *testing.T) {
	check := func(i int) (string, string) {
		h := NewHNSWIndex("i", "t", "v", 2)
		if i == 0 {
			if e := h.Insert("k", []float64{1, 2}); e != nil {
				t.Fatal(e)
			}
		}
		q := []float64{1}
		var e error
		if i == 2 {
			_, _, e = h.SearchRange(q, 3)
		} else if i == 3 {
			if e := h.Insert("k", []float64{1, 2}); e != nil {
				t.Fatal(e)
			}
			if e := h.Delete("k"); e != nil {
				t.Fatal(e)
			}
			_, _, e = h.SearchKNN(q, 1)
		} else {
			_, _, e = h.SearchKNN(q, 1)
		}
		return fmt.Sprint(e != nil), "true"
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
