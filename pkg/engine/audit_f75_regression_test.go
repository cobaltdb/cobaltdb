package engine

import (
	"fmt"
	"math"
	"testing"
)

func TestRegressionF75(t *testing.T) {
	check := func(i int) bool {
		value := []float64{1.25, 1e40, -1e40, float64(math.MaxFloat32), math.Inf(1), math.NaN()}[i]
		rows := NewRows([]string{"v"}, [][]any{{value}})
		defer rows.Close()
		if !rows.Next() {
			t.Fatal("setup")
		}
		dest := float32(7)
		err := rows.Scan(&dest)
		wantError := math.IsInf(float64(float32(value)), 0) && !math.IsInf(value, 0)
		safe := false
		if wantError {
			safe = err != nil && dest == 7
		} else {
			safe = err == nil && (dest == float32(value) || math.IsNaN(value) && math.IsNaN(float64(dest)))
		}
		fmt.Println("VALUE:", value, "ERROR:", err, "DEST:", dest)
		return safe
	}
	failed := false
	for i := 0; i < 6; i++ {
		got := check(i)
		fmt.Println("EXPECTED:", true, "ACTUAL:", got)
		if !got {
			if i == 0 {
				t.Fatal("control failed")
			}
			failed = true
		}
	}
	if failed {
		t.Fatal("PROBLEM CONFIRMED")
	}
	fmt.Println("FIX VERIFIED")
}
