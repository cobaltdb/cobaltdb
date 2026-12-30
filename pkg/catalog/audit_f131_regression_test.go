package catalog

import (
	"bytes"
	"fmt"
	"testing"
)

func TestRegressionF131(t *testing.T) {
	check := func(i int) (bool, string) {
		counts := []float64{1, 1e30, -1e30, 2}
		wants := []string{"a", "a,b", "a,b", "a,b"}
		var r funcResult
		var pan interface{}
		func() {
			defer func() { pan = recover() }()
			var handled bool
			r, handled = binaryStringFunction("SUBSTRING_INDEX", []interface{}{[]byte("a,b"), []byte(","), counts[i]})
			if !handled {
				t.Fatal("not handled")
			}
		}()
		got, _ := r.val.([]byte)
		return pan == nil && r.err == nil && bytes.Equal(got, []byte(wants[i])), fmt.Sprintf("want %q got %q panic %v", wants[i], got, pan)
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
