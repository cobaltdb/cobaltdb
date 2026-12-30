package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF129(t *testing.T) {
	check := func(i int) (bool, string) {
		formats := []string{"%+d", "%+x", "% o", "%+#06x"}
		values := []int64{7, 7, 8, 7}
		wants := []string{"+7", "7", "10", "0x0007"}
		r := evalStringPrintf([]interface{}{formats[i], values[i]})
		return r.err == nil && r.val == wants[i], fmt.Sprintf("want %q got %v err %v", wants[i], r.val, r.err)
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
