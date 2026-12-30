package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF132(t *testing.T) {
	check := func(i int) (bool, string) {
		formats := []string{"%s", "%s", "%q", "%d", "%.2f"}
		var arg interface{} = ""
		if i > 0 {
			arg = nil
		}
		wants := []string{"", "", "(NULL)", "0", "0.00"}
		r := evalStringPrintf([]interface{}{formats[i], arg})
		return r.err == nil && r.val == wants[i], fmt.Sprintf("want %q got %v", wants[i], r.val)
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
