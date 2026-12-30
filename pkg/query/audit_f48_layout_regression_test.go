package query

import (
	"fmt"
	"testing"
)

func TestRegressionF48Layout(t *testing.T) {
	for i, s := range []string{"[1]", "[1]]", "[1]}", "[1] ]"} {
		got := MySQLJSONLayout(s)
		fmt.Println("EXPECTED:", s, "ACTUAL:", got)
		if got != s {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
