package query

import (
	"fmt"
	"testing"
)

func TestRegressionF48(t *testing.T) {
	checks := map[string]func(string) bool{
		"comparison": func(s string) bool { _, ok := decodeJSONForCompare(s); return ok },
		"layout": func(s string) bool {
			v := "[1]"
			if s == "1" {
				return MySQLJSONLayout(v) == v
			}
			v += s
			return MySQLJSONLayout(v) != v
		},
	}
	failed := false
	for name, check := range checks {
		if !check("1") {
			t.Fatal(name, "control failed")
		}
		for _, input := range []string{"1]", "1}", "{}]", "[]}", "1 2"} {
			got := check(input)
			fmt.Println(name, input, "EXPECTED:", false, "ACTUAL:", got)
			if got {
				failed = true
			}
		}
	}
	if failed {
		t.Fatal("PROBLEM CONFIRMED")
	}
	fmt.Println("FIX VERIFIED")
}
