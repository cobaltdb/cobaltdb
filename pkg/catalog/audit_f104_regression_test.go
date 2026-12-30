package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF104(t *testing.T) {
	check := func(i int) (string, string) {
		path := []string{"$[2]", "$[last]", "$[last-1]", "$.a[last-0]"}[i]
		doc := "[1,2,3]"
		want := "[1,2]"
		if i == 2 {
			want = "[1,3]"
		}
		if i == 3 {
			doc = "{\"a\":[1,2,3]}"
			want = "{\"a\":[1,2]}"
		}
		got, e := JSONRemove(doc, path)
		if e != nil {
			return e.Error(), want
		}
		return got, want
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
