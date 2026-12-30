package catalog

import (
	"fmt"
	"testing"
)

func TestRegressionF31(t *testing.T) {
	for i, paths := range [][]string{{"$"}, {"$", "$"}, {"$", "$.a"}, {"$", "$", "$"}} {
		args := []any{`{"a":"x"}`, "all", "x", nil}
		for _, p := range paths {
			args = append(args, p)
		}
		got, err := jsonSearchHandler(args)
		if err != nil {
			t.Fatal(err)
		}
		want := `"$.a"`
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
