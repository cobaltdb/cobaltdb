package binlog

import (
	"fmt"
	"testing"
)

func TestRegressionF110(t *testing.T) {
	check := func(i int) (string, string) {
		uuid := []string{"11111111-2222-3333-4444-555555555555", "not-a-uuid", "11111111-2222-3333-4444-55555555555g", "11111111-2222-3333-4444-55555555555"}[i]
		s, e := ParseGTIDSet(uuid + ":1")
		good := e == nil && s != nil
		if i > 0 {
			good = e != nil
		}
		return fmt.Sprint(good), "true"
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
