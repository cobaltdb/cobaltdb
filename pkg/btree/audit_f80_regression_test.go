package btree

import (
	"fmt"
	"testing"
)

func TestRegressionF80(t *testing.T) {
	check := func(i int) (string, string) {
		tree := NewTransientBTree(nil)
		if e := tree.Put([]byte("k"), []byte("v")); e != nil {
			t.Fatal(e)
		}
		it, e := tree.Scan(nil, nil)
		if e != nil {
			t.Fatal(e)
		}
		defer it.Close()
		if i > 0 {
			for {
				k, _, e := it.Next()
				if e != nil {
					t.Fatal(e)
				}
				if k == nil {
					break
				}
			}
		}
		if i == 2 {
			it.First()
		}
		got := it.First() && it.Valid()
		if got {
			k, v, e := it.Next()
			got = e == nil && string(k) == "k" && string(v) == "v"
		}
		if i == 3 {
			it.First()
			got = got && it.HasNext()
		}
		return fmt.Sprint(got), "true"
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
