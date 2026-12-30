package cache

import (
	"fmt"
	"testing"
)

type regressionPair40 struct{ A, B string }

func TestRegressionF40(t *testing.T) {
	for i := 0; i < 4; i++ {
		c := New(nil)
		var a, b any = int64(1), int64(2)
		if i > 0 {
			a = regressionPair40{"a b", "c"}
			b = regressionPair40{"a", "b c"}
		}
		if i == 2 {
			a = []any{a}
			b = []any{b}
		}
		if i == 3 {
			a = map[string]any{"arg": a}
			b = map[string]any{"arg": b}
		}
		c.Set("SELECT ?", []any{a}, []string{"v"}, [][]any{{"first"}}, nil)
		if i == 0 {
			if _, hit := c.Get("SELECT ?", []any{a}); !hit {
				t.Fatal("control setup miss")
			}
		}
		_, hit := c.Get("SELECT ?", []any{b})
		c.Close()
		fmt.Println("EXPECTED:", false, "ACTUAL:", hit)
		if hit {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
