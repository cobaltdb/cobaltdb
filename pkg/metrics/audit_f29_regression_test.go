package metrics

import (
	"fmt"
	"testing"
	"time"
)

func TestRegressionF29(t *testing.T) {
	for i, d := range []time.Duration{time.Second, time.Duration(1<<63 - 1), 0, time.Duration(1 << 62)} {
		s := NewSlowQueryLog(true, 0, 10, "")
		s.Log("a", d, 0, 0)
		s.Log("b", d, 0, 0)
		n, got := s.GetStats()
		s.Close()
		if n != 2 {
			t.Fatal("setup failed")
		}
		fmt.Println("EXPECTED:", d, "ACTUAL:", got)
		if got != d {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
