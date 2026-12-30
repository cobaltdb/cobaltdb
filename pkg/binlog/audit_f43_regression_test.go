package binlog

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestRegressionF43(t *testing.T) {
	check := func(i int) (string, string) {
		w, e := OpenWriter(Config{Dir: t.TempDir()})
		if e != nil {
			t.Fatal(e)
		}
		defer w.Close()
		n := []int{255, 256, 257, 300}[i]
		start := w.CurrentPosition()
		_, e = w.WriteQuery(strings.Repeat("x", n), "SELECT 1", time.Unix(1, 0))
		if i == 0 {
			return fmt.Sprint(e == nil && w.CurrentPosition() > start), "true"
		}
		return fmt.Sprint(e != nil && w.CurrentPosition() == start), "true"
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
