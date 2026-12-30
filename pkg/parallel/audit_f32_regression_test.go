package parallel

import (
	"fmt"
	"testing"
)

func TestRegressionF32(t *testing.T) {
	check := func(i int) (string, string) {
		max := int(^uint(0) >> 1)
		n := []int{10, max, max - 1, max - 2}[i]
		got := chunkSize(n, 4)
		want := n / 4
		if n%4 != 0 {
			want++
		}
		return fmt.Sprint(got), fmt.Sprint(want)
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
