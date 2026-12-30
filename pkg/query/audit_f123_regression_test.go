package query

import (
	"fmt"
	"testing"
)

func TestRegressionF123(t *testing.T) {
	check := func(i int) (bool, string) {
		texts := []string{"1 0", "1000000000 0", "106751991 4:0:54.775807", "106751991 4:0:54.775808", "-106751991 4:0:54.775808"}
		units := []string{"DAY_HOUR", "DAY_HOUR", "DAY_MICROSECOND", "DAY_MICROSECOND", "DAY_MICROSECOND"}
		wantOK := []bool{true, false, true, false, true}
		wantMicros := []int64{86400000000, 0, 9223372036854775807, 0, -9223372036854775808}
		_, got, ok := compoundInterval(texts[i], units[i])
		return ok == wantOK[i] && (!ok || got == wantMicros[i]), fmt.Sprintf("want (%d,%v) got (%d,%v)", wantMicros[i], wantOK[i], got, ok)
	}
	for i := 0; i < 5; i++ {
		ok, actual := check(i)
		fmt.Println("EXPECTED: true ACTUAL:", ok, actual)
		if !ok {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
