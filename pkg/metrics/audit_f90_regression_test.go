package metrics

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestRegressionF90(t *testing.T) {
	check := func(i int) (string, string) {
		sql := strings.Repeat("a", 10000)
		if i == 1 {
			sql = strings.Repeat("a", 9999) + "é"
		}
		if i == 2 {
			sql = strings.Repeat("a", 9998) + "€"
		}
		if i == 3 {
			sql = strings.Repeat("a", 9997) + "😀"
		}
		got := truncateSlowQuerySQL(sql)
		return fmt.Sprint(utf8.ValidString(got) && len(got) <= 10000), "true"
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
