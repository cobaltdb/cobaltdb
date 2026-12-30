package query

import (
	"fmt"
	"testing"
)

func TestRegressionF66(t *testing.T) {
	check := func(i int, input string) (string, string) {
		stmt, e := Parse(input)
		if e != nil {
			t.Fatal(e)
		}
		got := IsCacheableQuery(stmt.(*SelectStmt))
		want := i == 0
		return fmt.Sprint(got), fmt.Sprint(want)
	}
	for i, input := range []string{"SELECT ABS(x) FROM t", "SELECT CURDATE() FROM t", "SELECT CURTIME() FROM t", "SELECT UTC_TIMESTAMP() FROM t", "SELECT CURRENT_DATE() FROM t", "SELECT CURRENT_TIME() FROM t", "SELECT SYSDATE() FROM t", "SELECT LOCALTIME() FROM t", "SELECT LOCALTIMESTAMP() FROM t", "SELECT UUID_SHORT() FROM t", "SELECT UNIX_TIMESTAMP() FROM t"} {
		got, want := check(i, input)
		fmt.Println(input, "EXPECTED:", want, "ACTUAL:", got)
		if got != want {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
