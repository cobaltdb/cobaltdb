package query

import (
	"fmt"
	"testing"
)

func TestRegressionF71(t *testing.T) {
	check := func(i int, input string) (string, string) {
		stmt, e := Parse(input)
		if e != nil {
			t.Fatal(e)
		}
		return fmt.Sprint(IsCacheableQuery(stmt.(*SelectStmt))), "false"
	}
	for i, input := range []string{"SELECT * FROM a JOIN b ON b.ts < NOW()", "SELECT * FROM a JOIN (b JOIN c ON b.ts < NOW()) ON a.id=b.id", "SELECT * FROM a JOIN (b JOIN c ON b.ts < CURDATE()) ON a.id=b.id", "SELECT * FROM a JOIN (b JOIN c ON b.ts < UTC_TIMESTAMP()) ON a.id=b.id"} {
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
