package query

import (
	"fmt"
	"testing"
)

func TestRegressionF78(t *testing.T) {
	for i, pair := range [][2]string{{"SELECT YEAR(d) AS v FROM t", "SELECT MONTH(d) AS v FROM t"}, {"SELECT YEAR(d) AS v FROM t", "SELECT EXTRACT(YEAR FROM d) AS v FROM t"}, {"SELECT YEAR(d) - 3000 AS v FROM t", "SELECT EXTRACT(YEAR FROM d) - 3000 AS v FROM t"}, {"SELECT YEAR(d) + 1 AS v FROM t", "SELECT EXTRACT(YEAR FROM d) + 1 AS v FROM t"}} {
		a, e := Parse(pair[0])
		if e != nil {
			t.Fatal("parse left", e)
		}
		b, e := Parse(pair[1])
		if e != nil {
			t.Fatal("parse right", e)
		}
		sa, ok := a.(*SelectStmt)
		if !ok {
			t.Fatal("left type")
		}
		sb, ok := b.(*SelectStmt)
		if !ok {
			t.Fatal("right type")
		}
		ka, kb := QueryToSQL(sa), QueryToSQL(sb)
		safe := !IsCacheableQuery(sa) || !IsCacheableQuery(sb) || ContainsUncacheableExpr(ka) || ContainsUncacheableExpr(kb) || ka != kb
		fmt.Println("EXPECTED:", true, "ACTUAL:", safe, "KEY A:", ka, "KEY B:", kb)
		if !safe {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
