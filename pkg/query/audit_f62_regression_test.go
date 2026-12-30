package query

import (
	"fmt"
	"testing"
)

func TestRegressionF62(t *testing.T) {
	for i, pair := range [][2]string{{"SELECT x, COUNT(*) FROM t GROUP BY x", "SELECT y, COUNT(*) FROM t GROUP BY y"}, {"SELECT x, COUNT(*) FROM t GROUP BY x", "SELECT x, COUNT(*) FROM t GROUP BY x WITH ROLLUP"}, {"SELECT x,y,COUNT(*) FROM t GROUP BY x,y", "SELECT x,y,COUNT(*) FROM t GROUP BY x,y WITH ROLLUP"}, {"SELECT x, SUM(y) FROM t GROUP BY x HAVING SUM(y)>0", "SELECT x, SUM(y) FROM t GROUP BY x WITH ROLLUP HAVING SUM(y)>0"}} {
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
