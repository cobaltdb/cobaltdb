package query

import (
	"fmt"
	"testing"
)

func TestRegressionF74(t *testing.T) {
	for i, pair := range [][2]string{{"SELECT ROW_NUMBER() OVER (ORDER BY x ASC) AS v FROM t", "SELECT ROW_NUMBER() OVER (ORDER BY x DESC) AS v FROM t"}, {"SELECT ROW_NUMBER() OVER (ORDER BY x NULLS FIRST) AS v FROM t", "SELECT ROW_NUMBER() OVER (ORDER BY x NULLS LAST) AS v FROM t"}, {"SELECT GROUP_CONCAT(x ORDER BY y NULLS FIRST) AS v FROM t", "SELECT GROUP_CONCAT(x ORDER BY y NULLS LAST) AS v FROM t"}, {"SELECT * FROM (SELECT x FROM t UNION ALL SELECT x FROM u ORDER BY x NULLS FIRST) q", "SELECT * FROM (SELECT x FROM t UNION ALL SELECT x FROM u ORDER BY x NULLS LAST) q"}} {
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
