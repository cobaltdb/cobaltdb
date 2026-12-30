package query

import (
	"fmt"
	"testing"
)

func TestRegressionF85(t *testing.T) {
	for i, pair := range [][2]string{{"SELECT * FROM (SELECT * FROM t AS OF SYSTEM TIME '2024-01-01') a", "SELECT * FROM (SELECT * FROM u AS OF SYSTEM TIME '2024-01-01') a"}, {"SELECT * FROM (SELECT * FROM t AS OF SYSTEM TIME '2024-01-01') a", "SELECT * FROM (SELECT * FROM t AS OF SYSTEM TIME '2024-02-01') a"}, {"SELECT * FROM (SELECT * FROM t AS OF SYSTEM TIME '2024-01-01') a", "SELECT * FROM (SELECT * FROM t) a"}, {"SELECT * FROM (SELECT * FROM t FOR UPDATE) a", "SELECT * FROM (SELECT * FROM t) a"}} {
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
