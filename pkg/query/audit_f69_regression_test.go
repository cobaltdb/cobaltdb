package query

import (
	"fmt"
	"testing"
)

func TestRegressionF69(t *testing.T) {
	for i, pair := range [][2]string{{"SELECT * FROM a JOIN b ON a.id=b.id", "SELECT * FROM a JOIN b ON a.id=b.id+1"}, {"SELECT * FROM a JOIN (b JOIN c ON b.id=c.id) ON a.id=b.id", "SELECT * FROM a JOIN (b JOIN c ON b.id=c.id+1) ON a.id=b.id"}, {"SELECT * FROM a JOIN (b LEFT JOIN c ON b.id=c.id) ON a.id=b.id", "SELECT * FROM a JOIN (b RIGHT JOIN c ON b.id=c.id) ON a.id=b.id"}, {"SELECT * FROM a JOIN (b JOIN c ON b.id=c.id) ON a.id=b.id", "SELECT * FROM a JOIN (b JOIN d ON b.id=d.id) ON a.id=b.id"}} {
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
