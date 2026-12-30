package query

import (
	"fmt"
	"testing"
)

func TestRegressionF72(t *testing.T) {
	for i, pair := range [][2]string{{"SELECT a.`b.c` AS v FROM t a JOIN t `a.b` ON a.id=`a.b`.id", "SELECT a.`b.d` AS v FROM t a JOIN t `a.b` ON a.id=`a.b`.id"}, {"SELECT a.`b.c` AS v FROM t a JOIN t `a.b` ON a.id=`a.b`.id", "SELECT `a.b`.c AS v FROM t a JOIN t `a.b` ON a.id=`a.b`.id"}, {"SELECT x AS `a, y` FROM t", "SELECT x AS a, y FROM t"}, {"SELECT * FROM `a b` c", "SELECT * FROM a `b c`"}, {"SELECT * FROM a JOIN b USING (`x,y`)", "SELECT * FROM a JOIN b USING (x,y)"}} {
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
