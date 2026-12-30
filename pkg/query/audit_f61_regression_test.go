package query

import (
	"fmt"
	"testing"
)

func TestRegressionF61(t *testing.T) {
	for i, pair := range [][2]string{{"SELECT * FROM (SELECT 1 AS a) t", "SELECT * FROM (SELECT 2 AS a) t"}, {"SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (v INT PATH '$')) j", "SELECT * FROM JSON_TABLE('[2]', '$[*]' COLUMNS (v INT PATH '$')) j"}, {"SELECT * FROM JSON_TABLE('[1,2]', '$[0]' COLUMNS (v INT PATH '$')) j", "SELECT * FROM JSON_TABLE('[1,2]', '$[1]' COLUMNS (v INT PATH '$')) j"}, {"SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (v INT PATH '$')) j", "SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (v VARCHAR(20) PATH '$')) j"}} {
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
