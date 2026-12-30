package query

import (
	"fmt"
	"testing"
)

func TestRegressionF81(t *testing.T) {
	check := func(i int) (string, string) {
		sqlText := "SELECT a.id FROM a JOIN b ON a.id=b.id JOIN c ON a.id=c.id"
		switch i {
		case 1:
			sqlText = "SELECT * FROM a JOIN b ON a.id=b.id JOIN c ON a.id=c.id"
		case 2:
			sqlText = "SELECT a.id, * FROM a JOIN b ON a.id=b.id JOIN c ON a.id=c.id"
		case 3:
			sqlText = "SELECT a.* FROM a JOIN b ON a.id=b.id JOIN c ON a.id=c.id"
		}
		stmt, e := Parse(sqlText)
		if e != nil {
			t.Fatal(e)
		}
		opt := NewQueryOptimizer()
		opt.stats.RowCount = map[string]int64{"a": 10000, "b": 1000, "c": 1}
		out, e := opt.OptimizeSelect(stmt.(*SelectStmt))
		if e != nil {
			t.Fatal(e)
		}
		want := "c"
		if i == 1 || i == 2 {
			want = "b"
		}
		return out.Joins[0].Table.Name, want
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
