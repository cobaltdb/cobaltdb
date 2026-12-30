package advisor

import (
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"testing"
)

func TestRegressionF87(t *testing.T) {
	check := func(i int) (string, string) {
		sql := "UPDATE users SET age=2 WHERE users.age=1"
		key := "users"
		col := "age"
		if i == 1 {
			sql = "UPDATE users JOIN orders o ON users.id=o.uid SET users.age=2 WHERE o.status=1"
			key = "orders"
			col = "status"
		}
		if i == 2 {
			sql = "DELETE users FROM users JOIN orders o ON users.id=o.uid WHERE o.status=1"
			key = "orders"
			col = "status"
		}
		if i == 3 {
			sql = "UPDATE users u JOIN orders o ON u.id=o.uid SET u.age=2 WHERE u.age=1"
		}
		s, e := query.Parse(sql)
		if e != nil {
			t.Fatal(e)
		}
		a := NewIndexAdvisor()
		a.Analyze(s)
		p := a.Snapshot()[key]
		got := p != nil && p.Columns[col] != nil
		if key != "users" {
			if q := a.Snapshot()["users"]; q != nil && q.Columns[col] != nil {
				got = false
			}
		}
		return fmt.Sprint(got), "true"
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
