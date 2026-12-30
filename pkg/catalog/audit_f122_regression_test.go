package catalog

import (
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"testing"
)

func TestRegressionF122(t *testing.T) {
	check := func(i int) (bool, string) {
		numbers := []string{"7", "9007199254740993", "9223372036854775807", "9007199254740993"}
		n := numbers[i]
		col := &query.JSONTableColumn{Name: "n", Type: "BIGINT", Path: "$.n"}
		doc := `{"n":` + n + `}`
		if i == 3 {
			doc = `{}`
			col.OnEmpty = query.JSONTableOnClause{Kind: "DEFAULT", Default: n}
		}
		jt := &query.JSONTable{Path: "$", Columns: []*query.JSONTableColumn{col}}
		rows, e := jsonTableDocRows(jt, doc)
		if e != nil {
			t.Fatal(e)
		}
		if len(rows) != 1 || len(rows[0]) != 1 {
			t.Fatal(rows)
		}
		actual := fmt.Sprint(rows[0][0])
		return actual == n, fmt.Sprintf("want %s got %s", n, actual)
	}
	for i := 0; i < 4; i++ {
		ok, actual := check(i)
		fmt.Println("EXPECTED: true ACTUAL:", ok, actual)
		if !ok {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Fatal("PROBLEM CONFIRMED")
		}
	}
	fmt.Println("FIX VERIFIED")
}
