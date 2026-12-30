package catalog

import (
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"testing"
)

func TestRegressionF97(t *testing.T) {
	check := func(i int) (string, string) {
		c := newTestCatalog(t)
		createTestTable(t, c, "f", []*query.ColumnDef{{Name: "flag", Type: query.TokenInteger}})
		insertTestRow(t, c, "f", []query.Expression{nr(1)})
		sql := []string{"SELECT GROUP_CONCAT(IF(flag,42,0.1))", "SELECT GROUP_CONCAT(IF(flag,9007199254740993,0.1))", "SELECT GROUP_CONCAT(CASE WHEN flag THEN -9007199254740993 ELSE 0.1 END)", "SELECT GROUP_CONCAT(IF(flag,9223372036854775807,0.1))"}[i]
		r, e := c.ExecuteQuery(sql + " FROM f")
		if e != nil {
			t.Fatal(e)
		}
		want := []string{"42.0", "9007199254740993.0", "-9007199254740993.0", "9223372036854775807.0"}[i]
		return fmt.Sprint(r.Rows[0][0]), want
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
