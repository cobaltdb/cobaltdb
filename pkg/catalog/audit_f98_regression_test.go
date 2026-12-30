package catalog

import (
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"testing"
)

func TestRegressionF98(t *testing.T) {
	check := func(i int) (string, string) {
		c := newTestCatalog(t)
		c.fdwRegistry = nil
		sql := "CREATE FOREIGN TABLE f(v VARCHAR(30) COLLATE utf8mb4_bin COMMENT 'note') WRAPPER 'csv' OPTIONS (file 'none')"
		p, e := query.Parse(sql)
		if e != nil {
			t.Fatal(e)
		}
		stmt := p.(*query.CreateForeignTableStmt)
		if e := c.CreateForeignTable(stmt); e != nil {
			t.Fatal(e)
		}
		f, e := c.GetForeignTable("f")
		if e != nil {
			t.Fatal(e)
		}
		got, want := f.Columns[0].Name, "v"
		switch i {
		case 1:
			got, want = f.Columns[0].SQLType, stmt.Columns[0].SQLType
		case 2:
			got, want = f.Columns[0].Collation, stmt.Columns[0].Collation
		case 3:
			got, want = f.Columns[0].Comment, stmt.Columns[0].Comment
		}
		return got, want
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
