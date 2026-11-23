package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A stored CHECK whose text does not parse (earlier versions wrote a
// subquery check that way) no longer makes the database fail to open: the
// check is kept NOT ENFORCED and cannot be enforced again.
func TestUnreadableCheckLoadsNotEnforced(t *testing.T) {
	c := newTestCatalog(t)
	stmt := &query.CreateTableStmt{
		Table:   "t",
		Columns: []*query.ColumnDef{{Name: "id", Type: query.TokenInteger, PrimaryKey: true}},
		CheckConstraints: []query.CheckConstraintDef{{
			Name: "t_chk_1",
			Expr: &query.BinaryExpr{Left: &query.Identifier{Name: "id"}, Operator: query.TokenGt, Right: &query.NumberLiteral{Value: 0, Raw: "0"}},
		}},
	}
	if err := c.CreateTable(stmt); err != nil {
		t.Fatal(err)
	}
	c.tables["t"].Checks[0].CheckStr = "`id` > &{0xc000123456 <nil>}"
	if err := c.Save(); err != nil {
		t.Fatal(err)
	}
	c2 := New(c.tree, c.pool, nil)
	if err := c2.Load(); err != nil {
		t.Fatalf("load: %v", err)
	}
	chk := c2.tables["t"].Checks[0]
	if !chk.NotEnforced || chk.Check != nil {
		t.Fatalf("check after load: %+v", chk)
	}
	if err := c2.AlterCheckEnforcement("t", "t_chk_1", true); err == nil {
		t.Fatal("enforcing an unreadable check: no error")
	}
}
