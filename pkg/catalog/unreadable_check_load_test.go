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

// A stored DEFAULT whose text does not parse (earlier versions wrote a
// subquery DEFAULT that way) is dropped with a warning on load instead of
// making the database fail to open.
func TestUnreadableDefaultLoadsWithoutDefault(t *testing.T) {
	c := newTestCatalog(t)
	createTestTable(t, c, "d", []*query.ColumnDef{
		{Name: "id", Type: query.TokenInteger, PrimaryKey: true},
		{Name: "a", Type: query.TokenInteger, Default: &query.NumberLiteral{Value: 5, Raw: "5"}},
	})
	col := &c.tables["d"].Columns[1]
	col.Default = "&{0xc000123456 <nil>}"
	if err := c.Save(); err != nil {
		t.Fatal(err)
	}
	c2 := New(c.tree, c.pool, nil)
	if err := c2.Load(); err != nil {
		t.Fatalf("load: %v", err)
	}
	if got := c2.tables["d"].Columns[1]; got.Default != "" || got.defaultExpr != nil {
		t.Fatalf("default after load: %q", got.Default)
	}
}

// A column CHECK written that way loads unenforced too.
func TestUnreadableColumnCheckLoads(t *testing.T) {
	c := newTestCatalog(t)
	createTestTable(t, c, "k", []*query.ColumnDef{
		{Name: "id", Type: query.TokenInteger, PrimaryKey: true},
		{Name: "a", Type: query.TokenInteger},
	})
	c.tables["k"].Columns[1].CheckStr = "(a > &{0xc000123456})"
	if err := c.Save(); err != nil {
		t.Fatal(err)
	}
	c2 := New(c.tree, c.pool, nil)
	if err := c2.Load(); err != nil {
		t.Fatalf("load: %v", err)
	}
	if c2.tables["k"].Columns[1].Check != nil {
		t.Fatal("unreadable column check was parsed")
	}
}

// A CHECK or DEFAULT whose expression has no SQL text that parses back
// (MATCH ... AGAINST, a vector literal) is refused when the table is
// created instead of being stored as text the next open cannot read.
func TestUnstorableExpressionsRefused(t *testing.T) {
	c := newTestCatalog(t)
	for _, q := range []string{
		"CREATE TABLE m1 (a TEXT, CHECK (MATCH(a) AGAINST ('x')))",
		"CREATE TABLE m2 (a TEXT DEFAULT ([1,2]))",
	} {
		st, err := query.Parse(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if err := c.CreateTable(st.(*query.CreateTableStmt)); err == nil {
			t.Errorf("%s: no error", q)
		}
	}
	st, _ := query.Parse("CREATE TABLE m3 (a INT, CHECK (a > 0), b TEXT DEFAULT ('x'))")
	if err := c.CreateTable(st.(*query.CreateTableStmt)); err != nil {
		t.Fatal(err)
	}
	if err := c.Save(); err != nil {
		t.Fatal(err)
	}
	if err := New(c.tree, c.pool, nil).Load(); err != nil {
		t.Fatalf("reopen: %v", err)
	}
}
