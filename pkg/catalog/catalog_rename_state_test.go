package catalog

import (
	"slices"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func renameStateTable(t *testing.T, c *Catalog, from, to string) {
	t.Helper()
	if err := c.AlterTableRename(&query.AlterTableStmt{Table: from, NewName: to}); err != nil {
		t.Fatal(err)
	}
}

func TestRenameStateStatistics(t *testing.T) {
	c := newTestCatalog(t)
	mustCreateTable(t, c, "src (a INTEGER)")
	check := func(name string) {
		t.Helper()
		stats, err := c.GetTableStats(name)
		if err != nil || stats == nil || stats.TableName != name {
			t.Fatalf("stats for %s = %+v, %v", name, stats, err)
		}
	}
	if err := c.Analyze("src"); err != nil {
		t.Fatal(err)
	}
	c.BeginTransaction(42)
	renameStateTable(t, c, "src", "dst")
	check("dst")
	if err := c.Analyze("dst"); err != nil {
		t.Fatal(err)
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	check("src")
}

func TestRenameStateSnapshots(t *testing.T) {
	c := newTestCatalog(t)
	c.BeginTransaction(42)
	c.DeferTransactionSnapshot()
	if snap, err := c.ConsistentReadSnapshot(nil); err != nil || snap == nil {
		t.Fatal("snapshot", err)
	}
	mustCreateTable(t, c, "mine (a INTEGER)")
	renameStateTable(t, c, "mine", "renamed")
	if _, err := c.ConsistentReadSnapshot(func() []string { return []string{"renamed"} }); err != nil {
		t.Fatal(err)
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}

	snap, ok := c.BeginReadSnapshot(nil)
	if !ok {
		t.Fatal("no snapshot")
	}
	mustCreateTable(t, c, "later (a INTEGER)")
	c.BeginTransaction(43)
	renameStateTable(t, c, "later", "dst")
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	c.BeginTransaction(44)
	defer c.RollbackTransaction()
	if !c.SetTransactionSnapshot(snap) {
		t.Fatal("cannot attach snapshot")
	}
	if _, err := c.ConsistentReadSnapshot(func() []string { return []string{"later"} }); err != ErrTableDefinitionChanged {
		t.Fatalf("old snapshot got %v", err)
	}
}

func TestRenameStateForeignKeys(t *testing.T) {
	for _, collision := range []bool{false, true} {
		c := newTestCatalog(t)
		mustCreateTable(t, c, "parent (id INTEGER PRIMARY KEY)")
		mustCreateTable(t, c, "src (a INTEGER,b INTEGER)")
		add := func(table, col, name string) {
			t.Helper()
			if err := c.AlterTableAddForeignKeyConstraint(t.Context(), &query.AlterTableStmt{Table: table, ConstraintName: name, ForeignKey: &query.ForeignKeyDef{Columns: []string{col}, ReferencedTable: "parent", ReferencedColumns: []string{"id"}}}); err != nil {
				t.Fatal(err)
			}
		}
		add("src", "a", "")
		if collision {
			add("src", "b", "DST_IBFK_1")
			err := c.AlterTableRename(&query.AlterTableStmt{Table: "src", NewName: "dst"})
			if err == nil || !strings.Contains(err.Error(), "Duplicate foreign key") {
				t.Fatalf("rename got %v", err)
			}
			if got := c.ForeignKeyNames("src"); !slices.Equal(got, []string{"DST_IBFK_1", "src_ibfk_1"}) {
				t.Fatal(got)
			}
			continue
		}
		c.BeginTransaction(42)
		renameStateTable(t, c, "src", "dst")
		if err := c.RollbackTransaction(); err != nil {
			t.Fatal(err)
		}
		if got := c.ForeignKeyNames("src"); !slices.Equal(got, []string{"src_ibfk_1"}) {
			t.Fatal(got)
		}
		renameStateTable(t, c, "src", "dst")
		add("dst", "b", "")
		if err := c.DropTableConstraint("dst", "dst_ibfk_1"); err != nil {
			t.Fatal(err)
		}
		if got := c.ForeignKeyNames("dst"); !slices.Equal(got, []string{"dst_ibfk_2"}) {
			t.Fatal(got)
		}
	}
}

func TestRenameStateIndexNamesAndOrder(t *testing.T) {
	c := newTestCatalog(t)
	mustCreateTable(t, c, "src (a INTEGER,b INTEGER)")
	for _, q := range []string{"CREATE INDEX ax ON src(a)", "CREATE INDEX bx ON src(b)"} {
		if _, err := c.ExecuteQuery(q); err != nil {
			t.Fatal(err)
		}
	}
	for _, next := range []string{"ax", "fresh"} {
		if err := c.RenameIndexAs("src", "ax", next, "BX"); err == nil || !strings.Contains(err.Error(), "Duplicate key name") {
			t.Fatalf("rename to %s got %v", next, err)
		}
	}
	c.BeginTransaction(42)
	defer c.RollbackTransaction()
	if err := c.Savepoint("s"); err != nil {
		t.Fatal(err)
	}
	c.OrderTableIndexes("src", []string{"bx", "ax"})
	if got := c.GetTableIndexes("src")[0].DisplayName(); got != "bx" {
		t.Fatal(got)
	}
	if err := c.RollbackToSavepoint("s"); err != nil {
		t.Fatal(err)
	}
	if got := c.GetTableIndexes("src")[0].DisplayName(); got != "ax" {
		t.Fatal(got)
	}
}
