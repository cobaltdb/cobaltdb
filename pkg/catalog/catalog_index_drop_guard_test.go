package catalog

import (
	"errors"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func indexDropMethods(c *Catalog, table string) map[string]func() error {
	return map[string]func() error{
		"DropIndex":            func() error { return c.DropIndex("ux") },
		"DropUniqueConstraint": func() error { return c.DropUniqueConstraint("ux") },
		"DropTableConstraint":  func() error { return c.DropTableConstraint(table, "ux") },
	}
}

func TestCatalogIndexDropForeignKey(t *testing.T) {
	for _, table := range []string{"p", "c"} {
		t.Run(table, func(t *testing.T) {
			c := newTestCatalog(t)
			mustCreateTable(t, c, "p (a INTEGER)")
			add := func(table, name string) {
				t.Helper()
				if _, err := c.ExecuteQuery("CREATE UNIQUE INDEX " + name + " ON " + table + "(a)"); err != nil {
					t.Fatal(err)
				}
			}
			if table == "p" {
				add("p", "ux")
			} else {
				add("p", "parent_idx")
			}
			mustCreateTable(t, c, "c (a INTEGER, CONSTRAINT fk FOREIGN KEY (a) REFERENCES p(a))")
			if table == "c" {
				add("c", "ux")
			}
			methods := indexDropMethods(c, table)
			methods["unplanned replacement"] = func() error { return c.DropIndexForReplacement("ux", nil) }
			before := c.schemaSeq.Load()
			for name, drop := range methods {
				if err := drop(); err == nil || !strings.Contains(err.Error(), "needed in a foreign key constraint") {
					t.Fatalf("%s: expected dependent key error, got %v", name, err)
				}
				if !c.IndexNeededByForeignKey("ux") || c.schemaSeq.Load() != before {
					t.Fatalf("%s changed the schema on failure", name)
				}
			}
			add(table, "alt")
			if err := c.DropIndex("ux"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCatalogIndexDropReadView(t *testing.T) {
	c := newTestCatalog(t)
	mustCreateTable(t, c, "t (a INTEGER)")
	mustCreateTable(t, c, "other (a INTEGER)")
	for name, drop := range indexDropMethods(c, "t") {
		t.Run(name, func(t *testing.T) {
			if _, err := c.ExecuteQuery("CREATE UNIQUE INDEX ux ON t(a)"); err != nil {
				t.Fatal(err)
			}
			c.BeginTransaction(42)
			defer c.RollbackTransaction()
			c.DeferTransactionSnapshot()
			if snap, err := c.ConsistentReadSnapshot(nil); err != nil || snap == nil {
				t.Fatalf("read view unavailable: %v", err)
			}
			done := make(chan error, 1)
			go func() { done <- drop() }()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if _, err := c.ConsistentReadSnapshot(func() []string { return []string{"other"} }); err != nil {
				t.Fatalf("unrelated table: %v", err)
			}
			if _, err := c.ConsistentReadSnapshot(func() []string { return []string{"t"} }); !errors.Is(err, ErrTableDefinitionChanged) {
				t.Fatalf("expected changed definition, got %v", err)
			}
		})
	}
}

func TestCatalogIndexDropDisplayName(t *testing.T) {
	c := newTestCatalog(t)
	for _, table := range []string{"first_t", "second_t"} {
		mustCreateTable(t, c, table+" (a INTEGER)")
		if err := c.CreateIndex(&query.CreateIndexStmt{Table: table, Columns: []string{"a"}, Unique: true, Index: table + "_ux", KeyName: "ux"}); err != nil {
			t.Fatal(err)
		}
	}
	c.BeginTransaction(1)
	if err := c.DropTableConstraint("second_t", "UX"); err != nil {
		t.Fatal(err)
	}
	if len(c.GetTableIndexes("first_t")) != 1 || len(c.GetTableIndexes("second_t")) != 0 {
		t.Fatal("drop must affect only second_t")
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	if idx, err := c.GetIndex("second_t_ux"); err != nil || idx.DisplayName() != "ux" {
		t.Fatalf("rollback did not restore both index names: %v, %v", idx, err)
	}
}
