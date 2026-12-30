package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func createTemporaryDropTable(t *testing.T, c *Catalog, name, column string) {
	t.Helper()
	err := c.CreateTable(&query.CreateTableStmt{Table: name, Temporary: true, Columns: []*query.ColumnDef{{Name: column, Type: query.TokenInteger}}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestTemporaryDropIndexUndo(t *testing.T) {
	for _, op := range []string{"create", "drop", "rename"} {
		t.Run(op, func(t *testing.T) {
			c, pool := newMetadataIsolationCatalog(t)
			defer pool.Close()
			createTemporaryDropTable(t, c, "src", "a")
			createTemporaryDropTable(t, c, "keep", "b")
			create := func(table, index, col string) {
				t.Helper()
				if err := c.CreateIndex(&query.CreateIndexStmt{Table: table, Index: index, Columns: []string{col}}); err != nil {
					t.Fatal(err)
				}
			}
			if op != "create" {
				create("src", "ix", "a")
			}
			c.BeginTransaction(42)
			create("keep", "first", "b")
			if err := c.Savepoint("s"); err != nil {
				t.Fatal(err)
			}
			switch op {
			case "create":
				create("src", "ix", "a")
			case "drop":
				if err := c.DropIndex("ix"); err != nil {
					t.Fatal(err)
				}
			case "rename":
				if err := c.RenameIndex("src", "ix", "next"); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.AlterTableRename(&query.AlterTableStmt{Table: "src", NewName: "dst"}); err != nil {
				t.Fatal(err)
			}
			if err := c.DropTable(&query.DropTableStmt{Table: "dst"}); err != nil {
				t.Fatal(err)
			}
			create("keep", "second", "b")
			if err := c.RollbackToSavepoint("s"); err != nil {
				t.Fatal(err)
			}
			if len(c.indexes) != 1 || c.indexes["first"] == nil || len(c.indexTrees) != 1 || c.indexTrees["first"] == nil {
				t.Fatalf("unexpected indexes at savepoint %v", c.indexes)
			}
			if err := c.RollbackTransaction(); err != nil {
				t.Fatal(err)
			}
			if len(c.indexes) != 0 || len(c.indexTrees) != 0 || c.tables["src"] != nil || c.tables["dst"] != nil {
				t.Fatal("dropped table or its indexes survived rollback")
			}
		})
	}
}

func TestTemporaryDropNameReuse(t *testing.T) {
	for _, op := range []string{"rename", "add", "modify"} {
		t.Run(op, func(t *testing.T) {
			c, pool := newMetadataIsolationCatalog(t)
			defer pool.Close()
			createTemporaryDropTable(t, c, "src", "original")
			c.BeginTransaction(42)
			name := "src"
			var err error
			switch op {
			case "rename":
				name = "dst"
				err = c.AlterTableRename(&query.AlterTableStmt{Table: "src", NewName: name})
			case "add":
				err = c.AlterTableAddColumn(&query.AlterTableStmt{Table: name, Column: query.ColumnDef{Name: "extra", Type: query.TokenInteger}})
			case "modify":
				err = c.AlterTableModifyColumn(&query.AlterTableStmt{Table: name, Action: "MODIFY", Column: query.ColumnDef{Name: "original", Type: query.TokenText}})
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = c.DropTable(&query.DropTableStmt{Table: name}); err != nil {
				t.Fatal(err)
			}
			createTemporaryDropTable(t, c, name, "fresh")
			replacement := c.tables[name]
			// Changes to the replacement itself must still roll back.
			if err = c.AlterTableAddColumn(&query.AlterTableStmt{Table: name, Column: query.ColumnDef{Name: "later", Type: query.TokenInteger}}); err != nil {
				t.Fatal(err)
			}
			if err = c.RollbackTransaction(); err != nil {
				t.Fatal(err)
			}
			if c.tables[name] != replacement || replacement.Name != name || len(replacement.Columns) != 1 || replacement.Columns[0].Name != "fresh" {
				t.Fatalf("replacement after rollback %s %+v", replacement.Name, replacement.Columns)
			}
		})
	}
}
