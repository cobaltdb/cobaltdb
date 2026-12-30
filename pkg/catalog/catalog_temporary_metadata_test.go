package catalog

import (
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Temporary definitions never reach the catalog tree. A failure deleting
// persistent metadata must not affect them, including during undo.
func TestTemporaryMetadataDeletion(t *testing.T) {
	for _, op := range []string{"drop table", "drop index", "rename index", "rename table", "cleanup", "cleanup indexed"} {
		t.Run(op, func(t *testing.T) {
			c, pool := newMetadataIsolationCatalog(t)
			defer pool.Close()
			if err := c.CreateTable(&query.CreateTableStmt{Table: "src", Temporary: true, Columns: []*query.ColumnDef{{Name: "a", Type: query.TokenInteger}}}); err != nil {
				t.Fatal(err)
			}
			if op != "cleanup" {
				if err := c.CreateIndex(&query.CreateIndexStmt{Table: "src", Index: "ix", Columns: []string{"a"}}); err != nil {
					t.Fatal(err)
				}
			}
			c.tree = &deleteFailTree{TreeStore: c.tree, err: errors.New("unexpected persistent metadata deletion")}
			switch op {
			case "cleanup", "cleanup indexed":
				if err := c.CleanupFailedCreateTable("src"); err != nil {
					t.Fatal(err)
				}
			case "drop table":
				if err := c.DropTable(&query.DropTableStmt{Table: "src"}); err != nil {
					t.Fatal(err)
				}
			case "drop index":
				if err := c.DropIndex("ix"); err != nil {
					t.Fatal(err)
				}
				if c.tables["src"] == nil || c.indexes["ix"] != nil {
					t.Fatal("drop index did not preserve the table alone")
				}
				return
			case "rename index":
				if err := c.RenameIndex("src", "ix", "next"); err != nil {
					t.Fatal(err)
				}
				if c.indexes["ix"] != nil || c.indexes["next"] == nil {
					t.Fatal("wrong index names after rename")
				}
				return
			case "rename table":
				if err := c.AlterTableRename(&query.AlterTableStmt{Table: "src", NewName: "dst"}); err != nil {
					t.Fatal(err)
				}
				if c.tables["src"] != nil || c.tables["dst"] == nil || c.indexes["ix"].TableName != "dst" {
					t.Fatal("renamed table and index disagree")
				}
				return
			}
			if c.tables["src"] != nil || c.tableTrees["src"] != nil || c.indexes["ix"] != nil || c.indexTrees["ix"] != nil {
				t.Fatal("temporary objects survived cleanup")
			}
		})
	}
}

func TestTemporaryMetadataUndo(t *testing.T) {
	c, pool := newMetadataIsolationCatalog(t)
	defer pool.Close()
	if err := c.CreateTable(&query.CreateTableStmt{Table: "src", Temporary: true, Columns: []*query.ColumnDef{{Name: "a", Type: query.TokenInteger}}}); err != nil {
		t.Fatal(err)
	}
	c.BeginTransaction(42)
	if err := c.CreateTemporaryViewSQL("v", &query.SelectStmt{}, "CREATE VIEW v AS SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if err := c.Savepoint("s"); err != nil {
		t.Fatal(err)
	}
	if err := c.AlterTableRename(&query.AlterTableStmt{Table: "src", NewName: "dst"}); err != nil {
		t.Fatal(err)
	}
	c.tree = &deleteFailTree{TreeStore: c.tree, err: errors.New("unexpected persistent metadata deletion")}
	if err := c.RollbackToSavepoint("s"); err != nil {
		t.Fatal(err)
	}
	if c.tables["src"] == nil || c.tables["dst"] != nil || c.views["v"] == nil {
		t.Fatal("wrong state at savepoint")
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	if c.views["v"] != nil || c.tables["src"] == nil {
		t.Fatal("wrong state after full rollback")
	}
}
