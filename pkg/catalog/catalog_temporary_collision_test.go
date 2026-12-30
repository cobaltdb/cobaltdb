package catalog

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Both temporary tables survive rollback. Earlier changes belong to the
// renamed table, even though its original name is no longer available.
func TestTemporaryRenameCollision(t *testing.T) {
	for _, op := range []string{"update", "drop index", "drop column"} {
		t.Run(op, func(t *testing.T) {
			c, pool := newMetadataIsolationCatalog(t)
			defer pool.Close()
			createPendingTemp(t, c)
			bcExec(t, c, "INSERT INTO src VALUES (1,10)")
			original := c.tables["src"]
			c.BeginTransaction(42)
			var err error
			switch op {
			case "update":
				bcExec(t, c, "UPDATE src SET v=20 WHERE id=1")
			case "drop index":
				err = c.DropIndex("ux")
			case "drop column":
				err = c.AlterTableDropColumn(&query.AlterTableStmt{Table: "src", Column: query.ColumnDef{Name: "v"}})
			}
			if err != nil {
				t.Fatal(err)
			}
			renameStateTable(t, c, "src", "dst")
			createTemporaryDropTable(t, c, "src", "fresh")
			replacement := c.tables["src"]
			if err := c.RollbackTransaction(); err != nil {
				t.Fatal(err)
			}
			if c.tables["src"] != replacement || c.tables["dst"] != original {
				t.Fatal("rollback displaced a temporary table")
			}
			if rows := bcExec(t, c, "SELECT * FROM src").Rows; len(rows) != 0 {
				t.Fatal(rows)
			}
			if rows := bcExec(t, c, "SELECT * FROM dst WHERE v=10").Rows; fmt.Sprint(rows) != "[[1 10]]" {
				t.Fatal(rows)
			}
			if ix := c.indexes["ux"]; ix == nil || ix.TableName != "dst" {
				t.Fatalf("restored index %+v", ix)
			}
		})
	}
}

func TestTemporaryRenameCollisionSavepoint(t *testing.T) {
	for _, limit := range []int64{0, 1} {
		t.Run(fmt.Sprintf("spill_%d", limit), func(t *testing.T) {
			defer SetPendingSpillBytes(limit)()
			c, _ := createCatalogWithTxnManager(t)
			defer c.pool.Close()
			createPendingTemp(t, c)
			c.BeginTransaction(42)
			bcExec(t, c, "INSERT INTO src VALUES (1,10)")
			if err := c.Savepoint("s"); err != nil {
				t.Fatal(err)
			}
			renameStateTable(t, c, "src", "dst")
			createTemporaryDropTable(t, c, "src", "fresh")
			bcExec(t, c, "INSERT INTO src VALUES (2)")
			if err := c.RollbackToSavepoint("s"); err != nil {
				t.Fatal(err)
			}
			if got := fmt.Sprint(c.PendingWriteTables()); got != "[dst]" {
				t.Fatal(got)
			}
			if rows := bcExec(t, c, "SELECT * FROM src").Rows; len(rows) != 0 {
				t.Fatal(rows)
			}
			bcExec(t, c, "INSERT INTO src VALUES (3)")
			if err := c.CommitTransaction(); err != nil {
				t.Fatal(err)
			}
			if rows := bcExec(t, c, "SELECT * FROM src").Rows; fmt.Sprint(rows) != "[[3]]" {
				t.Fatal(rows)
			}
			if rows := bcExec(t, c, "SELECT * FROM dst").Rows; fmt.Sprint(rows) != "[[1 10]]" {
				t.Fatal(rows)
			}
		})
	}
}

func TestTemporaryDiscardedRowUndo(t *testing.T) {
	c, pool := newMetadataIsolationCatalog(t)
	defer pool.Close()
	createPendingTemp(t, c)
	bcExec(t, c, "INSERT INTO src VALUES (1,10)")
	c.BeginTransaction(42)
	if err := c.Savepoint("s"); err != nil {
		t.Fatal(err)
	}
	bcExec(t, c, "UPDATE src SET v=20 WHERE id=1")
	if err := c.DropTable(&query.DropTableStmt{Table: "src"}); err != nil {
		t.Fatal(err)
	}
	createTemporaryDropTable(t, c, "src", "fresh")
	if err := c.RollbackToSavepoint("s"); err != nil {
		t.Fatal(err)
	}
	if rows := bcExec(t, c, "SELECT * FROM src").Rows; len(rows) != 0 {
		t.Fatal(rows)
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
}
