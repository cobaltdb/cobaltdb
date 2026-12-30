package catalog

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestSavepointNameReleaseKeepsLaterDDLTarget(t *testing.T) {
	c, _ := createCatalogWithTxnManager(t)
	defer c.pool.Close()
	createPendingTemp(t, c)
	c.BeginTransaction(42)
	defer c.RollbackTransaction()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(c.Savepoint("first"))
	must(c.Savepoint("middle"))
	bcExec(t, c, "INSERT INTO src VALUES (1,10)")
	must(c.Savepoint("last"))
	bcExec(t, c, "INSERT INTO src VALUES (2,20)")
	must(c.AlterTableRenameColumn(&query.AlterTableStmt{Table: "src", OldName: "v", NewName: "renamed"}))
	renameStateTable(t, c, "src", "dst")
	must(c.ReleaseSavepoint("MIDDLE"))
	must(c.RollbackToSavepoint("last"))
	if rows := bcExec(t, c, "SELECT id,v FROM src ORDER BY id").Rows; fmt.Sprint(rows) != "[[1 10]]" {
		t.Fatalf("after rollback to last got %v", rows)
	}
	if idx := c.indexes["ux"]; idx == nil || idx.TableName != "src" || fmt.Sprint(idx.Columns) != "[v]" {
		t.Fatalf("restored index %+v", idx)
	}
	must(c.RollbackToSavepoint("first"))
	if rows := bcExec(t, c, "SELECT * FROM src").Rows; len(rows) != 0 {
		t.Fatal(rows)
	}
}

func TestSavepointNameReplacement(t *testing.T) {
	for _, end := range []string{"release", "rollback"} {
		t.Run(end, func(t *testing.T) {
			c, _ := createCatalogWithTxnManager(t)
			defer c.pool.Close()
			createPendingTemp(t, c)
			c.BeginTransaction(42)
			defer c.RollbackTransaction()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(c.Savepoint("point"))
			bcExec(t, c, "INSERT INTO src VALUES (1,10)")
			must(c.Savepoint("pivot"))
			bcExec(t, c, "INSERT INTO src VALUES (2,20)")
			must(c.Savepoint("POINT"))
			if end == "release" {
				must(c.ReleaseSavepoint("Point"))
			} else {
				must(c.RollbackToSavepoint("pivot"))
			}
			if err := c.RollbackToSavepoint("point"); err == nil || !strings.Contains(err.Error(), "does not exist") {
				t.Fatalf("obsolete savepoint returned %v", err)
			}
			must(c.RollbackToSavepoint("pivot"))
			if rows := bcExec(t, c, "SELECT * FROM src").Rows; fmt.Sprint(rows) != "[[1 10]]" {
				t.Fatal(rows)
			}
		})
	}
}
