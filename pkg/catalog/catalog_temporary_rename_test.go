package catalog

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestTemporaryPendingRename(t *testing.T) {
	for _, limit := range []int64{0, 1} {
		t.Run(fmt.Sprintf("spill_%d", limit), func(t *testing.T) {
			defer SetPendingSpillBytes(limit)()
			c, _ := createCatalogWithTxnManager(t)
			defer c.pool.Close()
			c.SetScratchPrefix(filepath.Join(t.TempDir(), "spill-"))
			createPendingTemp(t, c)
			c.BeginTransaction(42)
			defer func() {
				if c.isCurrentTxnActive() {
					_ = c.RollbackTransaction()
				}
			}()
			bcExec(t, c, "INSERT INTO src VALUES (1,10)")
			if err := c.Savepoint("s"); err != nil {
				t.Fatal(err)
			}
			renameStateTable(t, c, "src", "intermediate")
			renameStateTable(t, c, "intermediate", "dst")
			check := func(sql, want string) {
				t.Helper()
				if got := bcExec(t, c, sql).Rows; fmt.Sprint(got) != want {
					t.Fatalf("%s got %v, want %s", sql, got, want)
				}
			}
			check("SELECT * FROM dst WHERE v=10", "[[1 10]]")
			if _, err := c.ExecuteQuery("INSERT INTO dst VALUES (1,20)"); err == nil || !strings.Contains(err.Error(), "duplicate") {
				t.Fatalf("expected duplicate key, got %v", err)
			}
			if err := c.ReplacePrimaryKey("dst", []string{"v"}); err == nil || !strings.Contains(err.Error(), "uncommitted writes") {
				t.Fatalf("primary key change got %v", err)
			}
			bcExec(t, c, "INSERT INTO dst VALUES (2,20)")
			if err := c.RollbackToSavepoint("s"); err != nil {
				t.Fatal(err)
			}
			check("SELECT * FROM src", "[[1 10]]")
			renameStateTable(t, c, "src", "dst")
			createTemporaryDropTable(t, c, "src", "id")
			check("SELECT * FROM src", "[]")
			bcExec(t, c, "INSERT INTO src VALUES (2)")
			if err := c.CommitTransaction(); err != nil {
				t.Fatal(err)
			}
			check("SELECT * FROM src", "[[2]]")
			check("SELECT * FROM dst", "[[1 10]]")
			check("SELECT * FROM dst WHERE v=10", "[[1 10]]")
		})
	}
}

func TestTemporaryPendingRenameDrop(t *testing.T) {
	c, _ := createCatalogWithTxnManager(t)
	defer c.pool.Close()
	createPendingTemp(t, c)
	c.BeginTransaction(42)
	defer c.RollbackTransaction()
	bcExec(t, c, "INSERT INTO src VALUES (1,10)")
	renameStateTable(t, c, "src", "dst")
	if err := c.DropTable(&query.DropTableStmt{Table: "dst"}); err != nil {
		t.Fatal(err)
	}
	if got := c.PendingWriteTables(); len(got) != 0 || c.getCurrentTxn().WriteCount() != 0 {
		t.Fatalf("pending after drop %v", got)
	}
}

func TestTemporaryPendingRenameSpillFailure(t *testing.T) {
	c, _ := createCatalogWithTxnManager(t)
	defer c.pool.Close()
	if !c.canSpill() {
		t.Skip("requires paged trees")
	}
	defer SetPendingSpillBytes(1)()
	dir := t.TempDir()
	c.SetScratchPrefix(filepath.Join(dir, "initial-"))
	createPendingTemp(t, c)
	c.BeginTransaction(42)
	defer c.RollbackTransaction()
	bcExec(t, c, "INSERT INTO src VALUES (1,10)")
	c.SetScratchPrefix(filepath.Join(dir, "missing", "replacement-"))
	if err := c.AlterTableRename(&query.AlterTableStmt{Table: "src", NewName: "dst"}); err == nil {
		t.Fatal("expected spill creation failure")
	}
	if got := bcExec(t, c, "SELECT * FROM src").Rows; fmt.Sprint(got) != "[[1 10]]" || c.tables["dst"] != nil {
		t.Fatalf("partial rename, rows %v", got)
	}
}
