package catalog

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func createPendingTemp(t *testing.T, c *Catalog) {
	t.Helper()
	err := c.CreateTable(&query.CreateTableStmt{Table: "src", Temporary: true, Columns: []*query.ColumnDef{
		{Name: "id", Type: query.TokenInteger, PrimaryKey: true}, {Name: "v", Type: query.TokenInteger},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.CreateIndex(&query.CreateIndexStmt{Table: "src", Index: "ux", Columns: []string{"v"}, Unique: true}); err != nil {
		t.Fatal(err)
	}
}

func TestTemporaryPendingDrop(t *testing.T) {
	for _, limit := range []int64{0, 1} {
		t.Run(fmt.Sprintf("spill_%d", limit), func(t *testing.T) {
			defer SetPendingSpillBytes(limit)()
			c, _ := createCatalogWithTxnManager(t)
			defer c.pool.Close()
			c.SetScratchPrefix(filepath.Join(t.TempDir(), "spill-"))
			createPendingTemp(t, c)
			bcExec(t, c, "CREATE TABLE keep (id INTEGER PRIMARY KEY)")
			c.BeginTransaction(42)
			defer func() {
				if c.isCurrentTxnActive() {
					_ = c.RollbackTransaction()
				}
			}()
			bcExec(t, c, "INSERT INTO src VALUES (1,10)")
			bcExec(t, c, "INSERT INTO keep VALUES (7)")
			if err := c.Savepoint("s"); err != nil {
				t.Fatal(err)
			}
			bcExec(t, c, "INSERT INTO src VALUES (2,20)")
			bcExec(t, c, "INSERT INTO keep VALUES (8)")
			if err := c.DropTable(&query.DropTableStmt{Table: "src"}); err != nil {
				t.Fatal(err)
			}
			ts := c.getCurrentTxn()
			if ts.WriteCount() != 2 || fmt.Sprint(c.PendingWriteTables()) != "[keep]" {
				t.Fatalf("writes after drop %v", c.PendingWriteTables())
			}
			if limit == 1 && c.canSpill() && ts.spilledN() != 2 {
				t.Fatalf("expected 2 retained spilled writes, got %d", ts.spilledN())
			}
			createPendingTemp(t, c)
			if rows := bcExec(t, c, "SELECT * FROM src").Rows; len(rows) != 0 {
				t.Fatal(rows)
			}
			if err := c.RollbackToSavepoint("s"); err != nil {
				t.Fatal(err)
			}
			if rows := bcExec(t, c, "SELECT * FROM keep").Rows; fmt.Sprint(rows) != "[[7]]" {
				t.Fatal(rows)
			}
			// Reuse a primary key and a unique value from different discarded rows.
			bcExec(t, c, "INSERT INTO src VALUES (1,20)")
			if err := c.CommitTransaction(); err != nil {
				t.Fatal(err)
			}
			for sql, want := range map[string]string{"SELECT * FROM src": "[[1 20]]", "SELECT * FROM src WHERE v=20": "[[1 20]]", "SELECT * FROM keep": "[[7]]"} {
				if rows := bcExec(t, c, sql).Rows; fmt.Sprint(rows) != want {
					t.Fatalf("%s got %v", sql, rows)
				}
			}
		})
	}
}

func TestTemporaryPendingReplacementPrimaryKey(t *testing.T) {
	c, _ := createCatalogWithTxnManager(t)
	defer c.pool.Close()
	createPendingTemp(t, c)
	c.BeginTransaction(42)
	defer c.RollbackTransaction()
	bcExec(t, c, "INSERT INTO src VALUES (1,10)")
	if err := c.DropTable(&query.DropTableStmt{Table: "src"}); err != nil {
		t.Fatal(err)
	}
	createPendingTemp(t, c)
	if err := c.ReplacePrimaryKey("src", []string{"v"}); err != nil {
		t.Fatal(err)
	}
}

func TestTemporaryPendingSpillFailure(t *testing.T) {
	c, _ := createCatalogWithTxnManager(t)
	defer c.pool.Close()
	if !c.canSpill() {
		t.Skip("requires paged trees")
	}
	defer SetPendingSpillBytes(1)()
	dir := t.TempDir()
	c.SetScratchPrefix(filepath.Join(dir, "initial-"))
	createPendingTemp(t, c)
	bcExec(t, c, "CREATE TABLE keep (id INTEGER PRIMARY KEY)")
	c.BeginTransaction(42)
	defer c.RollbackTransaction()
	bcExec(t, c, "INSERT INTO src VALUES (1,10)")
	bcExec(t, c, "INSERT INTO keep VALUES (7)")
	// The replacement spill cannot be created. Neither tree may be lost.
	c.SetScratchPrefix(filepath.Join(dir, "missing", "replacement-"))
	if err := c.DropTable(&query.DropTableStmt{Table: "src"}); err == nil {
		t.Fatal("expected spill creation error")
	}
	for _, sql := range []string{"SELECT * FROM src", "SELECT * FROM keep"} {
		if rows := bcExec(t, c, sql).Rows; len(rows) != 1 {
			t.Fatalf("%s got %v", sql, rows)
		}
	}
}
