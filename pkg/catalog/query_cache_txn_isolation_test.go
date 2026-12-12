package catalog

import (
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestQueryCache_BypassedDuringActiveTransaction(t *testing.T) {
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(64, backend)
	tree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatalf("NewBTree: %v", err)
	}
	cat := New(tree, pool, nil)
	cat.EnableQueryCache(1024, time.Minute)
	defer cat.DisableQueryCache()

	createStmt, err := query.Parse("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)")
	if err != nil {
		t.Fatalf("parse create: %v", err)
	}
	if err := cat.CreateTable(createStmt.(*query.CreateTableStmt)); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	insStmt, err := query.Parse("INSERT INTO items (id, val) VALUES (1, 'initial')")
	if err != nil {
		t.Fatalf("parse insert: %v", err)
	}
	if _, _, err := cat.Insert(nil, insStmt.(*query.InsertStmt), nil); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	selStmt, err := query.Parse("SELECT val FROM items WHERE id = 1")
	if err != nil {
		t.Fatalf("parse select: %v", err)
	}
	sel := selStmt.(*query.SelectStmt)

	// Populate global query cache outside any transaction.
	_, rows, err := cat.Select(sel, nil)
	if err != nil || len(rows) != 1 || rows[0][0] != "initial" {
		t.Fatalf("initial select: rows=%v err=%v", rows, err)
	}

	// Start a transaction and update the row without committing.
	cat.BeginTransaction(42)
	updStmt, err := query.Parse("UPDATE items SET val = 'uncommitted' WHERE id = 1")
	if err != nil {
		t.Fatalf("parse update: %v", err)
	}
	if _, _, err := cat.Update(nil, updStmt.(*query.UpdateStmt), nil); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// Read-your-writes inside the active transaction must NOT hit stale cache.
	_, rows, err = cat.Select(sel, nil)
	if err != nil || len(rows) != 1 || rows[0][0] != "uncommitted" {
		t.Fatalf("in-txn select hit stale cache: rows=%v err=%v", rows, err)
	}

	// Roll back the transaction; a subsequent SELECT must NOT observe 'uncommitted' from cache.
	if err := cat.RollbackTransaction(); err != nil {
		t.Fatalf("RollbackTransaction: %v", err)
	}
	_, rows, err = cat.Select(sel, nil)
	if err != nil || len(rows) != 1 || rows[0][0] != "initial" {
		t.Fatalf("post-rollback select leaked dirty cached row: rows=%v err=%v", rows, err)
	}
}
