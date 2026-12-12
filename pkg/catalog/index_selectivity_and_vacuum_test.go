package catalog

import (
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestFindUsableIndex_PrefersHighSelectivityAndUniqueOverLeftmost(t *testing.T) {
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(64, backend)
	tree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatalf("NewBTree: %v", err)
	}
	cat := New(tree, pool, nil)

	for _, sql := range []string{
		"CREATE TABLE users (id INTEGER PRIMARY KEY, status TEXT, code TEXT, email TEXT)",
		"CREATE INDEX idx_status ON users (status)",
		"CREATE INDEX idx_code ON users (code)",
		"CREATE UNIQUE INDEX idx_email ON users (email)",
	} {
		stmt, err := query.Parse(sql)
		if err != nil {
			t.Fatalf("parse %s: %v", sql, err)
		}
		switch s := stmt.(type) {
		case *query.CreateTableStmt:
			if err := cat.CreateTable(s); err != nil {
				t.Fatalf("CreateTable: %v", err)
			}
		case *query.CreateIndexStmt:
			if err := cat.CreateIndex(s); err != nil {
				t.Fatalf("CreateIndex: %v", err)
			}
		}
	}

	// Insert 100 rows: status has only 2 distinct values, code has 100 distinct values.
	for i := 1; i <= 100; i++ {
		st := "active"
		if i%2 == 0 {
			st = "inactive"
		}
		ins, _ := query.Parse(fmt.Sprintf("INSERT INTO users VALUES (%d, '%s', 'code-%d', 'u%d@example.com')", i, st, i, i))
		if _, _, err := cat.Insert(nil, ins.(*query.InsertStmt), nil); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	// Run ANALYZE TABLE so Catalog.stats records DistinctCount(status)=2 vs DistinctCount(code)=100.
	if err := cat.Analyze("users"); err != nil {
		t.Fatalf("Analyze: %v", err)
	}

	// Even though status appears FIRST in WHERE, idx_code (100 distinct) must win over idx_status (2 distinct).
	sel1, _ := query.Parse("SELECT id FROM users WHERE status = 'active' AND code = 'code-42'")
	idxName, colName, _ := cat.findUsableIndexWithArgs("users", sel1.(*query.SelectStmt).Where, nil)
	if idxName != "idx_code" || colName != "code" {
		t.Fatalf("expected high-cardinality idx_code/code to beat idx_status, got %s/%s", idxName, colName)
	}

	// UNIQUE index on email must win over non-unique idx_code even when email is on the right.
	sel2, _ := query.Parse("SELECT id FROM users WHERE code = 'code-42' AND email = 'u42@example.com'")
	idxName, colName, _ = cat.findUsableIndexWithArgs("users", sel2.(*query.SelectStmt).Where, nil)
	if colName != "email" {
		t.Fatalf("expected UNIQUE index on email to beat non-unique idx_code, got %s/%s", idxName, colName)
	}
}

func TestVacuumTree_ChunkedRemovesAllTombstonesAndPreservesLiveRows(t *testing.T) {
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(128, backend)
	tree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatalf("NewBTree: %v", err)
	}
	cat := New(tree, pool, nil)

	createStmt, _ := query.Parse("CREATE TABLE logs (id INTEGER PRIMARY KEY, body TEXT)")
	if err := cat.CreateTable(createStmt.(*query.CreateTableStmt)); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}
	for i := 1; i <= 50; i++ {
		ins, _ := query.Parse(fmt.Sprintf("INSERT INTO logs VALUES (%d, 'row-%d')", i, i))
		if _, _, err := cat.Insert(nil, ins.(*query.InsertStmt), nil); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	del, _ := query.Parse("DELETE FROM logs WHERE id <= 30")
	if _, _, err := cat.Delete(nil, del.(*query.DeleteStmt), nil); err != nil {
		t.Fatalf("delete: %v", err)
	}

	// Vacuum with future horizon removes all 30 tombstones while keeping 20 live rows.
	if err := cat.vacuumTree("logs", cat.tableTrees["logs"], time.Now().Unix()+3600); err != nil {
		t.Fatalf("vacuumTree: %v", err)
	}

	sel, _ := query.Parse("SELECT COUNT(*) FROM logs")
	_, rows, err := cat.Select(sel.(*query.SelectStmt), nil)
	if err != nil || len(rows) != 1 || fmt.Sprint(rows[0][0]) != "20" {
		t.Fatalf("expected 20 live rows after chunked vacuum, got rows=%v err=%v", rows, err)
	}
	if cat.tableTrees["logs"].Size() != 20 {
		t.Fatalf("expected physical tree size 20 after vacuum, got %d", cat.tableTrees["logs"].Size())
	}
}
