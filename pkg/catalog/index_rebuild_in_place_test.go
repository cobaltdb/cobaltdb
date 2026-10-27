package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// TestIndexRebuildKeepsTheTreeObject: rebuildTableIndexesLocked (used when
// a failed statement is rolled back and after WAL replay) swapped each index
// for a new tree. A transaction that cached the old index tree then applied
// its COMMIT's index updates there, so they vanished. The rebuild now
// rewrites the existing tree in place.
func TestIndexRebuildKeepsTheTreeObject(t *testing.T) {
	c := newTestCatalog(t)
	createTestTable(t, c, "items", []*query.ColumnDef{
		{Name: "id", Type: query.TokenInteger, PrimaryKey: true},
		{Name: "name", Type: query.TokenText},
	})
	if err := c.CreateIndex(&query.CreateIndexStmt{Index: "idx_items_name", Table: "items", Columns: []string{"name"}}); err != nil {
		t.Fatal(err)
	}
	for i, name := range []string{"a", "b", "c"} {
		insertTestRow(t, c, "items", []query.Expression{&query.NumberLiteral{Value: float64(i + 1)}, &query.StringLiteral{Value: name}})
	}

	held := c.indexTrees["idx_items_name"]
	root := c.indexes["idx_items_name"].RootPageID
	// Stale entry the rebuild must drop.
	if err := held.Put([]byte("zzz\x00stale"), []byte("stale")); err != nil {
		t.Fatal(err)
	}

	c.mu.Lock()
	err := c.rebuildTableIndexesLocked("items")
	c.mu.Unlock()
	if err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if c.indexTrees["idx_items_name"] != held || c.indexes["idx_items_name"].RootPageID != root {
		t.Fatal("rebuild replaced the index tree; holders of the old tree lose their writes")
	}
	iter, err := held.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for iter.HasNext() {
		key, _, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		if string(key) == "zzz\x00stale" {
			t.Fatal("rebuild kept an entry no row produces")
		}
		n++
	}
	iter.Close()
	if n != 3 {
		t.Fatalf("index holds %d entries after rebuild, want 3", n)
	}
}
