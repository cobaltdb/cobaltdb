package catalog

import (
	"context"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Lock order is commit locks -> forUpdateMu -> c.mu. VACUUM held c.mu
// shared while it took commit locks, so a commit (holding commit locks,
// waiting for forUpdateMu), column DDL (holding forUpdateMu, waiting for
// c.mu) and VACUUM (holding c.mu, waiting for a commit lock) froze the
// server. VACUUM must not hold c.mu while it waits for a commit lock.
func TestVacuumHoldsNoCatalogLockWhileWaitingForCommitLock(t *testing.T) {
	ctx := context.Background()
	pool := storage.NewBufferPool(4096, storage.NewMemory())
	defer pool.Close()
	tree, _ := btree.NewBTree(pool)
	c := New(tree, pool, nil)
	if err := c.CreateTable(&query.CreateTableStmt{
		Table:   "vl",
		Columns: []*query.ColumnDef{{Name: "id", Type: query.TokenInteger, PrimaryKey: true}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Insert(ctx, &query.InsertStmt{Table: "vl", Columns: []string{"id"},
		Values: [][]query.Expression{{&query.NumberLiteral{Value: 1}}}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Delete(ctx, &query.DeleteStmt{Table: "vl"}, nil); err != nil {
		t.Fatal(err)
	}

	// Hold the tombstone's commit lock, as a committing transaction would.
	shard := c.commitLockIdx("vl", formatKey(1))
	c.commitMu[shard].Lock()
	done := make(chan error, 1)
	go func() { done <- c.VacuumTable("vl", 0) }()
	time.Sleep(100 * time.Millisecond) // VACUUM reaches the commit lock

	got := make(chan struct{})
	go func() {
		c.mu.Lock() // column DDL
		c.mu.Unlock()
		close(got)
	}()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		c.commitMu[shard].Unlock()
		t.Fatal("VACUUM held the catalog lock while waiting for a commit lock")
	}
	c.commitMu[shard].Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
