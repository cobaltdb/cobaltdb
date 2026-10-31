package catalog

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ListTablesNeedingVacuum held c.mu.RLock and read-locked it again through
// GetDeadTupleRatio -> GetTable. Once a DDL statement queued for the write
// lock between the two, the second RLock waited for the writer and the
// writer for the first RLock: the auto-vacuum job froze the whole catalog
// (a server under periodic DDL stopped answering). The same pattern was in
// bufferUpdateEntry for primary-key changes.
func TestVacuumStatsDoNotDeadlockWithDDL(t *testing.T) {
	c := newTestCatalog(t)
	for i := 0; i < 20; i++ {
		if err := c.CreateTable(&query.CreateTableStmt{Table: fmt.Sprintf("v%d", i), Columns: []*query.ColumnDef{{Name: "id", Type: query.TokenInteger, PrimaryKey: true}, {Name: "x", Type: query.TokenInteger}}}); err != nil {
			t.Fatal(err)
		}
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			c.ListTablesNeedingVacuum(0.5)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			name := fmt.Sprintf("ix%d", i)
			_ = c.CreateIndex(&query.CreateIndexStmt{Index: name, Table: "v1", Columns: []string{"x"}})
			_ = c.DropIndex(name)
		}
	}()
	done := make(chan struct{})
	go func() {
		time.Sleep(2 * time.Second)
		stop.Store(true)
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("ListTablesNeedingVacuum and DDL deadlocked on the catalog lock")
	}
}
