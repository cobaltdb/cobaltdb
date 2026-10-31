package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// An UPDATE changing a composite primary key inside a transaction
// read-locked the catalog a second time (bufferUpdateEntry) while its caller
// held the lock: with a DDL statement queued for the write lock in between,
// both waited forever and every later statement behind them.
func TestPrimaryKeyUpdatesDoNotDeadlockWithDDL(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "dd.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE cpk (a INT, b INT, v INT, PRIMARY KEY (a, b))")
	mustExec(t, db, ctx, "CREATE TABLE other (id INT PRIMARY KEY, x INT)")
	for i := 0; i < 50; i++ {
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO cpk VALUES (%d, 0, 0)", i))
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for n := 0; !stop.Load(); n++ {
				tx, err := db.Begin(ctx)
				if err != nil {
					continue
				}
				a := (w*13 + n) % 50
				if _, err := tx.Exec(ctx, fmt.Sprintf("UPDATE cpk SET b = b + 1 WHERE a = %d", a)); err != nil {
					_ = tx.Rollback()
					continue
				}
				_ = tx.Commit()
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			_, _ = db.Exec(ctx, fmt.Sprintf("CREATE INDEX oix%d ON other (x)", i))
			_, _ = db.Exec(ctx, fmt.Sprintf("DROP INDEX oix%d", i))
		}
	}()
	done := make(chan struct{})
	go func() {
		time.Sleep(3 * time.Second)
		stop.Store(true)
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("primary-key UPDATEs and DDL deadlocked")
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM cpk"); got != "50" {
		t.Errorf("rows: %s", got)
	}
}
