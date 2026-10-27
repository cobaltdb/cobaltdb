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

func openReadAtomicityDB(t *testing.T, disk bool) *engine.DB {
	t.Helper()
	path := ":memory:"
	if disk {
		path = filepath.Join(t.TempDir(), "atomicity.db")
	}
	db, err := engine.Open(path, &engine.Options{CacheSize: 1024})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestForUpdateMixedWithAutocommitLosesNoUpdate pins a lost update between
// SELECT ... FOR UPDATE transactions and concurrent autocommit writes. FOR
// UPDATE recorded its read set in a pass separate from the scan that produced
// the returned rows; a write landing between the two let the transaction
// record a newer value than the one it returned, so commit validation passed
// and the transaction overwrote the concurrent write (on :memory:, ~0.5% of
// commits lost an increment).
func TestForUpdateMixedWithAutocommitLosesNoUpdate(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk=%v", disk), func(t *testing.T) {
			db := openReadAtomicityDB(t, disk)
			ctx := context.Background()
			mustExec(t, db, ctx, "CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER)")
			mustExec(t, db, ctx, "INSERT INTO acct VALUES (1, 1000)")

			deadline := time.Now().Add(1500 * time.Millisecond)
			var commits, autos int64
			var wg sync.WaitGroup
			for w := 0; w < 3; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for time.Now().Before(deadline) {
						tx, err := db.Begin(ctx)
						if err != nil {
							continue
						}
						rows, err := tx.Query(ctx, "SELECT bal FROM acct WHERE id = 1 FOR UPDATE")
						if err != nil {
							_ = tx.Rollback()
							continue
						}
						var v int64
						n := 0
						for rows.Next() {
							n++
							_ = rows.Scan(&v)
						}
						rows.Close()
						if n != 1 {
							_ = tx.Rollback()
							continue
						}
						if _, err := tx.Exec(ctx, "UPDATE acct SET bal = ? WHERE id = 1", v-1); err != nil {
							_ = tx.Rollback()
							continue
						}
						if tx.Commit() == nil {
							atomic.AddInt64(&commits, 1)
						}
					}
				}()
			}
			for w := 0; w < 2; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for time.Now().Before(deadline) {
						if _, err := db.Exec(ctx, "UPDATE acct SET bal = bal + 1 WHERE id = 1"); err == nil {
							atomic.AddInt64(&autos, 1)
						}
					}
				}()
			}
			wg.Wait()

			var final int64
			if err := db.QueryRow(ctx, "SELECT bal FROM acct WHERE id = 1").Scan(&final); err != nil {
				t.Fatalf("final read: %v", err)
			}
			want := 1000 + autos - commits
			if final != want {
				t.Fatalf("final balance %d, want %d (%d FOR UPDATE commits, %d autocommit increments): updates were lost",
					final, want, commits, autos)
			}
			if commits == 0 || autos == 0 {
				t.Fatalf("no contention exercised: %d commits, %d autocommits", commits, autos)
			}
		})
	}
}
