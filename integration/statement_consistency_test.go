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

// A SELECT saw part of a concurrent commit (fractured reads, ROUND-3 T4):
// commits apply their rows one at a time and SELECT scans without the
// catalog lock, so SUM(bal) over accounts whose total never changes
// returned wrong totals. Each SELECT now sees every commit entirely or not
// at all.
func TestSelectSeesWholeCommits(t *testing.T) {
	for _, mode := range []string{"disk", "memory"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "disk" {
				path = filepath.Join(t.TempDir(), "sc.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			const n, start = 40, 100
			mustExec(t, db, ctx, "CREATE TABLE acct (id INT PRIMARY KEY, bal INT)")
			mustExec(t, db, ctx, "CREATE TABLE other (id INT PRIMARY KEY, bal INT)")
			for i := 1; i <= n; i++ {
				mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO acct VALUES (%d, %d)", i, start))
				mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO other VALUES (%d, %d)", i, start))
			}
			var stop atomic.Bool
			var wrong, reads atomic.Int64
			var wg sync.WaitGroup
			for w := 0; w < 4; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					for k := 0; !stop.Load(); k++ {
						x, y := 1+(w*7+k)%n, 1+(w*13+k*5)%n
						if x == y {
							continue
						}
						if mode == "memory" {
							// One autocommit statement moving money between two rows,
							// and one moving it between two tables (a trigger-free
							// multi-table effect needs a transaction: see disk).
							_, _ = db.Exec(ctx, fmt.Sprintf("UPDATE acct SET bal = bal + CASE WHEN id = %d THEN -1 ELSE 1 END WHERE id IN (%d, %d)", x, x, y))
							continue
						}
						tx, err := db.Begin(ctx)
						if err != nil {
							continue
						}
						_, e1 := tx.Exec(ctx, fmt.Sprintf("UPDATE acct SET bal = bal - 1 WHERE id = %d", x))
						_, e2 := tx.Exec(ctx, fmt.Sprintf("UPDATE acct SET bal = bal + 1 WHERE id = %d", y))
						_, e3 := tx.Exec(ctx, fmt.Sprintf("UPDATE other SET bal = bal - 1 WHERE id = %d", x))
						_, e4 := tx.Exec(ctx, fmt.Sprintf("UPDATE other SET bal = bal + 1 WHERE id = %d", y))
						if e1 != nil || e2 != nil || e3 != nil || e4 != nil {
							_ = tx.Rollback()
							continue
						}
						_ = tx.Commit()
					}
				}(w)
			}
			// Single-table reads run on atomic copies of the table
			// (catalog_atomic_scan.go); index lookups are checked by
			// version.
			queries := []string{
				"SELECT SUM(bal) FROM acct",
				"SELECT SUM(bal) FROM acct WHERE id > 0",
				"SELECT SUM(a.bal) + SUM(o.bal) FROM acct a JOIN other o ON o.id = a.id",
				"SELECT SUM(bal) FROM acct WHERE bal > -1000000",
				"SELECT SUM(bal) FROM acct GROUP BY id > 1000",
				"SELECT SUM(bal) FROM acct WHERE id IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40)",
			}
			want := []int64{n * start, n * start, 2 * n * start, n * start, n * start, n * start}
			for r := 0; r < 4; r++ {
				wg.Add(1)
				go func(r int) {
					defer wg.Done()
					for k := 0; !stop.Load(); k++ {
						q := queries[(r+k)%len(queries)]
						if mode == "memory" && q == queries[2] {
							continue
						}
						rows, err := db.Query(ctx, q)
						if err != nil {
							continue
						}
						var got int64
						if rows.Next() {
							_ = rows.Scan(&got)
						}
						rows.Close()
						reads.Add(1)
						if got != want[(r+k)%len(queries)] {
							wrong.Add(1)
						}
					}
				}(r)
			}
			time.Sleep(3 * time.Second)
			stop.Store(true)
			wg.Wait()
			if wrong.Load() > 0 {
				t.Errorf("%d of %d SELECTs saw a partial commit", wrong.Load(), reads.Load())
			}
			t.Logf("%d reads", reads.Load())
		})
	}
}
