package engine

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
)

// TestLazyPartitionTreeCreationIsSafeUnderConcurrentReads: a partition that
// has never held a row has no persisted root, so after a reopen its tree is
// created by the first INSERT routed to it. That INSERT holds only the
// catalog's read lock, and it added the tree to the catalog's tree map while
// concurrent SELECTs, holding the same read lock, read that map.
func TestLazyPartitionTreeCreationIsSafeUnderConcurrentReads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lazy.db")
	ctx := context.Background()
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE pm (id INTEGER PRIMARY KEY, region INTEGER) PARTITION BY RANGE (region) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (30), PARTITION pmax VALUES LESS THAN (MAXVALUE))`)
	mustExec(t, db, "CREATE TABLE other (id INTEGER PRIMARY KEY)")
	mustExec(t, db, "INSERT INTO pm VALUES (1, 5)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				var n int
				_ = db.QueryRow(ctx, "SELECT COUNT(*) FROM other").Scan(&n)
				_ = db.QueryRow(ctx, "SELECT COUNT(*) FROM pm").Scan(&n)
			}
		}()
	}
	for i, region := range []int{15, 25, 99} {
		if _, err := db.Exec(ctx, "INSERT INTO pm VALUES (?, ?)", 10+i, region); err != nil {
			t.Fatalf("insert into empty partition: %v", err)
		}
	}
	close(stop)
	wg.Wait()
	var n int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM pm").Scan(&n); err != nil || n != 4 {
		t.Fatalf("COUNT = %d, %v; want 4", n, err)
	}
}
