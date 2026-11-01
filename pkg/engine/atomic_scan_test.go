package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A long read of one table under steady writes was rerun after every
// disturbed try and finally run with every write excluded (a report over
// a million rows: 2.3 s alone, 9.4 s under writes, writes stalled 2.3 s).
// It now reads an atomic copy of the table: one run, writes go on, and the
// result is still consistent.
func TestLongSingleTableReadUsesAtomicCopy(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "as.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER, grp INTEGER)"); err != nil {
		t.Fatal(err)
	}
	const n, start = 20000, 10
	for i := 0; i < n; i += 1000 {
		var b strings.Builder
		b.WriteString("INSERT INTO acct VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, "(%d, %d, %d)", j+1, start, j%7)
		}
		if _, err := db.Exec(ctx, b.String()); err != nil {
			t.Fatal(err)
		}
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	var writes atomic.Int64
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for k := 0; !stop.Load(); k++ {
				x, y := 1+(w*7919+k*104729)%n, 1+(w*15485863+k*7)%n
				if x == y {
					continue
				}
				tx, err := db.Begin(ctx)
				if err != nil {
					continue
				}
				_, e1 := tx.Exec(ctx, "UPDATE acct SET bal = bal - 1 WHERE id = ?", x)
				_, e2 := tx.Exec(ctx, "UPDATE acct SET bal = bal + 1 WHERE id = ?", y)
				if e1 != nil || e2 != nil {
					_ = tx.Rollback()
					continue
				}
				if tx.Commit() == nil {
					writes.Add(1)
				}
			}
		}(w)
	}
	time.Sleep(200 * time.Millisecond)

	before := readsWithWritesExcluded.Load()
	queries := []string{
		"SELECT grp, SUM(bal) FROM acct GROUP BY grp ORDER BY grp",
		"SELECT SUM(bal) FROM acct WHERE bal > -1000",
		"SELECT COUNT(*), SUM(bal) FROM acct",
	}
	for r := 0; r < 20; r++ {
		q := queries[r%len(queries)]
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		var total int64
		for rows.Next() {
			vals := make([]interface{}, len(rows.Columns()))
			ptrs := make([]interface{}, len(vals))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			switch v := vals[len(vals)-1].(type) {
			case int64:
				total += v
			case float64:
				total += int64(v)
			}
		}
		rows.Close()
		if total != n*start {
			t.Fatalf("%s: total %d, want %d (partial commit seen)", q, total, n*start)
		}
	}
	stop.Store(true)
	wg.Wait()
	if writes.Load() == 0 {
		t.Fatal("no writes ran during the reads")
	}
	if got := readsWithWritesExcluded.Load() - before; got != 0 {
		t.Fatalf("%d long reads ran with writes excluded, want 0 (atomic copies)", got)
	}
}
