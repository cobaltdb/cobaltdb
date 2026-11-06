package engine

import (
	"context"
	"path/filepath"
	"runtime"
	"testing"
)

// A transaction encodes its buffered rows into an arena. When the arena was
// full it was copied whole into a new one with room for one more row, and
// every buffered row kept its copy alive, so n INSERTs in one transaction
// allocated and held O(n^2) bytes: 20,000 small rows ran a 3 GB process out
// of memory. 5,000 rows allocated 969 MB; they now allocate about 33 MB.
func TestTransactionInsertMemoryIsLinear(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "mem.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, s TEXT)"); err != nil {
		t.Fatal(err)
	}
	const rows = 5000
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= rows; i++ {
		if _, err := tx.Exec(ctx, "INSERT INTO t VALUES (?, ?, ?)", i, i*7, "row"); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	got := after.TotalAlloc - before.TotalAlloc
	t.Logf("%d INSERTs allocated %d KB", rows, got>>10)
	if got > 100<<20 {
		t.Fatalf("%d INSERTs in one transaction allocated %d MB, want under 100 MB", rows, got>>20)
	}
	var n int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM t WHERE v = id * 7 AND s = 'row'").Scan(&n); err != nil || n != rows {
		t.Fatalf("rows after commit: %d, %v; want %d", n, err, rows)
	}
}
