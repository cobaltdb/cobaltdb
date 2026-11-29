package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A transaction's buffered rows live in memory until COMMIT, and Zabbix's
// install (one transaction of 286,000 rows) took the server past 1 GB.
// Each INSERT statement added a 712-byte undo entry for the AUTO_INCREMENT
// counter, which a rollback never restores; the transaction manager kept a
// second copy of every row; and each row lock made a wake-up channel that
// is needed only when another transaction waits. One-row INSERTs held
// ~1,900 bytes per row of this table, then ~850; the pending-write maps
// now hold positions instead of copies of each write (~780), and an
// INSERT notes the key it found absent on its write instead of in the
// read set (~600).
func TestLargeTransactionMemoryPerRow(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "m.db"), engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE h (id BIGINT PRIMARY KEY, itemid BIGINT, clock INT, value VARCHAR(255), KEY h1 (itemid, clock))")
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const n = 50000
	for i := range n {
		if _, err := tx.Exec(ctx, "INSERT INTO h VALUES (?, ?, ?, ?)", i, i%500, 1700000000+i, fmt.Sprintf("value %d some text here", i)); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	perRow := (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / n
	t.Logf("%d bytes per buffered row", perRow)
	if perRow > 800 {
		t.Errorf("a buffered row holds %d bytes, want under 800", perRow)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var count int64
	rows, err := db.Query(ctx, "SELECT COUNT(*) FROM h WHERE itemid = 7")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		if err := rows.Scan(&count); err != nil {
			t.Fatal(err)
		}
	}
	rows.Close()
	if count != n/500 {
		t.Errorf("COUNT(*) for itemid 7 = %d, want %d", count, n/500)
	}
}

// COMMIT of a large transaction allocated far more than its rows: the
// batch path sized five maps keyed by tree name for the number of writes
// (~100 MB each per 1M rows), a paged tree's PutBatch copied every key and
// value before handing the originals to the node pages, and the WAL
// records were all built and then formatted into one buffer. A 1M row
// INSERT ... SELECT peaked at 4.2 GB, now 3.2; this commit allocated
// ~3,400 bytes per row, now ~1,600.
func TestLargeTransactionCommitAllocations(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "c.db"), engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE h (id BIGINT PRIMARY KEY, itemid BIGINT, value VARCHAR(255), KEY h1 (itemid))")
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const n = 50000
	for i := 0; i < n; i += 500 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO h VALUES ")
		for j := i; j < i+500; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d, 'value %d some text here')", j, j%500, j)
		}
		if _, err := tx.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	perRow := int64(after.TotalAlloc-before.TotalAlloc) / n
	t.Logf("COMMIT allocated %d bytes per row", perRow)
	if perRow > 2200 {
		t.Errorf("COMMIT allocated %d bytes per row, want under 2200", perRow)
	}
}
