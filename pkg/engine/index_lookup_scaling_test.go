package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// indexLookupTime builds a table of rows rows with a non-unique index on g
// (40 rows per value) and times 300 lookups through it.
func indexLookupTime(t *testing.T, rows int) time.Duration {
	t.Helper()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	exec := func(s string) {
		t.Helper()
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	exec("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER)")
	exec("CREATE INDEX t_g ON t (g)")
	for i := 0; i < rows; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO t VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d,%d)", j, j%(rows/40))
		}
		exec(sb.String())
	}
	lookup := func(g int) {
		t.Helper()
		r, err := db.Query(ctx, "SELECT id FROM t WHERE g = ?", g)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for r.Next() {
			n++
		}
		r.Close()
		if n != 40 {
			t.Fatalf("g = %d returned %d rows, want 40", g, n)
		}
	}
	lookup(0) // the first lookup builds the index's sorted key set
	start := time.Now()
	for i := 0; i < 300; i++ {
		lookup((i * 7) % (rows / 40))
	}
	return time.Since(start)
}

// A lookup through a non-unique index walked every key of the index tree
// (hash shards) and sorted the matches, so it slowed down linearly with the
// table: 10 ms per lookup at 200,000 rows. It now reads only the keys in
// range: 40x more rows must not make it anywhere near 40x slower.
func TestIndexLookupDoesNotScanIndex(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a 160,000-row table")
	}
	small := indexLookupTime(t, 4000)
	big := indexLookupTime(t, 160000)
	t.Logf("300 lookups: %v at 4,000 rows, %v at 160,000 rows", small, big)
	if big > 8*small+50*time.Millisecond {
		t.Errorf("index lookups took %v at 160,000 rows vs %v at 4,000; the lookup walks the whole index", big, small)
	}
}
