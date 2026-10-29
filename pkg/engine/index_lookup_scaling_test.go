package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// indexLookupTime builds a table of rows rows with a non-unique index on g
// (40 rows per value) and times 300 lookups and counts through it.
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
		var count int64
		if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM t WHERE g = ?", g).Scan(&count); err != nil || count != 40 {
			t.Fatalf("COUNT(*) for g = %d: %d, %v; want 40", g, count, err)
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
// range. SELECT COUNT(*) with the same WHERE scanned the whole table (130
// ms at 160,000 rows); it now counts the index's rows. 40x more rows must
// not make either anywhere near 40x slower.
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
