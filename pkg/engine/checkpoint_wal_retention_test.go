package engine

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// copyDBFilesForCrashImage copies the data file and its sidecars while the
// source database is still open, producing the on-disk state a crash at this
// instant would leave behind. (The live handle's exclusive file lock rules
// out reopening the original path in-process.) The WAL is copied first: a
// checkpoint truncates it only after the data file holds its effects, so this
// order can never pair a truncated WAL with a stale data file.
func copyDBFilesForCrashImage(t *testing.T, src, dst string) {
	t.Helper()
	for _, suffix := range []string{".wal", "", ".salt"} {
		in, err := os.Open(src + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatalf("open %s: %v", src+suffix, err)
		}
		out, err := os.Create(dst + suffix)
		if err != nil {
			in.Close()
			t.Fatalf("create %s: %v", dst+suffix, err)
		}
		_, copyErr := io.Copy(out, in)
		in.Close()
		if err := out.Close(); err != nil {
			t.Fatalf("close %s: %v", dst+suffix, err)
		}
		if copyErr != nil {
			t.Fatalf("copy %s: %v", src+suffix, copyErr)
		}
	}
}

// A checkpoint truncates the WAL, so it must also flush secondary-index trees.
// Previously only table trees were flushed: after a crash the full scan found
// every row while an index lookup found none.
func TestCheckpointFlushesIndexTreesBeforeTruncatingWAL(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	ctx := context.Background()

	db, err := Open(dbPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, c TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(ctx, "CREATE INDEX idx_c ON t(c)"); err != nil {
		t.Fatalf("create index: %v", err)
	}
	for i := 1; i <= 50; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, "k"); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}

	crashPath := filepath.Join(dir, "crash.db")
	copyDBFilesForCrashImage(t, dbPath, crashPath)

	recovered, err := Open(crashPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("open crash image: %v", err)
	}
	defer recovered.Close()
	// Iterate rows rather than COUNT(*): the COUNT fast path does not read
	// the index, so only a row-returning lookup exposes a lost index.
	if n := countQueryRows(t, recovered, "SELECT id FROM t"); n != 50 {
		t.Fatalf("full scan rows = %d, want 50", n)
	}
	if n := countQueryRows(t, recovered, "SELECT id FROM t WHERE c = 'k'"); n != 50 {
		t.Fatalf("index lookup rows = %d, want 50", n)
	}
}

func countQueryRows(t *testing.T, db *DB, query string) int {
	t.Helper()
	rows, err := db.Query(context.Background(), query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
	}
	return n
}

// When Close cannot save the catalog (here: a table too large for the
// single-root-page tree format), it must keep the WAL instead of
// checkpointing it away, so every acknowledged write is replayed on reopen.
// Previously Close truncated the WAL anyway and all rows were lost.
func TestCloseKeepsWALWhenCatalogSaveFails(t *testing.T) {
	if testing.Short() {
		t.Skip("writes ~5 MB")
	}
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "big.db")
	ctx := context.Background()

	db, err := Open(dbPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const rows = 5000
	pad := strings.Repeat("x", 1000)
	for i := 0; i < rows; i += 50 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO t VALUES ")
		for j := i; j < i+50; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, '%s')", j, pad)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatalf("insert batch at %d: %v", i, err)
		}
	}

	closeErr := db.Close()
	if closeErr == nil {
		// The tree format limit was lifted; the reopen check below still
		// guards the durability contract.
		t.Log("Close succeeded; table fit in the tree format")
	}

	recovered, err := Open(dbPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("reopen after Close (close err: %v): %v", closeErr, err)
	}
	defer recovered.Close()
	assertScalar(t, recovered, "SELECT COUNT(*) FROM t", int64(rows))
}
