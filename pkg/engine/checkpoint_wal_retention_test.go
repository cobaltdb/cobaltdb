package engine

import (
	"context"
	"errors"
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

// When Close cannot save the catalog it must keep the WAL instead of
// checkpointing it away, so every acknowledged write is replayed on reopen.
// Previously Close truncated the WAL anyway: a table past the old ~4 MiB
// tree limit lost every row this way.
func TestCloseKeepsWALWhenCatalogSaveFails(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "save-fails.db")
	ctx := context.Background()

	db, err := Open(dbPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const rows = 200
	for i := 0; i < rows; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO t VALUES (?, 'x')", i); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	orig := closeCatalogSave
	closeCatalogSave = func(*DB) error { return errors.New("injected catalog save failure") }
	closeErr := db.Close()
	closeCatalogSave = orig
	if closeErr == nil {
		t.Fatal("Close reported success although the catalog save failed")
	}
	st, err := os.Stat(dbPath + ".wal")
	if err != nil {
		t.Fatalf("WAL after failed save: %v", err)
	}
	if st.Size() <= 64 {
		t.Fatalf("WAL truncated to %d bytes after a failed save; it must be kept for replay", st.Size())
	}

	recovered, err := Open(dbPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("reopen after failed save: %v", err)
	}
	defer recovered.Close()
	assertScalar(t, recovered, "SELECT COUNT(*) FROM t", int64(rows))
}

// A table past ~4 MiB serialized could not be persisted at all: its tree's
// overflow page list no longer fit in the root page, so checkpoint, COMMIT,
// backup and Close failed (P1). Large trees now use the v2 root format.
func TestLargeTablePersistsThroughCheckpointAndClose(t *testing.T) {
	if testing.Short() {
		t.Skip("writes ~6 MB")
	}
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "large.db")
	ctx := context.Background()
	db, err := Open(dbPath, durabilityTestOptions())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "CREATE INDEX idx_pad ON t(pad)"); err != nil {
		t.Fatal(err)
	}
	const rows = 6000
	pad := strings.Repeat("x", 1000)
	for i := 0; i < rows; i += 100 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO t VALUES ")
		for j := i; j < i+100; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, '%s%d')", j, pad, j)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatalf("insert at %d: %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint of a large table: %v", err)
	}
	crashPath := filepath.Join(dir, "crash.db")
	copyDBFilesForCrashImage(t, dbPath, crashPath)
	if err := db.Close(); err != nil {
		t.Fatalf("close of a large table: %v", err)
	}

	for _, path := range []string{dbPath, crashPath} {
		reopened, err := Open(path, durabilityTestOptions())
		if err != nil {
			t.Fatalf("reopen %s: %v", filepath.Base(path), err)
		}
		assertScalar(t, reopened, "SELECT COUNT(*) FROM t", int64(rows))
		if n := countQueryRows(t, reopened, fmt.Sprintf("SELECT id FROM t WHERE pad = '%s%d'", pad, rows-1)); n != 1 {
			t.Errorf("%s: index lookup rows = %d, want 1", filepath.Base(path), n)
		}
		_ = reopened.Close()
	}
}
