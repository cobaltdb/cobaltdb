package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// TestCrashDuringCheckpointIsRecoverable pins P2: pages are rewritten in
// place, and a crash part-way through a checkpoint's page writes left trees
// mixing old and new pages, so the next Open failed ("failed to load
// overflow page", checksum mismatch) before the WAL could be replayed. The
// rollback journal now restores the last consistent image first. Every
// instant between two data writes of the checkpoint is a crash point here:
// each image must open with every committed row.
func TestCrashDuringCheckpointIsRecoverable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "torn.db")
	ctx := context.Background()
	opts := func() *Options { return &Options{CoreStorage: CoreStorage{CacheSize: 4096, SyncMode: SyncOff}} }

	db, err := Open(path, opts())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	mustExec(t, db, "CREATE INDEX idx_t_v ON t (v)")
	pad := strings.Repeat("x", 100)
	insert := func(from, to int) {
		for i := from; i <= to; i++ {
			if _, err := db.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, fmt.Sprintf("%s%d", pad, i)); err != nil {
				t.Fatalf("insert %d: %v", i, err)
			}
		}
	}
	insert(1, 2000)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	insert(2001, 2200)

	// Capture the files at every data write of the next checkpoint.
	var images []string
	storage.DataWriteTestHook = func(dataPath string) {
		if dataPath != path {
			return
		}
		img := filepath.Join(dir, fmt.Sprintf("crash%03d", len(images)))
		if err := os.Mkdir(img, 0o700); err != nil {
			t.Errorf("mkdir: %v", err)
			return
		}
		for _, suffix := range []string{"", ".wal", "-journal"} {
			b, err := os.ReadFile(path + suffix)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				t.Errorf("copy %s: %v", suffix, err)
				return
			}
			if err := os.WriteFile(filepath.Join(img, "torn.db"+suffix), b, 0o600); err != nil {
				t.Errorf("write %s: %v", suffix, err)
				return
			}
		}
		images = append(images, img)
	}
	err = db.Checkpoint()
	storage.DataWriteTestHook = nil
	if err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(images) < 5 {
		t.Fatalf("captured only %d crash points; the checkpoint should write many pages", len(images))
	}

	// Every crash point is captured; opening every seventh (and the last)
	// keeps the test fast while still spreading over the whole checkpoint.
	for i, img := range images {
		if i%7 != 0 && i != len(images)-1 {
			continue
		}
		crashed, err := Open(filepath.Join(img, "torn.db"), opts())
		if err != nil {
			t.Fatalf("%s: open after a crash mid-checkpoint: %v", filepath.Base(img), err)
		}
		var n, idx int
		if err := crashed.QueryRow(ctx, "SELECT COUNT(*) FROM t").Scan(&n); err != nil {
			t.Fatalf("%s: count: %v", filepath.Base(img), err)
		}
		if err := crashed.QueryRow(ctx, "SELECT COUNT(*) FROM t WHERE v = ?", pad+"2150").Scan(&idx); err != nil {
			t.Fatalf("%s: indexed lookup: %v", filepath.Base(img), err)
		}
		if err := crashed.Close(); err != nil {
			t.Fatalf("%s: close: %v", filepath.Base(img), err)
		}
		if n != 2200 || idx != 1 {
			t.Fatalf("%s: %d rows (want 2200), indexed lookup %d (want 1)", filepath.Base(img), n, idx)
		}
	}
}

// TestCrashDuringEvictionWritesIsRecoverable covers the other in-place
// writers: with a cache far smaller than the table, every COMMIT's tree
// flush (explicit COMMITs flush the table tree) evicts dirty pages to the
// file between checkpoints. A crash at any
// of those writes must still open with every committed row.
func TestCrashDuringEvictionWritesIsRecoverable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "evict.db")
	ctx := context.Background()
	// SyncFull: every acknowledged COMMIT must already be durable in the WAL.
	opts := func() *Options { return &Options{CoreStorage: CoreStorage{CacheSize: 16, SyncMode: SyncFull}} }

	db, err := Open(path, opts())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
	pad := strings.Repeat("y", 200)

	type image struct {
		dir       string
		committed int
	}
	var images []image
	committed := 0
	writes := 0
	storage.DataWriteTestHook = func(dataPath string) {
		writes++
		if dataPath != path || writes%10 != 0 {
			return
		}
		img := filepath.Join(dir, fmt.Sprintf("crash%04d", writes))
		if err := os.Mkdir(img, 0o700); err != nil {
			t.Errorf("mkdir: %v", err)
			return
		}
		for _, suffix := range []string{"", ".wal", "-journal"} {
			b, err := os.ReadFile(path + suffix)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				t.Errorf("copy %s: %v", suffix, err)
				return
			}
			if err := os.WriteFile(filepath.Join(img, "evict.db"+suffix), b, 0o600); err != nil {
				t.Errorf("write %s: %v", suffix, err)
				return
			}
		}
		images = append(images, image{img, committed})
	}
	for i := 1; i <= 250; i++ {
		for _, stmt := range []string{"BEGIN", "INSERT INTO t VALUES (?, ?)", "COMMIT"} {
			var args []interface{}
			if stmt != "BEGIN" && stmt != "COMMIT" {
				args = []interface{}{i, pad}
			}
			if _, err := db.Exec(ctx, stmt, args...); err != nil {
				storage.DataWriteTestHook = nil
				t.Fatalf("row %d %s: %v", i, stmt, err)
			}
		}
		committed = i
		// Pages reach the file at checkpoints (COMMIT only writes the WAL);
		// with 16 cached pages a checkpoint evicts and rewrites many.
		if i%10 == 0 {
			if err := db.Checkpoint(); err != nil {
				storage.DataWriteTestHook = nil
				t.Fatalf("checkpoint after row %d: %v", i, err)
			}
		}
	}
	storage.DataWriteTestHook = nil
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(images) < 5 {
		t.Fatalf("captured only %d crash points; the small cache should force many writes", len(images))
	}

	for _, img := range images {
		crashed, err := Open(filepath.Join(img.dir, "evict.db"), opts())
		if err != nil {
			t.Fatalf("%s: open after a crash: %v", filepath.Base(img.dir), err)
		}
		var n int
		if err := crashed.QueryRow(ctx, "SELECT COUNT(*) FROM t").Scan(&n); err != nil {
			t.Fatalf("%s: count: %v", filepath.Base(img.dir), err)
		}
		_ = crashed.Close()
		// The insert in flight at the crash may or may not have committed.
		if n != img.committed && n != img.committed+1 {
			t.Fatalf("%s: %d rows, want %d or %d", filepath.Base(img.dir), n, img.committed, img.committed+1)
		}
	}
}
