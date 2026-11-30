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

func fillPageReuseTable(t *testing.T, db *DB, table string, rows int) {
	t.Helper()
	pad := strings.Repeat("x", 200)
	for i := 0; i < rows; i += 100 {
		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s VALUES ", table)
		for j := 0; j < 100 && i+j < rows; j++ {
			if j > 0 {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d,'%s')", i+j+1, pad)
		}
		mustExec(t, db, sb.String())
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

// TestDataFileStopsGrowingWhenPagesAreFreed pins P7: there was no free list,
// so every page a tree stopped using leaked and the file only grew — a
// fill/DELETE/VACUUM cycle on a constant working set, or a CREATE/fill/DROP
// cycle across restarts, grew it without bound. Pages a shrinking tree drops
// are reused at once; pages of dropped tables are reclaimed on the next open.
func TestDataFileStopsGrowingWhenPagesAreFreed(t *testing.T) {
	t.Run("delete and vacuum", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "vacuum.db")
		db, err := Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
		var sizes []int64
		for cycle := 0; cycle < 5; cycle++ {
			fillPageReuseTable(t, db, "t", 2000)
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			mustExec(t, db, "DELETE FROM t")
			mustExec(t, db, "VACUUM")
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			sizes = append(sizes, fileSize(t, path))
		}
		if sizes[4] > sizes[1] {
			t.Fatalf("file kept growing across identical cycles: %v", sizes)
		}
	})
	t.Run("drop across restarts", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "drop.db")
		var sizes []int64
		for cycle := 0; cycle < 5; cycle++ {
			db, err := Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			mustExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
			mustExec(t, db, "CREATE INDEX idx_t_v ON t (v)")
			fillPageReuseTable(t, db, "t", 2000)
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			mustExec(t, db, "DROP TABLE t")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			sizes = append(sizes, fileSize(t, path))
		}
		// The catalog tree may take a page or two, and with paged trees a
		// dropped tree's pages come back at the next open, so a cycle's peak
		// can take a few pages past the free list until it settles; each
		// cycle writes hundreds of pages, which a leak would add every time.
		if grown := sizes[4] - sizes[1]; grown > 32*storage.PageSize {
			t.Fatalf("file kept growing across identical cycles: %v", sizes)
		}
	})
}

// TestReusedPagesSurviveCrashes: a page one tree frees is reused by another
// before the next checkpoint, so a crash then leaves the file with pages that
// belong to a different tree than in the last consistent image. The rollback
// journal must restore that image, and the WAL the committed rows.
func TestReusedPagesSurviveCrashes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reuse.db")
	ctx := context.Background()
	opts := func() *Options { return &Options{CoreStorage: CoreStorage{CacheSize: 32, SyncMode: SyncFull}} }
	db, err := Open(path, opts())
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)")
	mustExec(t, db, "CREATE TABLE b (id INTEGER PRIMARY KEY, v TEXT)")
	fillPageReuseTable(t, db, "a", 1500)
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	type image struct {
		dir   string
		aRows int
		bRows int
	}
	var images []image
	aRows, bRows := 1500, 0
	writes := 0
	storage.DataWriteTestHook = func(dataPath string) {
		writes++
		// Every 10th write: evictions write runs of pages at once
		// (storage's flushEvictionBatch), so there are few of them.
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
				t.Errorf("copy: %v", err)
				return
			}
			if err := os.WriteFile(filepath.Join(img, "reuse.db"+suffix), b, 0o600); err != nil {
				t.Errorf("write: %v", err)
				return
			}
		}
		images = append(images, image{img, aRows, bRows})
	}
	allocatedBefore := db.pool.AllocatedPageCount()
	pad := strings.Repeat("y", 200)
	for step := 0; step < 10; step++ {
		// Shrink a (VACUUM drops its deleted rows, and its tree frees the
		// pages it no longer needs at the next flush), then grow b, which
		// takes them, in an explicit transaction; a checkpoint after each
		// step flushes both (COMMIT itself only writes the WAL).
		for _, stmts := range [][]string{
			{fmt.Sprintf("DELETE FROM a WHERE id > %d", aRows-100), "VACUUM"},
			{"BEGIN", fmt.Sprintf("INSERT INTO b SELECT id + %d, '%s' FROM a WHERE id <= 100", bRows, pad), "COMMIT"},
		} {
			for _, s := range stmts {
				if _, err := db.Exec(ctx, s); err != nil {
					storage.DataWriteTestHook = nil
					t.Fatalf("step %d %q: %v", step, s, err)
				}
			}
			if strings.HasPrefix(stmts[0], "DELETE") {
				aRows -= 100
			} else {
				bRows += 100
			}
			if err := db.Checkpoint(); err != nil {
				storage.DataWriteTestHook = nil
				t.Fatalf("step %d checkpoint: %v", step, err)
			}
		}
	}
	storage.DataWriteTestHook = nil
	// b ends as large as a was, so with reuse the file barely grows; without
	// it every page b needs is new.
	if after := db.pool.AllocatedPageCount(); after > allocatedBefore+10 {
		t.Fatalf("file grew from %d to %d pages: the pages a released were not reused", allocatedBefore, after)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if len(images) < 5 {
		t.Fatalf("captured only %d crash points", len(images))
	}
	for _, img := range images {
		crashed, err := Open(filepath.Join(img.dir, "reuse.db"), opts())
		if err != nil {
			t.Fatalf("%s: open: %v", filepath.Base(img.dir), err)
		}
		var na, nb int
		if err := crashed.QueryRow(ctx, "SELECT COUNT(*) FROM a").Scan(&na); err != nil {
			t.Fatalf("%s: count a: %v", filepath.Base(img.dir), err)
		}
		if err := crashed.QueryRow(ctx, "SELECT COUNT(*) FROM b").Scan(&nb); err != nil {
			t.Fatalf("%s: count b: %v", filepath.Base(img.dir), err)
		}
		_ = crashed.Close()
		// The statement in flight at the crash may or may not have committed.
		okA := na == img.aRows || na == img.aRows-100
		okB := nb == img.bRows || nb == img.bRows+100
		if !okA || !okB {
			t.Fatalf("%s: a=%d b=%d, want a in {%d,%d} and b in {%d,%d}", filepath.Base(img.dir),
				na, nb, img.aRows, img.aRows-100, img.bRows, img.bRows+100)
		}
	}
}
