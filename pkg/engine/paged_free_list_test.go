package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// withPagedTrees runs a test with new trees paged.
func withPagedTrees(t *testing.T) {
	t.Helper()
	prev := btree.PagedTreesEnabled()
	btree.SetPagedTrees(true)
	t.Cleanup(func() { btree.SetPagedTrees(prev) })
}

// A database of paged trees keeps a tree registry and writes its free list
// at checkpoints: an open reads the list and frees only the trees the
// catalog dropped, and their pages are reused, so a create/fill/drop cycle
// across restarts does not grow the file.
func TestPagedFreeListAndDroppedTrees(t *testing.T) {
	withPagedTrees(t)
	path := filepath.Join(t.TempDir(), "paged.db")
	ctx := context.Background()
	var sizes []int64
	for cycle := 0; cycle < 10; cycle++ {
		db, err := Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if db.registry == nil {
			t.Fatal("no tree registry")
		}
		if cycle > 0 {
			if db.metaFreeList == 0 {
				t.Fatalf("cycle %d: the meta page names no free list", cycle)
			}
			if !db.pool.FreeListPersistent() {
				t.Fatalf("cycle %d: free list not persistent", cycle)
			}
			var n int
			if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM keep").Scan(&n); err != nil || n != 500 {
				t.Fatalf("cycle %d: keep has %d rows (%v)", cycle, n, err)
			}
		} else {
			mustExec(t, db, "CREATE TABLE keep (id INTEGER PRIMARY KEY, v TEXT)")
			fillPageReuseTable(t, db, "keep", 500)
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
	// A dropped tree's pages come back at the next open, so a cycle's peak
	// can take a few pages past the free list; the list absorbs them and
	// the size settles (each cycle writes ~500 pages: unbounded reuse
	// failures would add that much per cycle).
	if grown := sizes[9] - sizes[1]; grown > 32*4096 {
		t.Fatalf("file kept growing across identical cycles: %v", sizes)
	}
}

// A crash after a checkpoint that wrote the free list: the journal restores
// that image, whose free list matches its trees, and the WAL the rows.
func TestPagedFreeListSurvivesCrash(t *testing.T) {
	withPagedTrees(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "crash.db")
	ctx := context.Background()
	// A small pool: evictions write pages between checkpoints, which the
	// rollback journal must undo after the crash.
	opts := &Options{CoreStorage: CoreStorage{CacheSize: 48}}
	db, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)")
	mustExec(t, db, "CREATE TABLE b (id INTEGER PRIMARY KEY, v TEXT)")
	fillPageReuseTable(t, db, "a", 1500)
	fillPageReuseTable(t, db, "b", 1500)
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Free pages after the checkpoint, reuse them, then crash.
	mustExec(t, db, "DELETE FROM a WHERE id > 100")
	mustExec(t, db, "VACUUM")
	for i := 1501; i <= 3000; i += 100 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO b VALUES ")
		for j := i; j < i+100; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d,'%s')", j, strings.Repeat("y", 200))
		}
		mustExec(t, db, sb.String())
	}
	crashCopy := filepath.Join(dir, "copy.db")
	copyDBFilesForCrashImage(t, path, crashCopy)
	copyFileIfExists(t, path+"-journal", crashCopy+"-journal")
	_ = db.Close()

	db2, err := Open(crashCopy, opts)
	if err != nil {
		t.Fatalf("open after crash: %v", err)
	}
	defer db2.Close()
	var na, nb int
	if err := db2.QueryRow(ctx, "SELECT COUNT(*) FROM a").Scan(&na); err != nil {
		t.Fatal(err)
	}
	if err := db2.QueryRow(ctx, "SELECT COUNT(*) FROM b").Scan(&nb); err != nil {
		t.Fatal(err)
	}
	if na != 100 || nb != 3000 {
		t.Fatalf("after crash: a %d rows, b %d rows; want 100 and 3000", na, nb)
	}
	rows, err := db2.Query(ctx, "CHECK TABLE a, b")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var tbl, op, typ, msg string
		if err := rows.Scan(&tbl, &op, &typ, &msg); err != nil {
			t.Fatal(err)
		}
		if typ == "error" {
			t.Fatalf("CHECK TABLE %s: %s", tbl, msg)
		}
	}
}

func copyFileIfExists(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if os.IsNotExist(err) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		t.Fatal(err)
	}
}
