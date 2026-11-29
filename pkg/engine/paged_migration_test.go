package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// buildLegacyDatabase writes a database with in-memory (legacy format)
// trees: a table past 4 MiB (the v2 root format), an index, a small table.
func buildLegacyDatabase(t *testing.T, path string) {
	t.Helper()
	prev := btree.PagedTreesEnabled()
	btree.SetPagedTrees(false)
	defer btree.SetPagedTrees(prev)
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "CREATE TABLE big (id INTEGER PRIMARY KEY, tag VARCHAR(20), body TEXT)")
	mustExec(t, db, "CREATE INDEX idx_big_tag ON big (tag)")
	mustExec(t, db, "CREATE TABLE small (id INTEGER PRIMARY KEY, v TEXT)")
	body := strings.Repeat("b", 3000)
	for i := 0; i < 2400; i += 100 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO big VALUES ")
		for j := i; j < i+100; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d,'tag%d','%s%d')", j, j%7, body, j)
		}
		mustExec(t, db, sb.String())
	}
	mustExec(t, db, "INSERT INTO small VALUES (1, 'one'), (2, 'two')")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func checkMigratedData(t *testing.T, db *DB) {
	t.Helper()
	ctx := context.Background()
	var n, tagged int
	var body string
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM big").Scan(&n); err != nil || n != 2400 {
		t.Fatalf("big has %d rows (%v)", n, err)
	}
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM big WHERE tag = 'tag3'").Scan(&tagged); err != nil || tagged != 343 {
		t.Fatalf("index lookup found %d rows (%v)", tagged, err)
	}
	if err := db.QueryRow(ctx, "SELECT body FROM big WHERE id = 1234").Scan(&body); err != nil || !strings.HasSuffix(body, "b1234") || len(body) != 3004 {
		t.Fatalf("row 1234 body of %d bytes (%v)", len(body), err)
	}
	if err := db.QueryRow(ctx, "SELECT v FROM small WHERE id = 2").Scan(&body); err != nil || body != "two" {
		t.Fatalf("small row = %q (%v)", body, err)
	}
}

// Opening a database of legacy trees with paged trees enabled converts
// every tree in place (same root page IDs), creates the tree registry,
// and from the next checkpoint on keeps the free list.
func TestLegacyTreesConvertToPaged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	buildLegacyDatabase(t, path)
	withPagedTrees(t)

	db, err := Open(path, nil)
	if err != nil {
		t.Fatalf("open converting: %v", err)
	}
	if !db.catalog.AllTreesPaged() || db.registry == nil {
		t.Fatalf("after open: all paged %v, registry %v", db.catalog.AllTreesPaged(), db.registry != nil)
	}
	checkMigratedData(t, db)
	mustExec(t, db, "INSERT INTO small VALUES (3, 'three')")
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.metaFreeList == 0 || !db.pool.FreeListPersistent() {
		t.Fatal("reopened database has no persistent free list")
	}
	checkMigratedData(t, db)
	var v string
	if err := db.QueryRow(context.Background(), "SELECT v FROM small WHERE id = 3").Scan(&v); err != nil || v != "three" {
		t.Fatalf("row written after the conversion = %q (%v)", v, err)
	}
}

// A crash after the conversion, before a checkpoint made it durable,
// leaves the legacy image (the journal restores it): the next open
// converts it again.
func TestLegacyConversionSurvivesCrash(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "legacy.db")
	buildLegacyDatabase(t, path)
	withPagedTrees(t)

	opts := &Options{CoreStorage: CoreStorage{CacheSize: 64}} // evictions write converted pages
	db, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "INSERT INTO small VALUES (3, 'three')")
	crash := filepath.Join(dir, "crash.db")
	copyDBFilesForCrashImage(t, path, crash)
	copyFileIfExists(t, path+"-journal", crash+"-journal")
	_ = db.Close()

	db2, err := Open(crash, opts)
	if err != nil {
		t.Fatalf("open after a crash during the conversion: %v", err)
	}
	defer db2.Close()
	checkMigratedData(t, db2)
	var v string
	if err := db2.QueryRow(context.Background(), "SELECT v FROM small WHERE id = 3").Scan(&v); err != nil || v != "three" {
		t.Fatalf("committed row after the crash = %q (%v)", v, err)
	}
}

// A paged database opened with paged trees off gets legacy trees next to
// paged ones: the free list its checkpoints wrote is stale from then on
// (they stop writing it), so the open walks the trees and drops it, and
// the next paged open converts the legacy tree.
func TestMixedTreesDropStaleFreeList(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mixed.db")
	ctx := context.Background()
	withPagedTrees(t)
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)")
	fillPageReuseTable(t, db, "p", 800)
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "DELETE FROM p WHERE id > 400")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	btree.SetPagedTrees(false)
	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "CREATE TABLE l (id INTEGER PRIMARY KEY, v TEXT)")
	fillPageReuseTable(t, db, "l", 800)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if db.metaFreeList != 0 {
		t.Fatal("a mixed database kept its free list")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	btree.SetPagedTrees(true)
	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if !db.catalog.AllTreesPaged() {
		t.Fatal("the legacy tree was not converted")
	}
	var np, nl int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM p").Scan(&np); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM l").Scan(&nl); err != nil {
		t.Fatal(err)
	}
	if np != 400 || nl != 800 {
		t.Fatalf("p %d rows, l %d rows", np, nl)
	}
}
