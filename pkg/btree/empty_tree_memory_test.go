package btree

import (
	"runtime"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Every tree has 256 shards, and each shard's maps were made with room for
// 64 entries, so an empty table or index tree held ~1.8 MB. Zabbix's schema
// (~200 tables, ~600 indexes) took 1.4 GB before a row was inserted and the
// server ran out of memory while creating it. Shard maps now grow on use.
func TestEmptyTreesAreSmall(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	defer pool.Close()
	const trees = 200
	keep := make([]*BTree, 0, trees)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range trees {
		tree, err := NewBTree(pool)
		if err != nil {
			t.Fatal(err)
		}
		keep = append(keep, tree)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	perTree := (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / trees
	t.Logf("%d bytes per empty tree", perTree)
	if perTree > 200<<10 {
		t.Errorf("an empty tree holds %d bytes, want under 200 KiB", perTree)
	}
	// The trees still work.
	if err := keep[0].Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if v, err := keep[0].Get([]byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("Get after Put = %q, %v", v, err)
	}
	runtime.KeepAlive(keep)
}
