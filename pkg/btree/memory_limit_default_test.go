package btree

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Trees had a 256 MB default memory limit. Past it every write evicted,
// and evicting first rewrote the whole tree, so inserts into a table of
// about 1.2 million rows stalled (each commit flushed the table), while a
// read of an evicted row decoded the whole tree. Trees now default to no
// limit and keep no LRU lists, which cost ~200 bytes per key.
func TestDefaultTreeDoesNotEvict(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	tree, err := NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	if tree.MemoryLimit() != 0 {
		t.Fatalf("default memory limit %d, want 0 (none)", tree.MemoryLimit())
	}
	for i := 0; i < 2000; i++ {
		if err := tree.PutString(fmt.Sprintf("k%05d", i), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	keys := [][]byte{[]byte("b1"), []byte("b2")}
	if err := tree.PutBatch(keys, [][]byte{[]byte("x"), []byte("y")}); err != nil {
		t.Fatal(err)
	}
	if _, err := tree.Get([]byte("k00007")); err != nil {
		t.Fatal(err)
	}
	for i := range tree.shards {
		if n := len(tree.shards[i].lruMap); n != 0 {
			t.Fatalf("shard %d tracks %d LRU entries without a memory limit", i, n)
		}
	}
	if err := tree.Flush(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenBTreeStrict(pool, tree.RootPageID())
	if err != nil {
		t.Fatal(err)
	}
	if reopened.Size() != 2002 {
		t.Fatalf("reopened size %d", reopened.Size())
	}

	// A limit set later tracks the keys already in memory and evicts.
	reopened.SetMemoryLimit(4096)
	if err := reopened.PutString("trigger", make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	if used := reopened.MemoryUsed(); used > 4096 {
		t.Fatalf("memory used %d past the 4096 limit", used)
	}
	for _, k := range []string{"k00000", "k01999", "b2", "trigger"} {
		if _, err := reopened.Get([]byte(k)); err != nil {
			t.Fatalf("%s after eviction: %v", k, err)
		}
	}
	if reopened.Size() != 2003 {
		t.Fatalf("size after eviction %d", reopened.Size())
	}
}
