package btree

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// A flush serializes the whole tree into flushBuf, which every tree kept
// afterwards: a second copy of each flushed tree in memory.
func TestFlushReleasesLargeSerializationBuffer(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	defer pool.Close()
	tree, err := NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	val := make([]byte, 200)
	for i := 0; i < 5000; i++ {
		if err := tree.Put([]byte(fmt.Sprintf("k%06d", i)), val); err != nil {
			t.Fatal(err)
		}
	}
	for round := 0; round < 2; round++ {
		if err := tree.Flush(); err != nil {
			t.Fatal(err)
		}
		if c := tree.flushBuf.Cap(); c > maxRetainedFlushBuf {
			t.Fatalf("round %d: flush kept a %d-byte buffer, want <= %d", round, c, maxRetainedFlushBuf)
		}
		if tree.lastFlushLen < 5000*200 {
			t.Fatalf("lastFlushLen %d", tree.lastFlushLen)
		}
		if err := tree.Put([]byte("k000000"), []byte("changed")); err != nil {
			t.Fatal(err)
		}
	}
	reopened, err := OpenBTreeStrict(pool, tree.RootPageID())
	if err != nil {
		t.Fatal(err)
	}
	if v, err := reopened.Get([]byte("k004999")); err != nil || len(v) != 200 {
		t.Fatalf("reload: %v %d", err, len(v))
	}
}
