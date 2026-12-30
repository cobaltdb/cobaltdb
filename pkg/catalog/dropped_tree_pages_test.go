package catalog

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// The reclaimer frees a dropped tree only after every reader that entered
// before the drop has left; readers entering later do not hold it back
// (catalog_dropped_tree_pages.go).
func TestTreeReclaimerWaitsForEarlierReaders(t *testing.T) {
	pool := storage.NewBufferPool(256, storage.NewMemory())
	tree := func() *btree.BTree {
		t.Helper()
		bt, err := btree.NewBTree(pool)
		if err != nil {
			t.Fatal(err)
		}
		if !bt.IsPaged() {
			t.Skip("trees are not paged")
		}
		for i := 0; i < 500; i++ {
			if err := bt.Put([]byte(fmt.Sprintf("k%05d", i)), make([]byte, 100)); err != nil {
				t.Fatal(err)
			}
		}
		return bt
	}
	t1, t2 := tree(), tree()
	var r treeReclaimer
	freed := func() int64 { return droppedTreesReclaimed.Load() }
	start := freed()

	a := r.enter()
	r.queue([]*btree.BTree{t1})
	b := r.enter() // after the first drop: must not hold t1
	r.queue([]*btree.BTree{t2})
	if got := freed() - start; got != 0 {
		t.Fatalf("%d trees freed under a reader that began before the drops", got)
	}
	freePages := pool.FreePageCount()
	r.leave(a)
	if got := freed() - start; got != 1 {
		t.Fatalf("%d trees freed once the first drop's readers left", got)
	}
	if pool.FreePageCount() <= freePages {
		t.Fatalf("free pages %d -> %d: the dropped tree's pages were not freed", freePages, pool.FreePageCount())
	}
	c := r.enter() // after both drops
	if r.queued() != 1 {
		t.Fatalf("%d trees queued, want the second drop's", r.queued())
	}
	r.leave(b)
	if got := freed() - start; got != 2 || r.queued() != 0 {
		t.Fatalf("%d trees freed, %d queued once every earlier reader left", got, r.queued())
	}
	r.leave(c)

	// With no reader a drop is freed at once; after stop nothing is.
	r.queue([]*btree.BTree{tree()})
	if got := freed() - start; got != 3 {
		t.Fatalf("a drop with no reader left %d trees freed", got)
	}
	d := r.enter()
	r.queue([]*btree.BTree{tree()})
	r.stop()
	r.leave(d)
	r.queue([]*btree.BTree{tree()})
	if got := freed() - start; got != 3 || r.queued() != 0 {
		t.Fatalf("a stopped reclaimer freed %d trees, %d queued", got-3, r.queued())
	}
}
