package btree

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// emptyNonRootNodes counts nodes below the root with no cells: internal
// nodes left with only their right child, and empty leaves.
func emptyNonRootNodes(t *testing.T, tr *pagedTree) int {
	t.Helper()
	empty := 0
	var walk func(id uint32, root bool)
	walk = func(id uint32, root bool) {
		pg, err := tr.node(id)
		if err != nil {
			t.Fatal(err)
		}
		d := pg.Data()
		n := nodeCount(d)
		var kids []uint32
		if !nodeIsLeaf(d) {
			for i := 0; i <= n; i++ {
				c, err := childAt(d, i)
				if err != nil {
					t.Fatal(err)
				}
				kids = append(kids, c)
			}
		}
		tr.pool.Unpin(pg)
		if n == 0 && !root {
			empty++
		}
		for _, k := range kids {
			walk(k, false)
		}
	}
	walk(tr.root, true)
	return empty
}

// rootChild returns the root's child i, its free bytes and the size of the
// root's separator i (with its slot), the cell a merge would move down.
func rootChild(t *testing.T, tr *pagedTree, i int) (id uint32, free, sepSize int, sepKey []byte) {
	t.Helper()
	pg, err := tr.node(tr.root)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.pool.Unpin(pg)
	d := pg.Data()
	if id, err = childAt(d, i); err != nil {
		t.Fatal(err)
	}
	c, err := cellAt(d, i)
	if err != nil {
		t.Fatal(err)
	}
	k, err := tr.cellKey(c)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := tr.node(id)
	if err != nil {
		t.Fatal(err)
	}
	used, err := nodeUsed(cp.Data())
	tr.pool.Unpin(cp)
	if err != nil {
		t.Fatal(err)
	}
	return id, pnUsable - used, c.size + 2, append([]byte(nil), k...)
}

// TestPagedTreeDrainedNodeBorrowsFromFullSibling: the leftmost internal node
// of a tree drains (its rows deleted) while its right sibling is full, so
// their merge does not fit even when the drained node has no separator
// left. It must take cells from the sibling instead: it drained to no
// separators over a leaf that, with no sibling to merge with, then emptied,
// and scans that stopped at that leaf saw an empty table (seen on a live
// table whose oldest rows were deleted first).
func TestPagedTreeDrainedNodeBorrowsFromFullSibling(t *testing.T) {
	pool := storage.NewBufferPool(256, storage.NewMemory())
	tr, err := newPagedTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	key := func(i int) string { return fmt.Sprintf("%020d", i) }
	val := []byte(`[1,"a row value of a typical small size",3]`)
	model := map[string][]byte{}
	put := func(k string) {
		if err := tr.Put([]byte(k), val, nil); err != nil {
			t.Fatal(err)
		}
		model[k] = val
	}
	for i := 0; i < 30000; i++ {
		put(key(i))
	}
	if tr.height != 3 {
		t.Fatalf("height %d, want 3", tr.height)
	}
	// Fill the second child of the root to the brim: keys between existing
	// ones split its leaves, each split adding a separator.
	_, _, _, sep0 := rootChild(t, tr, 0)
	full := false
	for i := 0; i < 30000 && !full; i++ {
		k := key(i) + "5"
		if k < string(sep0) {
			continue
		}
		put(k)
		_, _, sepSize, s0 := rootChild(t, tr, 0)
		if !bytes.Equal(s0, sep0) {
			t.Fatal("the root's first separator changed")
		}
		_, free, _, _ := rootChild(t, tr, 1)
		full = free < sepSize
	}
	if !full {
		t.Fatal("could not fill the first node's sibling")
	}
	// Drain the first node.
	for i := 0; i < 30000; i++ {
		k := key(i)
		if k >= string(sep0) {
			break
		}
		if _, err := tr.Delete([]byte(k), nil); err != nil {
			t.Fatal(err)
		}
		delete(model, k)
	}
	if e := emptyNonRootNodes(t, tr); e != 0 {
		t.Errorf("%d nodes below the root have no cells", e)
	}
	pagedModelCheck(t, tr, model)
}
