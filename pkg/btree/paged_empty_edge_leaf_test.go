package btree

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// emptyEdgeSubtree empties the subtree under the root's first (or last)
// child the way deletes leave it when that internal node cannot merge with
// its full sibling: the internal node keeps no separators, only its edge
// child, and that leaf holds no entries. It returns the keys removed.
func emptyEdgeSubtree(t *testing.T, tr *pagedTree, last bool) map[string]bool {
	t.Helper()
	gone := map[string]bool{}
	rd, err := tr.node(tr.root)
	if err != nil {
		t.Fatal(err)
	}
	i := 0
	if last {
		i = nodeCount(rd.Data())
	}
	inner, err := childAt(rd.Data(), i)
	tr.pool.Unpin(rd)
	if err != nil {
		t.Fatal(err)
	}
	// Collect the keys below inner, then empty it down to one empty leaf.
	var leaves []uint32
	ip, err := tr.node(inner)
	if err != nil {
		t.Fatal(err)
	}
	if nodeIsLeaf(ip.Data()) {
		t.Fatal("the tree needs height 3")
	}
	for j := 0; j <= nodeCount(ip.Data()); j++ {
		c, err := childAt(ip.Data(), j)
		if err != nil {
			t.Fatal(err)
		}
		leaves = append(leaves, c)
	}
	keep := leaves[0]
	if last {
		keep = leaves[len(leaves)-1]
	}
	if err := tr.mutate(ip, func(d []byte) error { return writeNodeCells(d, nil, keep) }); err != nil {
		t.Fatal(err)
	}
	tr.pool.Unpin(ip)
	for _, id := range leaves {
		lp, err := tr.node(id)
		if err != nil {
			t.Fatal(err)
		}
		cells, err := nodeCells(lp.Data())
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range cells {
			k, err := tr.rawCellKey(c, true)
			if err != nil {
				t.Fatal(err)
			}
			gone[string(k)] = true
		}
		if id == keep {
			if err := tr.mutate(lp, func(d []byte) error { return writeNodeCells(d, nil, nodeRight(d)) }); err != nil {
				t.Fatal(err)
			}
		}
		tr.pool.Unpin(lp)
	}
	tr.count.Add(-int64(len(gone)))
	return gone
}

// TestPagedTreeScansSkipEmptyEdgeLeaves: deletes can leave the leftmost (or
// rightmost) internal node with no separators and an empty leaf below it,
// when its merge with a full sibling does not fit (seen in a table whose
// oldest rows were deleted first while newer ones were deleted here and
// there). Scans from the first or last key must read past that leaf: they
// stopped at it, and a full scan, COUNT(*) and MIN saw an empty table while
// point lookups still found every row.
func TestPagedTreeScansSkipEmptyEdgeLeaves(t *testing.T) {
	for _, last := range []bool{false, true} {
		t.Run(fmt.Sprintf("last=%v", last), func(t *testing.T) {
			pool := storage.NewBufferPool(256, storage.NewMemory())
			tr, err := newPagedTree(pool)
			if err != nil {
				t.Fatal(err)
			}
			val := []byte(`[1,"a row value of a typical small size",3]`)
			model := map[string][]byte{}
			for i := 0; i < 30000; i++ {
				k := fmt.Sprintf("%020d", i)
				if err := tr.Put([]byte(k), val, nil); err != nil {
					t.Fatal(err)
				}
				model[k] = val
			}
			if tr.height < 3 {
				t.Fatalf("height %d, want 3", tr.height)
			}
			for k := range emptyEdgeSubtree(t, tr, last) {
				delete(model, k)
			}
			pagedModelCheck(t, tr, model)
			first, err := tr.KeysPage("", 1, false)
			if err != nil || len(first) != 1 {
				t.Fatalf("first key: %q, %v", first, err)
			}
			if _, ok := model[first[0]]; !ok {
				t.Fatalf("first key %q is not in the tree", first[0])
			}
			// Writes and deletes around the empty leaf keep working.
			for i := 0; i < 30000; i += 7 {
				k := fmt.Sprintf("%020d", i)
				if _, ok := model[k]; ok {
					if _, err := tr.Delete([]byte(k), nil); err != nil {
						t.Fatal(err)
					}
					delete(model, k)
				} else {
					if err := tr.Put([]byte(k), val, nil); err != nil {
						t.Fatal(err)
					}
					model[k] = val
				}
			}
			pagedModelCheck(t, tr, model)
		})
	}
}
