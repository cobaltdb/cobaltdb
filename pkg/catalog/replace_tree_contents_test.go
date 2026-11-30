package catalog

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// replaceTreeContentsLocked merges the sorted entries with the tree's
// keys: keys the entries lack go, missing or different entries are
// written, and of equal keys the last entry wins, as sequential Puts
// left it. Past several batches (unsorted input, keys kept, changed,
// added and removed) the tree holds exactly the entries.
func TestReplaceTreeContentsMerges(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	defer pool.Close()
	catTree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	c := New(catTree, pool, nil)
	tree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	key := func(i int) []byte { return []byte(fmt.Sprintf("k%06d", i)) }
	const n = 10000
	for i := 0; i < n; i++ {
		if err := tree.Put(key(i), []byte(fmt.Sprint("v", i))); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string]string{}
	var entries [][2][]byte
	// Descending, so the input is unsorted: even keys kept, keys divisible
	// by 3 changed, odd keys dropped, n..n+4999 added, and key 2 given
	// twice (the second wins).
	for i := n + 4999; i >= 0; i-- {
		if i < n && i%2 == 1 {
			continue
		}
		v := fmt.Sprint("v", i)
		if i%3 == 0 {
			v = fmt.Sprint("w", i)
		}
		entries = append(entries, [2][]byte{key(i), []byte(v)})
		want[string(key(i))] = v
	}
	entries = append(entries, [2][]byte{key(2), []byte("last")})
	want[string(key(2))] = "last"

	if err := c.replaceTreeContentsLocked(tree, entries); err != nil {
		t.Fatal(err)
	}
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	got := 0
	for iter.HasNext() {
		k, v, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		if w, ok := want[string(k)]; !ok || w != string(v) {
			t.Fatalf("key %s = %q, want %q (present %v)", k, v, w, ok)
		}
		got++
	}
	if got != len(want) {
		t.Fatalf("tree holds %d keys, want %d", got, len(want))
	}
}

// Undo buffers keep values encoded as a row without the zero version
// object (appendPackedValues); every kind of value reads back as the
// row codec gives it.
func TestPackedValuesRoundTrip(t *testing.T) {
	vals := []interface{}{nil, int64(-7), 2.5, "text", "caf\xc3\xa9", []byte{0, 0xff}, true,
		int64(1) << 60, "\xff\xfe"}
	var buf []byte
	var err error
	for _, v := range vals {
		if buf, err = appendPackedValues(buf, []interface{}{v, "x"}); err != nil {
			t.Fatal(err)
		}
	}
	off := 0
	for _, v := range vals {
		want, err := encodeVersionedRowFull([]interface{}{v, "x"}, RowVersion{})
		if err != nil {
			t.Fatal(err)
		}
		wantRow, err := decodeVersionedRow(want, 2)
		if err != nil {
			t.Fatal(err)
		}
		got, end, err := readPackedValues(buf, off, 2)
		if err != nil {
			t.Fatal(err)
		}
		off = end
		if fmt.Sprintf("%T %v", got, got) != fmt.Sprintf("%T %v", wantRow.Data, wantRow.Data) {
			t.Fatalf("%#v: got %#v, want %#v", v, got, wantRow.Data)
		}
	}
	if off != len(buf) {
		t.Fatalf("read %d of %d bytes", off, len(buf))
	}
	one, _ := appendPackedValues(nil, []interface{}{int64(1)})
	full, _ := encodeVersionedRowFull([]interface{}{int64(1)}, RowVersion{})
	if len(one) > len(full)-len(zeroVersionSuffix)+3 {
		t.Fatalf("packed %q is not cut from %q", one, full)
	}
}
