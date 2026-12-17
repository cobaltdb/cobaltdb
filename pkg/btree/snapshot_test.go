package btree

import (
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func newSnapTestTree(t *testing.T, n int) *BTree {
	t.Helper()
	tree, err := NewBTree(storage.NewBufferPool(1024, storage.NewMemory()))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := tree.PutString(fmt.Sprintf("k%04d", i), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	return tree
}

// readAll lists the tree as the calling goroutine sees it, through every
// read method, and fails when they disagree.
func readAll(t *testing.T, tree *BTree) map[string]string {
	t.Helper()
	it, err := tree.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	scan := map[string]string{}
	var order []string
	for it.HasNext() {
		k, v, _ := it.NextString()
		scan[k] = string(v)
		order = append(order, k)
	}
	if !sort.StringsAreSorted(order) {
		t.Fatal("Scan out of order")
	}
	each := map[string]string{}
	if _, err := tree.ForEachLocked(func(k string, v []byte) bool { each[k] = string(v); return true }); err != nil {
		t.Fatal(err)
	}
	cp := map[string]string{}
	it2, _ := tree.CopyUnordered()
	for it2.HasNext() {
		k, v, _ := it2.NextString()
		cp[k] = string(v)
	}
	if !reflect.DeepEqual(scan, each) || !reflect.DeepEqual(scan, cp) {
		t.Fatalf("read methods disagree: scan %d, foreach %d, copy %d entries", len(scan), len(each), len(cp))
	}
	var ks []string
	for k := range scan {
		ks = append(ks, k)
	}
	ks = append(ks, "absent-key")
	sort.Strings(ks)
	many, err := tree.GetMany(ks)
	if err != nil {
		t.Fatal(err)
	}
	for i, k := range ks {
		if want, ok := scan[k]; (many[i] == nil) == ok || (ok && string(many[i]) != want) {
			t.Fatalf("GetMany(%q) = %q, Scan has %q (%v)", k, many[i], want, ok)
		}
	}
	for k, v := range scan {
		got, err := tree.GetString(k)
		if err != nil || string(got) != v {
			t.Fatalf("Get(%s) = %q, %v; Scan has %q", k, got, err, v)
		}
	}
	// Ranges and pages through the sorted key set (keys listed but not
	// readable are allowed: callers read each key).
	keys, ok, err := tree.KeysInRange([]byte("k0100"), []byte("k0199"), 1000)
	if err != nil || !ok {
		t.Fatalf("KeysInRange: %v %v", ok, err)
	}
	var visible []string
	for _, k := range keys {
		if _, err := tree.GetString(k); err == nil {
			visible = append(visible, k)
		}
	}
	var want []string
	for _, k := range order {
		if k >= "k0100" && k <= "k0199" {
			want = append(want, k)
		}
	}
	if !reflect.DeepEqual(visible, want) {
		t.Fatalf("KeysInRange visible %v, want %v", visible, want)
	}
	it3, _ := tree.Scan([]byte("k0100"), []byte("k0199"))
	var rangeKeys []string
	for it3.HasNext() {
		k, _, _ := it3.NextString()
		rangeKeys = append(rangeKeys, k)
	}
	if !reflect.DeepEqual(rangeKeys, want) {
		t.Fatalf("range Scan %v, want %v", rangeKeys, want)
	}
	for _, desc := range []bool{false, true} {
		var paged []string
		from := ""
		for {
			page, err := tree.KeysPage(from, 7, desc)
			if err != nil {
				t.Fatal(err)
			}
			if len(page) == 0 {
				break
			}
			for _, k := range page {
				if _, err := tree.GetString(k); err == nil {
					paged = append(paged, k)
				}
			}
			from = page[len(page)-1]
		}
		wantPaged := append([]string(nil), order...)
		if desc {
			sort.Sort(sort.Reverse(sort.StringSlice(wantPaged)))
		}
		if !reflect.DeepEqual(paged, wantPaged) {
			t.Fatalf("KeysPage desc=%v walked %d keys, want %d", desc, len(paged), len(wantPaged))
		}
	}
	return scan
}

func TestSnapshotSeesTreeAsOfItsStart(t *testing.T) {
	tree := newSnapTestTree(t, 300)
	before := readAll(t, tree)

	set, err := BeginSnapshots([]*BTree{tree})
	if err != nil {
		t.Fatal(err)
	}
	// Writes after the snapshot: updates (twice for some keys), deletes,
	// inserts, a delete and re-insert, batches.
	for i := 0; i < 300; i += 3 {
		_ = tree.PutString(fmt.Sprintf("k%04d", i), []byte("new"))
	}
	for i := 0; i < 300; i += 9 {
		_ = tree.PutString(fmt.Sprintf("k%04d", i), []byte("newer"))
	}
	for i := 1; i < 300; i += 5 {
		_ = tree.DeleteString(fmt.Sprintf("k%04d", i))
	}
	_ = tree.PutString("k0001", []byte("back"))
	_ = tree.PutString("a-new", []byte("x"))
	_ = tree.PutBatch([][]byte{[]byte("k0150"), []byte("k0500")}, [][]byte{[]byte("b1"), []byte("b2")})
	_ = tree.DeleteBatch([][]byte{[]byte("k0152"), []byte("k0153")})
	live := readAll(t, tree)

	// A second snapshot later sees the writes so far, not later ones.
	set2, err := BeginSnapshots([]*BTree{tree})
	if err != nil {
		t.Fatal(err)
	}
	_ = tree.PutString("k0002", []byte("after-second"))
	_ = tree.DeleteString("k0004")

	unbind := set.Bind()
	if got := readAll(t, tree); !reflect.DeepEqual(got, before) {
		t.Fatalf("first snapshot does not match the tree at its start (%d vs %d entries)", len(got), len(before))
	}
	unbind()
	unbind2 := set2.Bind()
	if got := readAll(t, tree); !reflect.DeepEqual(got, live) {
		t.Fatalf("second snapshot does not match the tree at its start (%d vs %d entries)", len(got), len(live))
	}
	unbind2()

	// Other goroutines (and this one, unbound) read the live tree.
	var wg sync.WaitGroup
	wg.Add(1)
	unbind = set.Bind()
	go func() {
		defer wg.Done()
		if v, _ := tree.GetString("k0002"); string(v) != "after-second" {
			t.Errorf("unbound goroutine read %q", v)
		}
	}()
	wg.Wait()
	unbind()

	set.Release()
	set2.Release()
	for i := range tree.shards {
		if tree.shards[i].hist != nil {
			t.Fatal("history kept after the last snapshot closed")
		}
	}
	if v, _ := tree.GetString("k0002"); string(v) != "after-second" {
		t.Fatalf("live read %q", v)
	}
}

func TestSnapshotRefusesTreesWithMemoryLimit(t *testing.T) {
	tree, err := NewBTreeWithLimit(storage.NewBufferPool(1024, storage.NewMemory()), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := BeginSnapshots([]*BTree{tree}); err == nil {
		t.Fatal("snapshot of a tree with a memory limit")
	}
}
