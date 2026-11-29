package btree

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// newPagedBTree creates a paged BTree whatever the package default is.
func newPagedBTree(t *testing.T, pool *storage.BufferPool) *BTree {
	t.Helper()
	prev := PagedTreesEnabled()
	SetPagedTrees(true)
	defer SetPagedTrees(prev)
	tr, err := NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	if !tr.IsPaged() {
		t.Fatal("NewBTree did not create a paged tree")
	}
	return tr
}

func TestPagedBTreeFacade(t *testing.T) {
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(64, backend)
	tr := newPagedBTree(t, pool)
	for i := 0; i < 3000; i++ {
		if err := tr.PutString(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := tr.Delete([]byte("k00010")); err != nil {
		t.Fatal(err)
	}
	if err := tr.Delete([]byte("k00010")); err != ErrKeyNotFound {
		t.Fatalf("second delete: %v", err)
	}
	if err := tr.PutBatch([][]byte{[]byte("k00010"), []byte("zz")}, [][]byte{[]byte("again"), []byte("last")}); err != nil {
		t.Fatal(err)
	}
	if err := tr.DeleteBatch([][]byte{[]byte("zz"), []byte("missing")}); err != nil {
		t.Fatal(err)
	}
	if tr.Size() != 3000 || tr.SerializedBytes() == 0 {
		t.Fatalf("Size %d, SerializedBytes %d", tr.Size(), tr.SerializedBytes())
	}
	if v, err := tr.Get([]byte("k00010")); err != nil || string(v) != "again" {
		t.Fatalf("Get = %q, %v", v, err)
	}

	// A snapshot reads the tree as of its start while writes go on.
	set, err := BeginSnapshots([]*BTree{tr})
	if err != nil {
		t.Fatal(err)
	}
	_ = tr.PutString("k00001", []byte("changed"))
	_ = tr.Delete([]byte("k00002"))
	_ = tr.PutString("new", []byte("n"))
	unbind := set.Bind()
	if v, err := tr.Get([]byte("k00001")); err != nil || string(v) != "v1" {
		t.Fatalf("snapshot Get = %q, %v", v, err)
	}
	if v, err := tr.Get([]byte("k00002")); err != nil || string(v) != "v2" {
		t.Fatalf("snapshot Get of a deleted key = %q, %v", v, err)
	}
	if _, err := tr.Get([]byte("new")); err != ErrKeyNotFound {
		t.Fatalf("snapshot Get of a newer key: %v", err)
	}
	it, err := tr.Scan([]byte("k00000"), []byte("k00003"))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for it.HasNext() {
		k, v, _ := it.NextString()
		got = append(got, k+"="+string(v))
	}
	if fmt.Sprint(got) != "[k00000=v0 k00001=v1 k00002=v2 k00003=v3]" {
		t.Fatalf("snapshot Scan = %v", got)
	}
	keys, err := tr.KeysPage("k00000", 2, false)
	if err != nil || fmt.Sprint(keys) != "[k00001 k00002]" {
		t.Fatalf("snapshot KeysPage = %v, %v", keys, err)
	}
	if ks, ok, err := tr.KeysInRange([]byte("k00001"), []byte("k00002"), 10); err != nil || !ok || len(ks) != 2 {
		t.Fatalf("snapshot KeysInRange = %v, %v, %v", ks, ok, err)
	}
	n := 0
	if ok, err := tr.ForEachLocked(func(string, []byte) bool { n++; return true }); !ok || err != nil || n != 3000 {
		t.Fatalf("snapshot ForEachLocked visited %d (%v, %v)", n, ok, err)
	}
	unbind()
	set.Release()
	if v, _ := tr.Get([]byte("k00001")); string(v) != "changed" {
		t.Fatalf("live Get after the snapshot = %q", v)
	}
	if tr.phist != nil {
		t.Fatal("history kept after the last snapshot closed")
	}

	// Unordered scans read in batches; the tree reopens from its pages.
	uit, err := tr.ScanUnordered()
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for uit.HasNext() {
		if _, _, err := uit.Next(); err != nil {
			t.Fatal(err)
		}
		count++
	}
	if count != tr.Size() {
		t.Fatalf("ScanUnordered returned %d of %d entries", count, tr.Size())
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenBTreeStrict(storage.NewBufferPool(32, backend), tr.RootPageID())
	if err != nil || !reopened.IsPaged() || reopened.Size() != tr.Size() {
		t.Fatalf("reopen: %v (paged %v, %d keys)", err, reopened != nil && reopened.IsPaged(), reopened.Size())
	}
	if len(reopened.PageIDs()) < 3 {
		t.Fatalf("PageIDs = %d pages", len(reopened.PageIDs()))
	}
}

func TestPagedBTreeStorageFault(t *testing.T) {
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(8, backend)
	tr := newPagedBTree(t, pool)
	for i := 0; i < 2000; i++ {
		_ = tr.PutString(fmt.Sprintf("k%05d", i), []byte("value"))
	}
	if err := pool.FlushAll(); err != nil {
		t.Fatal(err)
	}
	// Damage every page but the header: reads must fail and count a fault.
	buf := make([]byte, 1)
	for id := int64(2); id*storage.PageSize < backend.Size(); id++ {
		off := id*storage.PageSize + 100
		_, _ = backend.ReadAt(buf, off)
		buf[0] ^= 0xff
		_, _ = backend.WriteAt(buf, off)
	}
	pool2 := storage.NewBufferPool(8, backend)
	reopened, err := OpenBTreeStrict(pool2, tr.RootPageID())
	if err != nil {
		t.Fatal(err)
	}
	before := pool2.FaultCount()
	if _, err := reopened.Get([]byte("k00007")); err == nil || err == ErrKeyNotFound {
		t.Fatalf("Get of a damaged page: %v", err)
	}
	if pool2.FaultSince(before) == nil {
		t.Fatal("no storage fault recorded")
	}
}

// A paged tree's Scan reads in batches: bounds hold across batches, First
// restarts, and writes between batches neither break nor repeat entries.
func TestPagedBTreeStreamingScan(t *testing.T) {
	pool := storage.NewBufferPool(64, storage.NewMemory())
	tr := newPagedBTree(t, pool)
	for i := 0; i < 2000; i++ {
		_ = tr.PutString(fmt.Sprintf("k%05d", i), []byte("v"))
	}
	it, err := tr.Scan([]byte("k00100"), []byte("k01699"))
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for it.HasNext() {
		k, _, err := it.NextString()
		if err != nil {
			t.Fatal(err)
		}
		if len(keys) == 700 {
			// Writes between batches: behind the cursor, ahead of it, past the end.
			_ = tr.Delete([]byte("k00050"))
			_ = tr.PutString("k01500x", []byte("new"))
			_ = tr.PutString("k01800", []byte("changed"))
		}
		keys = append(keys, k)
	}
	if len(keys) != 1601 || keys[0] != "k00100" || keys[len(keys)-1] != "k01699" {
		t.Fatalf("scan returned %d keys (%s .. %s)", len(keys), keys[0], keys[len(keys)-1])
	}
	seen := map[string]bool{}
	for _, k := range keys {
		if seen[k] {
			t.Fatalf("key %s returned twice", k)
		}
		seen[k] = true
	}
	if !it.First() {
		t.Fatal("First found no entry")
	}
	if k, _, _ := it.NextString(); k != "k00100" {
		t.Fatalf("after First: %s", k)
	}
}
