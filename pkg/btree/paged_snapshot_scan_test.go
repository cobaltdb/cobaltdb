package btree

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// A paged tree's Scan as of a snapshot reads a batch at a time
// (pagedSnapshotIterator) while writes go on, also between its batches:
// it must return exactly the snapshot's entries in key order.
func TestPagedSnapshotScanBatchesWhileWriting(t *testing.T) {
	pool := storage.NewBufferPool(256, storage.NewMemory())
	tr := newPagedBTree(t, pool)
	rng := rand.New(rand.NewSource(7))
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	const n = 6000
	for i := 0; i < n; i += 2 {
		if err := tr.PutString(key(i), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// A key changed and deleted before the snapshot is read as it was then.
	_ = tr.PutString(key(10), []byte("before"))
	_ = tr.Delete([]byte(key(12)))
	want := map[string]string{}
	it0, err := tr.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for it0.HasNext() {
		k, v, _ := it0.NextString()
		want[k] = string(v)
	}
	set, err := BeginSnapshots([]*BTree{tr})
	if err != nil {
		t.Fatal(err)
	}
	defer set.Release()
	write := func() {
		done := make(chan struct{})
		go func() { // another goroutine: the scanning one is bound to the snapshot
			defer close(done)
			for j := 0; j < 40; j++ {
				i := rng.Intn(n + 200)
				switch rng.Intn(4) {
				case 0:
					_ = tr.PutString(key(i), []byte("new"))
				case 1:
					_ = tr.Delete([]byte(key(i)))
				case 2:
					_ = tr.Delete([]byte(key(i)))
					_ = tr.PutString(key(i), []byte("again"))
				default:
					_ = tr.PutString(key(i), []byte(fmt.Sprintf("u%d", j)))
				}
			}
		}()
		<-done
	}
	write()
	check := func(start, end string) {
		t.Helper()
		var lo, hi []byte
		if start != "" {
			lo = []byte(start)
		}
		if end != "" {
			hi = []byte(end)
		}
		var exp []string
		for k, v := range want {
			if (lo == nil || k >= start) && (hi == nil || k <= end) {
				exp = append(exp, k+"="+v)
			}
		}
		sort.Strings(exp)
		unbind := set.Bind()
		it, err := tr.Scan(lo, hi)
		if err != nil {
			unbind()
			t.Fatal(err)
		}
		var got []string
		for i := 0; it.HasNext(); i++ {
			k, v, err := it.NextString()
			if err != nil {
				unbind()
				t.Fatal(err)
			}
			got = append(got, k+"="+string(v))
			if i%300 == 0 {
				unbind()
				write()
				unbind = set.Bind()
			}
		}
		unbind()
		if len(got) != len(exp) {
			t.Fatalf("scan [%q, %q] returned %d entries, want %d", start, end, len(got), len(exp))
		}
		for i := range got {
			if got[i] != exp[i] {
				t.Fatalf("scan [%q, %q] entry %d = %s, want %s", start, end, i, got[i], exp[i])
			}
		}
	}
	check("", "")
	check(key(1000), key(4000))
	check(key(5990), "")
	check("", key(700))
}
