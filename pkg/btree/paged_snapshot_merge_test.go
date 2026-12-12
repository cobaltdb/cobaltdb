package btree

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestPagedSnapshotIterator_MultiBatchMergeAndMidScanDeletes(t *testing.T) {
	backend := storage.NewMemory()
	pool := storage.NewBufferPool(256, backend)
	tr := newPagedBTree(t, pool)

	// Insert 1,600 keys (> 3 batches of 512) before taking snapshot.
	const total = 1600
	for i := 0; i < total; i++ {
		k := fmt.Sprintf("k%06d", i)
		v := fmt.Sprintf("orig-%06d", i)
		if err := tr.PutString(k, []byte(v)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	snap, err := BeginSnapshots([]*BTree{tr})
	if err != nil {
		t.Fatalf("BeginSnapshots: %v", err)
	}
	defer snap.Release()

	// Mutate across all 3 batches BEFORE starting scan: delete every 3rd, update every 5th, insert new keys.
	for i := 0; i < total; i++ {
		k := fmt.Sprintf("k%06d", i)
		if i%3 == 0 {
			if err := tr.Delete([]byte(k)); err != nil {
				t.Fatalf("Delete %s: %v", k, err)
			}
		} else if i%5 == 0 {
			if err := tr.PutString(k, []byte("updated-after-snap")); err != nil {
				t.Fatalf("Update %s: %v", k, err)
			}
		}
	}
	for i := total; i < total+100; i++ {
		k := fmt.Sprintf("k%06d", i)
		if err := tr.PutString(k, []byte("inserted-after-snap")); err != nil {
			t.Fatalf("Insert new %s: %v", k, err)
		}
	}

	unbind := snap.Bind()
	defer unbind()

	it, err := tr.Scan(nil, nil)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	defer it.Close()

	seen := 0
	for it.HasNext() {
		k, v, err := it.NextString()
		if err != nil {
			t.Fatalf("NextString at %d: %v", seen, err)
		}
		wantK := fmt.Sprintf("k%06d", seen)
		wantV := fmt.Sprintf("orig-%06d", seen)
		if k != wantK || string(v) != wantV {
			t.Fatalf("at %d: got (%s, %s), want (%s, %s)", seen, k, string(v), wantK, wantV)
		}
		seen++
		// Also delete keys mid-scan after batch 1 to exercise phistGen refresh!
		if seen == 600 {
			for j := 700; j < 1400; j += 2 {
				_ = tr.Delete([]byte(fmt.Sprintf("k%06d", j)))
			}
		}
	}
	if seen != total {
		t.Fatalf("snapshot scan saw %d keys, want %d", seen, total)
	}
}
