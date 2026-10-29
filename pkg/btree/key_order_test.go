package btree

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// collect reads an iterator to the end as "k=v" strings.
func collect(t *testing.T, it TreeIterator) []string {
	t.Helper()
	defer it.Close()
	var out []string
	for it.HasNext() {
		k, v, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if k == nil {
			break
		}
		out = append(out, string(k)+"="+string(v))
	}
	return out
}

// TestRangeScanMatchesShardScan: a Scan with a start key reads its keys
// from the sorted key set instead of walking every shard (an index lookup
// used to cost O(tree size)). Under random puts, batch puts, deletes, batch
// deletes, eviction to a memory limit and a reload from pages, the sorted
// set must list exactly the tree's keys, so both scan paths agree.
func TestRangeScanMatchesShardScan(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	tree, err := NewBTreeWithLimit(pool, 16*1024) // small: forces eviction
	if err != nil {
		t.Fatal(err)
	}
	tree.enableSortedKeys()
	rng := rand.New(rand.NewSource(7))
	key := func() string { return fmt.Sprintf("k%04d", rng.Intn(3000)) }
	live := map[string]string{}

	evictedSeen := false
	check := func(step int) {
		t.Helper()
		for i := range tree.shards {
			if len(tree.shards[i].evicted) > 0 {
				evictedSeen = true
			}
		}
		if got, want := tree.sortedKeys.len(), len(live); got != want {
			t.Fatalf("step %d: sorted key set has %d keys, tree has %d", step, got, want)
		}
		for i := 0; i < 5; i++ {
			a, b := key(), key()
			if a > b {
				a, b = b, a
			}
			keys, ok := tree.sortedKeys.rangeKeys([]byte(a), []byte(b), 1<<30)
			if !ok {
				t.Fatal("rangeKeys gave up without a limit")
			}
			viaKeys, err := tree.scanKeys(keys, []byte(b))
			if err != nil {
				t.Fatal(err)
			}
			viaShards, err := tree.scanShards([]byte(a), []byte(b))
			if err != nil {
				t.Fatal(err)
			}
			got, want := collect(t, viaKeys), collect(t, viaShards)
			if strings.Join(got, ",") != strings.Join(want, ",") {
				t.Fatalf("step %d: range [%s, %s]: sorted keys give %d entries, shards %d", step, a, b, len(got), len(want))
			}
			var model []string
			for k, v := range live {
				if k >= a && k <= b {
					model = append(model, k+"="+v)
				}
			}
			sort.Strings(model)
			if strings.Join(got, ",") != strings.Join(model, ",") {
				t.Fatalf("step %d: range [%s, %s] = %d entries, model has %d", step, a, b, len(got), len(model))
			}
		}
	}

	for step := 0; step < 4000; step++ {
		switch op := rng.Intn(10); {
		case op < 4:
			k, v := key(), fmt.Sprintf("v%d", step)
			if err := tree.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			live[k] = v
		case op < 6:
			var ks, vs [][]byte
			for i := 0; i < 20; i++ {
				k, v := key(), fmt.Sprintf("b%d-%d", step, i)
				ks, vs = append(ks, []byte(k)), append(vs, []byte(v))
				live[k] = v
			}
			if err := tree.PutBatch(ks, vs); err != nil {
				t.Fatal(err)
			}
		case op < 8:
			k := key()
			err := tree.Delete([]byte(k))
			if _, ok := live[k]; ok != (err == nil) {
				t.Fatalf("Delete(%s) = %v, present %v", k, err, ok)
			}
			delete(live, k)
		case op < 9:
			var ks [][]byte
			for i := 0; i < 10; i++ {
				k := key()
				ks = append(ks, []byte(k))
				delete(live, k)
			}
			if err := tree.DeleteBatch(ks); err != nil {
				t.Fatal(err)
			}
		default:
			if err := tree.Flush(); err != nil {
				t.Fatal(err)
			}
			if step%5 == 0 {
				reopened, err := OpenBTreeWithLimitStrict(pool, tree.RootPageID(), 16*1024)
				if err != nil {
					t.Fatal(err)
				}
				tree = reopened
				// Built after the reload (from loaded and evicted keys) or
				// on the next lookup scan.
				if step%10 == 0 {
					tree.enableSortedKeys()
				} else if _, err := tree.Scan([]byte("k"), []byte("k\xff")); err != nil {
					t.Fatal(err)
				}
				if !tree.sortedKeys.on.Load() {
					t.Fatal("a scan with a start key did not build the sorted key set")
				}
			}
		}
		if step%100 == 0 {
			check(step)
		}
	}
	check(-1)
	if !evictedSeen {
		t.Error("no key was evicted; the test does not cover evicted keys")
	}
}

// TestKeyOrderChunks exercises chunk splits and removals of the sorted set.
func TestKeyOrderChunks(t *testing.T) {
	var o keyOrder
	rng := rand.New(rand.NewSource(1))
	model := map[string]bool{}
	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("%06d", rng.Intn(8000))
		if rng.Intn(3) == 0 {
			o.remove(k)
			delete(model, k)
		} else {
			o.insert(k)
			model[k] = true
		}
	}
	var want []string
	for k := range model {
		want = append(want, k)
	}
	sort.Strings(want)
	got, ok := o.rangeKeys(nil, nil, 1<<30)
	if !ok || strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("sorted set has %d keys, want %d", len(got), len(want))
	}
	for _, c := range o.chunks {
		if len(c) == 0 || len(c) > 2*keyOrderChunk {
			t.Fatalf("chunk of %d keys", len(c))
		}
	}
	if _, ok := o.rangeKeys(nil, nil, 10); ok {
		t.Error("rangeKeys did not give up past its limit")
	}
	got, _ = o.rangeKeys([]byte("003000"), []byte("003010"), 1<<30)
	for _, k := range got {
		if k < "003000" || k > "003010" {
			t.Fatalf("key %s outside [003000, 003010]", k)
		}
	}
}

// len returns the number of keys.
func (o *keyOrder) len() int {
	o.mu.RLock()
	defer o.mu.RUnlock()
	n := 0
	for _, c := range o.chunks {
		n += len(c)
	}
	return n
}

// TestSortedKeysUnderConcurrentWrites builds the sorted key set while
// writers run and scans during them; afterwards it must list exactly the
// tree's keys (a write racing the build must not be lost).
func TestSortedKeysUnderConcurrentWrites(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	tree, err := NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		if err := tree.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < 3000; i++ {
				k := []byte(fmt.Sprintf("k%05d", rng.Intn(4000)))
				if rng.Intn(3) == 0 {
					_ = tree.Delete(k)
				} else if err := tree.Put(k, []byte("w")); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			it, err := tree.Scan([]byte("k01"), []byte("k01\xff"))
			if err != nil {
				t.Error(err)
				return
			}
			collect(t, it)
		}
	}()
	wg.Wait()
	var want []string
	for i := range tree.shards {
		for k := range tree.shards[i].data {
			want = append(want, k)
		}
	}
	sort.Strings(want)
	got, _ := tree.sortedKeys.rangeKeys(nil, nil, 1<<30)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("sorted key set has %d keys, tree has %d", len(got), len(want))
	}
}
