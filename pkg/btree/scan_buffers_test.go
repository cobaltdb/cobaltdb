package btree

import (
	"bytes"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// TestSortPairs compares the parallel run sort and merge with a plain sort
// for sizes around the parallel threshold and odd run counts.
func TestSortPairs(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for _, procs := range []int{1, 2, 3, 5, 8} {
		prev := runtime.GOMAXPROCS(procs)
		for _, n := range []int{0, 1, 7, parallelSortMin - 1, parallelSortMin, parallelSortMin*3 + 11} {
			pairs := make([]kvPair, n)
			for i := range pairs {
				pairs[i] = kvPair{key: fmt.Sprintf("%08d", rng.Intn(1<<30)), value: []byte{byte(i)}}
			}
			want := slices.Clone(pairs)
			slices.SortStableFunc(want, comparePairs)
			sortPairs(pairs)
			for i := range pairs {
				if pairs[i].key != want[i].key {
					t.Fatalf("GOMAXPROCS %d, %d pairs: position %d holds %s, want %s", procs, n, i, pairs[i].key, want[i].key)
				}
			}
		}
		runtime.GOMAXPROCS(prev)
	}
}

// TestScanValuesAreIndependent: scan values share arena blocks, so each
// must have its capacity equal to its length: appending to one value must
// not overwrite the next.
func TestScanValuesAreIndependent(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	tree, err := NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]byte{}
	for i := 0; i < 5000; i++ {
		v := bytes.Repeat([]byte{byte('a' + i%26)}, i%40+1)
		if i%1000 == 7 {
			v = bytes.Repeat([]byte("L"), 5000) // past arenaMaxValue
		}
		k := fmt.Sprintf("k%05d", i)
		if err := tree.Put([]byte(k), v); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	for _, scan := range []func() (TreeIterator, error){
		func() (TreeIterator, error) { return tree.Scan(nil, nil) },
		func() (TreeIterator, error) { return tree.Scan([]byte("k01"), []byte("k02")) },
	} {
		it, err := scan()
		if err != nil {
			t.Fatal(err)
		}
		var vals [][]byte
		var keys []string
		for it.HasNext() {
			k, v, err := it.Next()
			if err != nil || k == nil {
				t.Fatal(err)
			}
			if cap(v) != len(v) {
				t.Fatalf("%s: value capacity %d, length %d", k, cap(v), len(v))
			}
			vals, keys = append(vals, v), append(keys, string(k))
		}
		for i := range vals {
			_ = append(vals[i], 'X', 'X', 'X')
		}
		for i, v := range vals {
			if !bytes.Equal(v, want[keys[i]]) {
				t.Fatalf("%s = %q, want %q", keys[i], v, want[keys[i]])
			}
		}
	}
}

// BenchmarkFullScan scans a 200,000-key tree. It took 110 ms per scan when
// every value was copied separately and all pairs were sorted on one core.
func BenchmarkFullScan(b *testing.B) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	tree, err := NewBTree(pool)
	if err != nil {
		b.Fatal(err)
	}
	v := make([]byte, 100)
	keys, vals := make([][]byte, 0, 1000), make([][]byte, 0, 1000)
	for i := 0; i < 200000; i++ {
		keys, vals = append(keys, []byte(fmt.Sprintf("%020d", i))), append(vals, v)
		if len(keys) == 1000 {
			if err := tree.PutBatch(keys, vals); err != nil {
				b.Fatal(err)
			}
			keys, vals = keys[:0], vals[:0]
		}
	}
	for b.Loop() {
		it, err := tree.Scan(nil, nil)
		if err != nil {
			b.Fatal(err)
		}
		for it.HasNext() {
			if _, _, err := it.Next(); err != nil {
				b.Fatal(err)
			}
		}
	}
}
