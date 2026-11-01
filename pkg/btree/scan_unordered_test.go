package btree

import (
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestUnorderedScansSeeEveryEntryOnce(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	tree, err := NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	const n = 5000
	for i := 0; i < n; i++ {
		if err := tree.PutString(fmt.Sprintf("k%05d", i), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	check := func(name string, seen map[string]string) {
		t.Helper()
		if len(seen) != n {
			t.Fatalf("%s saw %d entries, want %d", name, len(seen), n)
		}
		for i := 0; i < n; i++ {
			if v := seen[fmt.Sprintf("k%05d", i)]; v != fmt.Sprintf("v%d", i) {
				t.Fatalf("%s: k%05d = %q", name, i, v)
			}
		}
	}

	seen := map[string]string{}
	ok, err := tree.ForEachLocked(func(k string, v []byte) bool {
		if _, dup := seen[k]; dup {
			t.Errorf("ForEachLocked visited %s twice", k)
		}
		seen[k] = string(v)
		return true
	})
	if err != nil || !ok {
		t.Fatalf("ForEachLocked: ok=%v err=%v", ok, err)
	}
	check("ForEachLocked", seen)

	visits := 0
	if _, err := tree.ForEachLocked(func(string, []byte) bool { visits++; return visits < 10 }); err != nil || visits != 10 {
		t.Fatalf("ForEachLocked did not stop: %d visits, err %v", visits, err)
	}

	it, err := tree.ScanUnordered()
	if err != nil {
		t.Fatal(err)
	}
	seen = map[string]string{}
	var held [][]byte
	for it.HasNext() {
		k, v, err := it.NextString()
		if err != nil {
			t.Fatal(err)
		}
		if _, dup := seen[k]; dup {
			t.Fatalf("ScanUnordered returned %s twice", k)
		}
		seen[k] = string(v)
		held = append(held, v)
	}
	it.Close()
	check("ScanUnordered", seen)
	// Values stay valid after the iterator moved on to other shards.
	for _, v := range held {
		if len(v) < 2 || v[0] != 'v' {
			t.Fatalf("value changed after the scan moved on: %q", v)
		}
	}
}

// Once a tree keeps its sorted key set, a full Scan reads keys from it
// instead of sorting a copy of the tree; it must still see every write.
func TestFullScanFromSortedKeys(t *testing.T) {
	pool := storage.NewBufferPool(1024, storage.NewMemory())
	tree, err := NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3000; i++ {
		if err := tree.PutString(fmt.Sprintf("k%05d", i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tree.Scan([]byte("k01000"), []byte("k01001")); err != nil { // builds the key set
		t.Fatal(err)
	}
	if !tree.sortedKeys.on.Load() {
		t.Fatal("sorted key set not built")
	}
	for i := 0; i < 3000; i += 3 {
		if err := tree.DeleteString(fmt.Sprintf("k%05d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tree.PutString("a-first", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := tree.PutString("z-last", []byte("v")); err != nil {
		t.Fatal(err)
	}
	it, err := tree.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for it.HasNext() {
		k, _, err := it.NextString()
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	if want := 2000 + 2; len(keys) != want {
		t.Fatalf("full scan returned %d keys, want %d", len(keys), want)
	}
	if keys[0] != "a-first" || keys[len(keys)-1] != "z-last" {
		t.Fatalf("ends %q..%q", keys[0], keys[len(keys)-1])
	}
	for i := 1; i < len(keys); i++ {
		if keys[i-1] >= keys[i] {
			t.Fatalf("keys out of order at %d: %q >= %q", i, keys[i-1], keys[i])
		}
	}
}
