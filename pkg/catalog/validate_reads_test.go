package catalog

import (
	"errors"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// validateReadValues checks a large read set in key order through GetMany
// and a small one key by key; both accept unchanged values (absent keys
// included; trees take no empty values) and report a changed, deleted or appeared
// key as a read conflict.
func TestValidateReadValuesSortedAndBatched(t *testing.T) {
	for _, n := range []int{10, 3000} {
		pool := storage.NewBufferPool(1024, storage.NewMemory())
		tree, err := btree.NewBTree(pool)
		if err != nil {
			t.Fatal(err)
		}
		ts := &catalogTxnState{readValues: map[txn.WriteKey]readSig{}, treeCache: map[string]btree.TreeStore{"t": tree}}
		key := func(i int) string { return fmt.Sprintf("k%06d", i) }
		for i := 0; i < n; i++ {
			v := []byte(fmt.Sprintf("value-%d", i))
			if i%10 == 7 {
				ts.readValues[txn.WriteKey{TreeName: "t", Key: key(i)}] = sigOf(nil) // read as absent
				continue
			}
			if err := tree.Put([]byte(key(i)), v); err != nil {
				t.Fatal(err)
			}
			ts.readValues[txn.WriteKey{TreeName: "t", Key: key(i)}] = sigOf(v)
		}
		// A tree the transaction does not cache is skipped.
		ts.readValues[txn.WriteKey{TreeName: "other", Key: "x"}] = sigOf([]byte("y"))
		if err := validateReadValues(ts); err != nil {
			t.Fatalf("n=%d unchanged reads: %v", n, err)
		}
		conflict := func(what string, change func()) {
			t.Helper()
			change()
			if err := validateReadValues(ts); err == nil || !errors.Is(err, txn.ErrConflict) {
				t.Fatalf("n=%d %s: %v, want a read conflict", n, what, err)
			}
		}
		last := key(n - 2)
		old, _ := tree.Get([]byte(last))
		conflict("changed value", func() { _ = tree.Put([]byte(last), []byte("other")) })
		_ = tree.Put([]byte(last), old)
		conflict("deleted key", func() { _ = tree.Delete([]byte(last)) })
		_ = tree.Put([]byte(last), old)
		conflict("appeared key", func() { _ = tree.Put([]byte(key(n-3)), []byte("new")) })
		_ = tree.Delete([]byte(key(n - 3)))
		if err := validateReadValues(ts); err != nil {
			t.Fatalf("n=%d after restoring: %v", n, err)
		}
	}
}
