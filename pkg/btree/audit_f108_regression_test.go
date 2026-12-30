package btree

import (
	"fmt"
	"testing"
)

func TestRegressionF108(t *testing.T) {
	check := func(i int) bool {
		tree := NewTransientBTree(nil)
		if e := tree.PutString("key", []byte("value")); e != nil {
			t.Fatal(e)
		}
		var set *SnapshotSet
		if i >= 2 {
			var e error
			set, e = BeginSnapshots([]*BTree{tree})
			if e != nil {
				t.Fatal(e)
			}
			if i == 3 {
				if e := tree.Delete([]byte("key")); e != nil {
					t.Fatal(e)
				}
			}
		}
		done := make(chan struct{})
		panicked := false
		go func() {
			defer close(done)
			defer func() {
				if recover() != nil {
					panicked = true
				}
			}()
			if set != nil {
				unbind := set.Bind()
				defer unbind()
			}
			tree.ForEachLocked(func(string, []byte) bool {
				if i > 0 {
					panic("callback")
				}
				return true
			})
		}()
		<-done
		sh := &tree.shards[shardIndex("key")]
		released := sh.mu.TryLock()
		if released {
			sh.mu.Unlock()
			if set != nil {
				set.Release()
			}
			if e := tree.PutString("key", []byte("next")); e != nil {
				t.Fatal(e)
			}
		}
		fmt.Println("EXPECTED: lock released after callback ACTUAL:", released, "panic:", panicked)
		return released && panicked == (i > 0)
	}
	for i := 0; i < 4; i++ {
		if !check(i) {
			if i == 0 {
				t.Fatal("control failed")
			}
			t.Error("PROBLEM CONFIRMED")
		}
	}
	if !t.Failed() {
		fmt.Println("FIX VERIFIED")
	}
}
