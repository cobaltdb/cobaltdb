package txn

import (
	"fmt"
	"sync"
	"testing"
)

// A commit of lockAllVersionShardsMin writes or more locks every version
// shard instead of collecting the ones its keys fall in
// (commitLockingAllShards). It still fails on a key it read that another
// transaction committed meanwhile, publishes its versions while another
// transaction is active, and runs beside concurrent small commits
// (checked for races with -race).
func TestLargeCommitLocksAllVersionShards(t *testing.T) {
	large := func(mgr *Manager, prefix string) *Transaction {
		tx := mgr.Begin(&Options{Isolation: SnapshotIsolation})
		for i := 0; i < lockAllVersionShardsMin+10; i++ {
			tx.SetWrite("t", fmt.Sprintf("%s%06d", prefix, i), []byte("v"))
		}
		return tx
	}

	mgr := NewManager(nil)
	tx := large(mgr, "a")
	tx.SetReadVersion("t", "shared", 0)
	other := mgr.Begin(&Options{Isolation: SnapshotIsolation})
	other.SetWrite("t", "shared", []byte("x"))
	if err := other.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != ErrConflict {
		t.Fatalf("large commit over a changed read: %v, want ErrConflict", err)
	}

	idle := mgr.Begin(&Options{Isolation: SnapshotIsolation}) // keeps versions published
	tx = large(mgr, "b")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"b000000", fmt.Sprintf("b%06d", lockAllVersionShardsMin+9)} {
		if mgr.GetCurrentVersion("t", k) == 0 {
			t.Errorf("no version published for %s", k)
		}
	}
	_ = idle.Rollback()

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				small := mgr.Begin(&Options{Isolation: SnapshotIsolation})
				small.SetWrite("t", fmt.Sprintf("c%06d", (g*200+i)%300), []byte("s"))
				_ = small.Commit()
			}
		}(g)
	}
	for i := 0; i < 3; i++ {
		if err := large(mgr, "c").Commit(); err != nil && err != ErrConflict {
			t.Error(err)
		}
	}
	wg.Wait()
}
