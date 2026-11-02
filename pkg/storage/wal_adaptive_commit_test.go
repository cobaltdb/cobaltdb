package storage

import (
	"path/filepath"

	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// A lone Append under adaptive group commit is synced at once; the ticker
// mode the engine used for SyncNormal made every autocommit write wait for
// the 5 ms tick (sysbench: 200 single-client writes per second).
func TestWALAdaptiveGroupCommitDoesNotWaitForATimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wal, err := OpenWAL(filepath.Join(t.TempDir(), "adaptive.wal"))
		if err != nil {
			t.Fatal(err)
		}
		defer wal.Close()
		wal.EnableAdaptiveGroupCommit()
		for i := uint64(1); i <= 3; i++ {
			start := time.Now()
			if err := wal.Append(&WALRecord{TxnID: i, Type: WALInsert, Data: []byte("x")}); err != nil {
				t.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != 0 {
				t.Fatalf("append %d waited %v of virtual time, want 0", i, elapsed)
			}
		}
		if err := wal.AppendBatchWithoutSync([]*WALRecord{{TxnID: 4, Type: WALCommit}}); err != nil {
			t.Fatal(err)
		}
		if !wal.AdaptiveGroupCommit() {
			t.Fatal("adaptive mode not reported")
		}
	})
}

// gatedSyncFile blocks the first Sync until released and counts Syncs.
type gatedSyncFile struct {
	walFile
	syncs   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (f *gatedSyncFile) Sync() error {
	if f.syncs.Add(1) == 1 {
		close(f.entered)
		<-f.release
	}
	return f.walFile.Sync()
}

// Appends arriving while a sync runs share the next one, and every Append
// returns only after a sync that covers its record.
func TestWALAdaptiveGroupCommitBatchesWaiters(t *testing.T) {
	wal, err := OpenWAL(filepath.Join(t.TempDir(), "adaptive_batch.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	wal.EnableAdaptiveGroupCommit()
	gate := &gatedSyncFile{entered: make(chan struct{}), release: make(chan struct{})}
	wal.mu.Lock()
	gate.walFile = wal.file
	wal.file = gate
	wal.mu.Unlock()

	errs := make(chan error, 9)
	go func() { errs <- wal.Append(&WALRecord{TxnID: 1, Type: WALInsert, Data: []byte("first")}) }()
	<-gate.entered
	for i := uint64(2); i <= 9; i++ {
		go func() { errs <- wal.Append(&WALRecord{TxnID: i, Type: WALInsert, Data: []byte("next")}) }()
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		wal.groupCommitMu.Lock()
		n := len(wal.pendingSyncs)
		wal.groupCommitMu.Unlock()
		if n == 8 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d appends registered, want 8", n)
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-errs:
		t.Fatalf("an append returned before its sync finished: %v", err)
	default:
	}
	close(gate.release)
	for range 9 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if got := gate.syncs.Load(); got != 2 {
		t.Fatalf("%d syncs for 9 appends, want 2 (one running, one for the 8 that waited)", got)
	}
}
