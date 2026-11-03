package storage

import (
	"errors"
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

// failSyncOnceFile fails its first Sync and succeeds afterwards, like a
// kernel that drops the dirty pages of a failed fsync and reports the next
// one clean.
type failSyncOnceFile struct {
	walFile
	failed atomic.Bool
}

func (f *failSyncOnceFile) Sync() error {
	if f.failed.CompareAndSwap(false, true) {
		return errors.New("injected EIO")
	}
	return f.walFile.Sync()
}

// A failed fsync fails the log for good. It used to leave the records in
// the log and let the next sync "succeed", acknowledging later commits
// whose earlier records (and those of the failed commit) may be gone.
func TestWALSyncFailureIsSticky(t *testing.T) {
	for _, mode := range []string{"full", "adaptive"} {
		t.Run(mode, func(t *testing.T) {
			wal, err := OpenWAL(filepath.Join(t.TempDir(), "sticky.wal"))
			if err != nil {
				t.Fatal(err)
			}
			defer wal.Close()
			if mode == "adaptive" {
				wal.EnableAdaptiveGroupCommit()
			}
			wal.mu.Lock()
			wal.file = &failSyncOnceFile{walFile: wal.file}
			wal.mu.Unlock()

			if err := wal.AppendBatch([]*WALRecord{{TxnID: 1, Type: WALCommit}}); err == nil {
				t.Fatal("append with a failing fsync succeeded")
			}
			if err := wal.AppendBatch([]*WALRecord{{TxnID: 2, Type: WALCommit}}); !errors.Is(err, ErrWALFailed) {
				t.Fatalf("append after a failed fsync: %v, want ErrWALFailed", err)
			}
			if err := wal.Append(&WALRecord{TxnID: 3, Type: WALCommit}); !errors.Is(err, ErrWALFailed) {
				t.Fatalf("Append after a failed fsync: %v, want ErrWALFailed", err)
			}
			if err := wal.Sync(); !errors.Is(err, ErrWALFailed) {
				t.Fatalf("Sync after a failed fsync: %v, want ErrWALFailed", err)
			}
			if _, err := wal.Mark(); !errors.Is(err, ErrWALFailed) {
				t.Fatalf("Mark after a failed fsync: %v, want ErrWALFailed", err)
			}
		})
	}
}
