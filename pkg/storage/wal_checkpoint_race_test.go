package storage

import (
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWALCheckpointBeforeConcurrentFlushNoPoison(t *testing.T) {
	dir := t.TempDir()
	backend, err := OpenDisk(filepath.Join(dir, "data.cdb"))
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	defer backend.Close()

	bp := NewBufferPool(64, backend)
	defer bp.Close()

	wal, err := OpenWAL(filepath.Join(dir, "data.wal"))
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer wal.Close()

	wal.EnableGroupCommit(4, 2*time.Millisecond)

	var stop atomic.Bool
	var wg sync.WaitGroup
	var writeErr atomic.Value

	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for !stop.Load() {
				err := wal.Append(&WALRecord{
					TxnID: uint64(id + 1),
					Type:  WALCommit,
				})
				if err != nil {
					writeErr.CompareAndSwap(nil, err)
					return
				}
			}
		}(g)
	}

	for i := 0; i < 20; i++ {
		mark, err := wal.Mark()
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Mark %d: %v", i, err)
		}
		if err := wal.Append(&WALRecord{TxnID: 99, Type: WALCommit}); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Append %d: %v", i, err)
		}
		if err := wal.CheckpointBefore(bp, mark); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("CheckpointBefore %d: %v", i, err)
		}
	}

	stop.Store(true)
	wg.Wait()

	if v := writeErr.Load(); v != nil {
		t.Fatalf("concurrent WAL append failed (possible close/sync race): %v", v)
	}
	if err := wal.Append(&WALRecord{TxnID: 100, Type: WALCommit}); err != nil {
		t.Fatalf("post-checkpoint Append failed: %v", err)
	}
}
