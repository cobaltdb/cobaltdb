package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReplayWALArchiveCrossSegmentTransaction(t *testing.T) {
	dir := t.TempDir()
	archiveDir := filepath.Join(dir, "wal_archive")
	if err := os.MkdirAll(archiveDir, 0750); err != nil {
		t.Fatalf("mkdir archive: %v", err)
	}

	// Segment 1: WALUpdate for TxnID 42 (logical op, not yet committed).
	seg1Path := filepath.Join(archiveDir, "wal_00000000000000000001_00000000000000000001.wal")
	w1, err := OpenWAL(seg1Path)
	if err != nil {
		t.Fatalf("OpenWAL seg1: %v", err)
	}
	if err := w1.Append(&WALRecord{
		TxnID: 42,
		Type:  WALUpdate,
		Data:  []byte("cross-segment-payload"),
	}); err != nil {
		_ = w1.Close()
		t.Fatalf("Append seg1: %v", err)
	}
	if err := w1.Close(); err != nil {
		t.Fatalf("Close seg1: %v", err)
	}

	// Segment 2: WALCommit for TxnID 42.
	seg2Path := filepath.Join(archiveDir, "wal_00000000000000000002_00000000000000000002.wal")
	w2, err := OpenWAL(seg2Path)
	if err != nil {
		t.Fatalf("OpenWAL seg2: %v", err)
	}
	if err := w2.Append(&WALRecord{
		TxnID: 42,
		Type:  WALCommit,
	}); err != nil {
		_ = w2.Close()
		t.Fatalf("Append seg2: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("Close seg2: %v", err)
	}

	backend, err := OpenDisk(filepath.Join(dir, "target.cdb"))
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	defer backend.Close()
	bp := NewBufferPool(32, backend)
	defer bp.Close()

	res, err := ReplayWALArchive(archiveDir, bp, nil, 0, time.Time{})
	if err != nil {
		t.Fatalf("ReplayWALArchive: %v", err)
	}
	if res.SegmentsReplayed != 2 {
		t.Fatalf("SegmentsReplayed = %d, want 2", res.SegmentsReplayed)
	}
	if len(res.ReplayOps) != 1 || string(res.ReplayOps[0].Data) != "cross-segment-payload" {
		t.Fatalf("expected cross-segment op to be replayed, got %+v", res.ReplayOps)
	}
}
