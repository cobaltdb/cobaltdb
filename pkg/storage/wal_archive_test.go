package storage

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWALArchiveCheckpointAndReplay(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "live.db")
	walPath := filepath.Join(dir, "live.db.wal")
	archiveDir := filepath.Join(dir, "wal_archive")

	backend, err := OpenDisk(dbPath)
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	defer backend.Close()
	bp := NewBufferPool(32, backend)
	defer bp.Close()

	// Seed 4 pages so physical WAL records have valid target pages.
	for i := 0; i < 4; i++ {
		p, err := bp.NewPage(PageTypeLeaf)
		if err != nil {
			t.Fatalf("NewPage %d: %v", i, err)
		}
		bp.Unpin(p)
	}
	if err := bp.FlushAll(); err != nil {
		t.Fatalf("FlushAll baseline: %v", err)
	}

	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer wal.Close()
	if err := wal.SetArchiveDir(archiveDir); err != nil {
		t.Fatalf("SetArchiveDir: %v", err)
	}

	t1 := time.Date(2026, 12, 14, 10, 0, 1, 0, time.UTC)
	t2 := time.Date(2026, 12, 14, 10, 0, 2, 0, time.UTC)
	t3 := time.Date(2026, 12, 14, 10, 0, 3, 0, time.UTC)

	appendCommit := func(txnID uint64, pageID uint32, val byte, ts time.Time) uint64 {
		rec := &WALRecord{TxnID: txnID, Type: WALUpdate, PageID: pageID, Offset: 16, Data: []byte{val, val, val, val}}
		if err := wal.Append(rec); err != nil {
			t.Fatalf("Append update: %v", err)
		}
		commit := &WALRecord{TxnID: txnID, Type: WALCommit, CommitTime: ts.UnixNano()}
		if err := wal.Append(commit); err != nil {
			t.Fatalf("Append commit: %v", err)
		}
		return commit.LSN
	}

	// Segment 1
	appendCommit(1, 1, 0xAA, t1)
	if err := wal.Checkpoint(bp); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	// Redundant empty checkpoint should NOT create a redundant archive segment.
	if err := wal.Checkpoint(bp); err != nil {
		t.Fatalf("Checkpoint empty: %v", err)
	}

	// Segment 2
	lsn2 := appendCommit(2, 2, 0xBB, t2)
	if err := wal.Checkpoint(bp); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	// Segment 3
	appendCommit(3, 3, 0xCC, t3)
	if err := wal.Checkpoint(bp); err != nil {
		t.Fatalf("Checkpoint 3: %v", err)
	}

	segs, err := ListWALArchiveSegments(archiveDir)
	if err != nil {
		t.Fatalf("ListWALArchiveSegments: %v", err)
	}
	if len(segs) != 3 {
		t.Fatalf("expected 3 archived WAL segments, got %d: %v", len(segs), segs)
	}

	newFreshPool := func(name string) (*BufferPool, func()) {
		p := filepath.Join(dir, name)
		b, err := OpenDisk(p)
		if err != nil {
			t.Fatalf("OpenDisk %s: %v", name, err)
		}
		pool := NewBufferPool(32, b)
		for i := 0; i < 4; i++ {
			pg, err := pool.NewPage(PageTypeLeaf)
			if err != nil {
				t.Fatalf("NewPage %s: %v", name, err)
			}
			pool.Unpin(pg)
		}
		if err := pool.FlushAll(); err != nil {
			t.Fatalf("FlushAll %s: %v", name, err)
		}
		return pool, func() {
			_ = pool.Close()
			_ = b.Close()
		}
	}

	readByte := func(pool *BufferPool, pageID uint32) byte {
		pg, err := pool.GetPage(pageID)
		if err != nil {
			t.Fatalf("GetPage(%d): %v", pageID, err)
		}
		defer pool.Unpin(pg)
		return pg.Data()[16]
	}

	// 1. Full archive replay (all 3 segments)
	poolFull, closeFull := newFreshPool("replay_full.db")
	defer closeFull()
	resFull, err := ReplayWALArchive(archiveDir, poolFull, nil, 0, time.Time{})
	if err != nil {
		t.Fatalf("ReplayWALArchive full: %v", err)
	}
	if resFull.SegmentsReplayed != 3 || resFull.HitBound {
		t.Fatalf("full replay result = %+v, want SegmentsReplayed=3 HitBound=false", resFull)
	}
	if got := []byte{readByte(poolFull, 1), readByte(poolFull, 2), readByte(poolFull, 3)}; got[0] != 0xAA || got[1] != 0xBB || got[2] != 0xCC {
		t.Fatalf("full replay bytes = %x, want [aa bb cc]", got)
	}

	// 2. LSN-bounded replay (stops after segment 2)
	poolLSN, closeLSN := newFreshPool("replay_lsn.db")
	defer closeLSN()
	resLSN, err := ReplayWALArchive(archiveDir, poolLSN, nil, lsn2, time.Time{})
	if err != nil {
		t.Fatalf("ReplayWALArchive maxLSN: %v", err)
	}
	if !resLSN.HitBound {
		t.Fatalf("expected HitBound=true for maxLSN=%d", lsn2)
	}
	if got := []byte{readByte(poolLSN, 1), readByte(poolLSN, 2), readByte(poolLSN, 3)}; got[0] != 0xAA || got[1] != 0xBB || got[2] != 0x00 {
		t.Fatalf("maxLSN replay bytes = %x, want [aa bb 00]", got)
	}

	// 3. Time-bounded replay (stops at t2)
	poolTime, closeTime := newFreshPool("replay_time.db")
	defer closeTime()
	resTime, err := ReplayWALArchive(archiveDir, poolTime, nil, 0, t2)
	if err != nil {
		t.Fatalf("ReplayWALArchive maxTime: %v", err)
	}
	if !resTime.HitBound {
		t.Fatalf("expected HitBound=true for maxTime=%v", t2)
	}
	if got := []byte{readByte(poolTime, 1), readByte(poolTime, 2), readByte(poolTime, 3)}; got[0] != 0xAA || got[1] != 0xBB || got[2] != 0x00 {
		t.Fatalf("maxTime replay bytes = %x, want [aa bb 00]", got)
	}
}

func TestWALArchiveCheckpointBefore(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "cb.db")
	walPath := filepath.Join(dir, "cb.db.wal")
	archiveDir := filepath.Join(dir, "archive")

	backend, err := OpenDisk(dbPath)
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	defer backend.Close()
	bp := NewBufferPool(16, backend)
	defer bp.Close()
	p, err := bp.NewPage(PageTypeLeaf)
	if err != nil {
		t.Fatalf("NewPage: %v", err)
	}
	bp.Unpin(p)
	if err := bp.FlushAll(); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}

	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer wal.Close()
	if err := wal.SetArchiveDir(archiveDir); err != nil {
		t.Fatalf("SetArchiveDir: %v", err)
	}

	if err := wal.Append(&WALRecord{TxnID: 1, Type: WALUpdate, PageID: 1, Offset: 8, Data: []byte("head")}); err != nil {
		t.Fatalf("append head: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 1, Type: WALCommit}); err != nil {
		t.Fatalf("commit head: %v", err)
	}
	mark, err := wal.Mark()
	if err != nil {
		t.Fatalf("Mark: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 2, Type: WALUpdate, PageID: 1, Offset: 16, Data: []byte("tail")}); err != nil {
		t.Fatalf("append tail: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 2, Type: WALCommit}); err != nil {
		t.Fatalf("commit tail: %v", err)
	}

	if err := wal.CheckpointBefore(bp, mark); err != nil {
		t.Fatalf("CheckpointBefore: %v", err)
	}

	segs, err := ListWALArchiveSegments(archiveDir)
	if err != nil {
		t.Fatalf("ListWALArchiveSegments: %v", err)
	}
	if len(segs) != 1 {
		t.Fatalf("expected 1 archived head segment, got %d", len(segs))
	}
	// Active WAL should still contain the tail records.
	info, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("stat active WAL: %v", err)
	}
	if info.Size() == 0 {
		t.Fatal("expected active WAL tail to remain non-empty after CheckpointBefore")
	}
}

func TestWALArchiveFailureRefusesTruncation(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "fail.db")
	walPath := filepath.Join(dir, "fail.db.wal")
	archiveDir := filepath.Join(dir, "archive_dir")

	backend, err := OpenDisk(dbPath)
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	defer backend.Close()
	bp := NewBufferPool(16, backend)
	defer bp.Close()

	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer wal.Close()
	if err := wal.SetArchiveDir(archiveDir); err != nil {
		t.Fatalf("SetArchiveDir: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 1, Type: WALInsert, Data: []byte("important-payload")}); err != nil {
		t.Fatalf("Append insert: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 1, Type: WALCommit}); err != nil {
		t.Fatalf("Append commit: %v", err)
	}

	// Replace archiveDir with a regular file so archiveSegmentLocked fails.
	if err := os.RemoveAll(archiveDir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	if err := os.WriteFile(archiveDir, []byte("not-a-dir"), 0600); err != nil {
		t.Fatalf("WriteFile blocker: %v", err)
	}

	beforeInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("Stat before: %v", err)
	}

	err = wal.Checkpoint(bp)
	if err == nil {
		t.Fatal("expected Checkpoint to fail when WAL archive target is blocked")
	}
	if !errors.Is(err, ErrImageCommitted) {
		t.Fatalf("expected ErrImageCommitted, got %v", err)
	}

	afterInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("Stat after: %v", err)
	}
	if afterInfo.Size() < beforeInfo.Size() {
		t.Fatalf("WAL was truncated despite archive failure: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}
}

func TestWALArchiveEncryptedReplay(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "enc.db")
	walPath := filepath.Join(dir, "enc.db.wal")
	archiveDir := filepath.Join(dir, "enc_archive")

	block, err := aes.NewCipher(make([]byte, 32))
	if err != nil {
		t.Fatalf("NewCipher: %v", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("NewGCM: %v", err)
	}

	backend, err := OpenDisk(dbPath)
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	defer backend.Close()
	bp := NewBufferPool(16, backend)
	defer bp.Close()
	p, err := bp.NewPage(PageTypeLeaf)
	if err != nil {
		t.Fatalf("NewPage: %v", err)
	}
	bp.Unpin(p)
	if err := bp.FlushAll(); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}

	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	wal.SetEncryptionCipher(aead)
	defer wal.Close()
	if err := wal.SetArchiveDir(archiveDir); err != nil {
		t.Fatalf("SetArchiveDir: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 1, Type: WALUpdate, PageID: 1, Offset: 12, Data: []byte("secret")}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := wal.Append(&WALRecord{TxnID: 1, Type: WALCommit}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := wal.Checkpoint(bp); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Replay encrypted archive onto a fresh pool.
	rb, err := OpenDisk(filepath.Join(dir, "enc_replay.db"))
	if err != nil {
		t.Fatalf("OpenDisk replay: %v", err)
	}
	defer rb.Close()
	rbp := NewBufferPool(16, rb)
	defer rbp.Close()
	rp, err := rbp.NewPage(PageTypeLeaf)
	if err != nil {
		t.Fatalf("NewPage replay: %v", err)
	}
	rbp.Unpin(rp)
	if err := rbp.FlushAll(); err != nil {
		t.Fatalf("FlushAll replay: %v", err)
	}

	res, err := ReplayWALArchive(archiveDir, rbp, aead, 0, time.Time{})
	if err != nil {
		t.Fatalf("ReplayWALArchive encrypted: %v", err)
	}
	if res.SegmentsReplayed != 1 {
		t.Fatalf("SegmentsReplayed = %d, want 1", res.SegmentsReplayed)
	}
	got, err := rbp.GetPage(1)
	if err != nil {
		t.Fatalf("GetPage: %v", err)
	}
	defer rbp.Unpin(got)
	if string(got.Data()[12:18]) != "secret" {
		t.Fatalf("replayed bytes = %q, want secret", string(got.Data()[12:18]))
	}
}
