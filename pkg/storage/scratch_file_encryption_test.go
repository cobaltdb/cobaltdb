package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestScratchFile_EncryptedOnDiskAndRandomAccess(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "spill.tmp")

	sf, err := CreateScratchFile(path)
	if err != nil {
		t.Fatalf("CreateScratchFile: %v", err)
	}
	defer func() { _ = sf.Close() }()

	secret := []byte("SUPER_SECRET_CUSTOMER_SSN_123-45-6789_AND_PAYMENT_TOKEN")
	origCopy := append([]byte(nil), secret...)

	// Write at an unaligned offset crossing multiple 16-byte AES blocks.
	const off1 = 7
	if n, err := sf.WriteAt(secret, off1); err != nil || n != len(secret) {
		t.Fatalf("WriteAt(%d): n=%d err=%v", off1, n, err)
	}
	if !bytes.Equal(secret, origCopy) {
		t.Fatal("WriteAt mutated caller buffer")
	}

	// Verify raw file on disk does NOT contain plaintext.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile raw scratch: %v", err)
	}
	if bytes.Contains(raw, []byte("SUPER_SECRET")) || bytes.Contains(raw, []byte("123-45-6789")) {
		t.Fatalf("scratch file leaked plaintext to disk: %q", raw)
	}

	// Read back full payload at original offset.
	got := make([]byte, len(secret))
	if n, err := sf.ReadAt(got, off1); err != nil || n != len(secret) {
		t.Fatalf("ReadAt(%d): n=%d err=%v", off1, n, err)
	}
	if !bytes.Equal(got, origCopy) {
		t.Fatalf("round-trip mismatch: got %q want %q", got, origCopy)
	}

	// Read a mid-block slice across a 16-byte boundary.
	sub := make([]byte, 23)
	if n, err := sf.ReadAt(sub, off1+11); err != nil || n != len(sub) {
		t.Fatalf("ReadAt sub: n=%d err=%v", n, err)
	}
	if !bytes.Equal(sub, origCopy[11:11+23]) {
		t.Fatalf("sub-slice mismatch: got %q want %q", sub, origCopy[11:11+23])
	}

	// Read past EOF must return decrypted prefix + zero-filled tail.
	tailBuf := make([]byte, 32)
	for i := range tailBuf {
		tailBuf[i] = 0xAA
	}
	readStart := int64(off1 + len(secret) - 5)
	if n, err := sf.ReadAt(tailBuf, readStart); err != nil || n != len(tailBuf) {
		t.Fatalf("ReadAt past EOF: n=%d err=%v", n, err)
	}
	if !bytes.Equal(tailBuf[:5], origCopy[len(origCopy)-5:]) {
		t.Fatalf("EOF prefix mismatch: got %q want %q", tailBuf[:5], origCopy[len(origCopy)-5:])
	}
	for i := 5; i < len(tailBuf); i++ {
		if tailBuf[i] != 0 {
			t.Fatalf("expected zero padding at tailBuf[%d], got %d", i, tailBuf[i])
		}
	}
}

func TestWAL_CheckpointPreservesBufferSize(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "test.cdb")
	walPath := filepath.Join(dir, "test.cdb.wal")

	disk, err := OpenDisk(dbPath)
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	defer func() { _ = disk.Close() }()

	bp := NewBufferPool(64, disk)
	wal, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	defer func() { _ = wal.Close() }()

	if err := wal.Checkpoint(bp); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if got := wal.bufWriter.Size(); got != 1024*1024 {
		t.Fatalf("WAL.Checkpoint shrunk bufWriter to %d bytes, want %d", got, 1024*1024)
	}
}
