package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestRotateEncryptedDatabase(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "rot.db")

	oldKey := bytes.Repeat([]byte{0x11}, 32)
	newKey := bytes.Repeat([]byte{0x22}, 32)
	oldCfg := &EncryptionConfig{Enabled: true, Key: oldKey, PBKDF2Iters: 1000}
	newCfg := &EncryptionConfig{Enabled: true, Key: newKey, PBKDF2Iters: 1000}

	// Create encrypted DB with 3 pages.
	disk, err := OpenDisk(dbPath)
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	enc, err := NewEncryptedBackend(disk, oldCfg)
	if err != nil {
		t.Fatalf("NewEncryptedBackend: %v", err)
	}
	if err := PersistSalt(dbPath, enc.config.Salt); err != nil {
		t.Fatalf("PersistSalt: %v", err)
	}
	pages := make([][]byte, 3)
	for i := range pages {
		pages[i] = bytes.Repeat([]byte{byte('A' + i)}, PageSize)
		if _, err := enc.WriteAt(pages[i], int64(i)*int64(PageSize)); err != nil {
			t.Fatalf("WriteAt page %d: %v", i, err)
		}
	}
	if err := enc.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reject rotation when non-empty WAL exists.
	walPath := dbPath + ".wal"
	if err := os.WriteFile(walPath, []byte("pending"), 0600); err != nil {
		t.Fatalf("write wal: %v", err)
	}
	if err := RotateEncryptedDatabase(dbPath, oldCfg, newCfg); err == nil {
		t.Fatal("expected error when non-empty WAL exists")
	}
	if err := os.Remove(walPath); err != nil {
		t.Fatalf("remove wal: %v", err)
	}

	// Wrong old key must fail without touching the database.
	wrongCfg := &EncryptionConfig{Enabled: true, Key: bytes.Repeat([]byte{0x99}, 32), PBKDF2Iters: 1000}
	if err := RotateEncryptedDatabase(dbPath, wrongCfg, newCfg); err == nil {
		t.Fatal("expected error with wrong old key")
	}

	// Rotate to newKey.
	if err := RotateEncryptedDatabase(dbPath, oldCfg, newCfg); err != nil {
		t.Fatalf("RotateEncryptedDatabase: %v", err)
	}

	// Old key must no longer decrypt.
	salt, err := LoadSaltReadOnly(dbPath)
	if err != nil {
		t.Fatalf("LoadSaltReadOnly: %v", err)
	}
	checkDisk, err := OpenDiskReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenDiskReadOnly: %v", err)
	}
	oldCheck := *oldCfg
	oldCheck.Salt = salt
	oldEnc, err := NewEncryptedBackend(checkDisk, &oldCheck)
	if err != nil {
		t.Fatalf("NewEncryptedBackend(old): %v", err)
	}
	buf := make([]byte, PageSize)
	if _, err := oldEnc.ReadAt(buf, 0); err == nil {
		t.Fatal("old key should not decrypt rotated database")
	}
	_ = oldEnc.Close()

	// New key must decrypt every page intact.
	checkDisk2, err := OpenDiskReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenDiskReadOnly(2): %v", err)
	}
	newCheck := *newCfg
	newCheck.Salt = salt
	newEnc, err := NewEncryptedBackend(checkDisk2, &newCheck)
	if err != nil {
		t.Fatalf("NewEncryptedBackend(new): %v", err)
	}
	defer func() { _ = newEnc.Close() }()
	for i, want := range pages {
		if _, err := newEnc.ReadAt(buf, int64(i)*int64(PageSize)); err != nil {
			t.Fatalf("ReadAt page %d: %v", i, err)
		}
		if !bytes.Equal(buf, want) {
			t.Fatalf("page %d mismatch after rotation", i)
		}
	}
}
