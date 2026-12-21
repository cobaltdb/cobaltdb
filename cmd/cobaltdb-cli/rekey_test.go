package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestRunRekeyCommand(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "cli_rekey.db")
	oldKey := bytes.Repeat([]byte{0x31}, 32)
	newKey := bytes.Repeat([]byte{0x42}, 32)

	oldKeyFile := filepath.Join(dir, "old.hex")
	newKeyFile := filepath.Join(dir, "new.b64")
	if err := os.WriteFile(oldKeyFile, []byte(hex.EncodeToString(oldKey)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(newKeyFile, []byte(base64.StdEncoding.EncodeToString(newKey)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}

	disk, err := storage.OpenDisk(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := storage.NewEncryptedBackend(disk, &storage.EncryptionConfig{
		Enabled:     true,
		Key:         oldKey,
		PBKDF2Iters: 1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.PersistSalt(dbPath, enc.GetSalt()); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("R"), storage.PageSize)
	if _, err := enc.WriteAt(want, 0); err != nil {
		t.Fatal(err)
	}
	if err := enc.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}

	if err := runRekeyCommand([]string{"-old-key-file", oldKeyFile, "-new-key-file", newKeyFile}, ":memory:", true); err == nil {
		t.Fatal("expected error for in-memory database")
	}
	if err := runRekeyCommand([]string{"-old-key-file", oldKeyFile, "-new-key-file", newKeyFile, "-pbkdf2-iters", "1000"}, dbPath, false); err != nil {
		t.Fatalf("runRekeyCommand: %v", err)
	}

	salt, err := storage.LoadSaltReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := storage.OpenDiskReadOnly(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.NewEncryptedBackend(rd, &storage.EncryptionConfig{
		Enabled:     true,
		Key:         newKey,
		Salt:        salt,
		PBKDF2Iters: 1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	got := make([]byte, storage.PageSize)
	if _, err := reopened.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt with new key: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("page data mismatch after CLI rekey")
	}
}
