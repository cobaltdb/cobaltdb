package backup

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncryptedBackupFullIncrementalWALAndTamperDetection(t *testing.T) {
	tempDir := t.TempDir()

	// Write a 32-byte key as 64 hex chars.
	rawKey := make([]byte, 32)
	if _, err := rand.Read(rawKey); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	keyPath := filepath.Join(tempDir, "backup.key")
	if err := os.WriteFile(keyPath, []byte(hex.EncodeToString(rawKey)+"\n"), 0600); err != nil {
		t.Fatalf("WriteFile key: %v", err)
	}

	// Build a multi-chunk database file (> 64 KiB) with recognizable plaintext.
	dbPath := filepath.Join(tempDir, "app.db")
	secretMarker := "TOP-SECRET-CUSTOMER-SSN-999-88-7777"
	initialData := bytes.Repeat([]byte(secretMarker+"|"), 4000) // ~144 KiB
	if err := os.WriteFile(dbPath, initialData, 0600); err != nil {
		t.Fatalf("WriteFile db: %v", err)
	}

	walPath := filepath.Join(tempDir, "app.db.wal")
	walSecret := []byte("SENSITIVE-WAL-RECORD-PAYLOAD-12345")
	if err := os.WriteFile(walPath, walSecret, 0600); err != nil {
		t.Fatalf("WriteFile wal: %v", err)
	}

	mockDB := &MockDatabase{
		dbPath:  dbPath,
		walPath: walPath,
		lsn:     42,
	}

	cfg := DefaultConfig()
	cfg.BackupDir = filepath.Join(tempDir, "backups")
	cfg.CompressionLevel = 6
	cfg.IncludeWAL = true
	cfg.Verify = true
	cfg.Encrypt = true
	cfg.KeyFile = keyPath

	mgr := NewManager(cfg, mockDB)

	// 1. Full encrypted backup + LSN metadata.
	fullBkp, err := mgr.CreateBackup(t.Context(), TypeFull)
	if err != nil {
		t.Fatalf("CreateBackup(full): %v", err)
	}
	if !fullBkp.Encrypted {
		t.Fatal("expected fullBkp.Encrypted == true")
	}
	if !strings.HasSuffix(fullBkp.Destination, ".db.gz.enc") {
		t.Fatalf("Destination = %q, want .db.gz.enc suffix", fullBkp.Destination)
	}
	if fullBkp.StartLSN != 42 || fullBkp.EndLSN != 42 {
		t.Fatalf("StartLSN/EndLSN = (%d, %d), want (42, 42)", fullBkp.StartLSN, fullBkp.EndLSN)
	}

	// On-disk backup and copied WAL must NOT contain plaintext markers.
	encBytes, err := os.ReadFile(fullBkp.Destination)
	if err != nil {
		t.Fatalf("ReadFile encrypted backup: %v", err)
	}
	if !bytes.HasPrefix(encBytes, []byte(encMagic)) {
		t.Fatal("encrypted backup missing CBDBENC1 header")
	}
	if bytes.Contains(encBytes, []byte(secretMarker)) {
		t.Fatal("plaintext leaked into encrypted backup file")
	}
	walBackupDir, err := mgr.backupWALDir(fullBkp.ID)
	if err != nil {
		t.Fatalf("backupWALDir: %v", err)
	}
	walBackupFile := filepath.Join(walBackupDir, "wal")
	encWALBytes, err := os.ReadFile(walBackupFile)
	if err != nil {
		t.Fatalf("ReadFile encrypted WAL: %v", err)
	}
	if bytes.Contains(encWALBytes, walSecret) {
		t.Fatal("plaintext leaked into encrypted WAL backup file")
	}

	// 2. Incremental encrypted backup after modifying DB + advancing LSN.
	updatedData := append([]byte(nil), initialData...)
	copy(updatedData[70000:], []byte("SECOND-CHUNK-DELTA-UPDATE-SECRET"))
	if err := os.WriteFile(dbPath, updatedData, 0600); err != nil {
		t.Fatalf("WriteFile updated db: %v", err)
	}
	updatedWAL := []byte("UPDATED-SENSITIVE-WAL-RECORD-67890")
	if err := os.WriteFile(walPath, updatedWAL, 0600); err != nil {
		t.Fatalf("WriteFile updated wal: %v", err)
	}
	mockDB.lsn = 99

	incBkp, err := mgr.CreateBackup(t.Context(), TypeIncremental)
	if err != nil {
		t.Fatalf("CreateBackup(incremental): %v", err)
	}
	if incBkp.StartLSN != 99 || incBkp.EndLSN != 99 {
		t.Fatalf("incremental StartLSN/EndLSN = (%d, %d), want (99, 99)", incBkp.StartLSN, incBkp.EndLSN)
	}

	// 3. Restore incremental chain and verify exact DB + WAL contents.
	restorePath := filepath.Join(tempDir, "restored", "app.db")
	if err := mgr.Restore(t.Context(), incBkp.ID, restorePath); err != nil {
		t.Fatalf("Restore(incremental): %v", err)
	}
	gotDB, err := os.ReadFile(restorePath)
	if err != nil {
		t.Fatalf("ReadFile restored db: %v", err)
	}
	if !bytes.Equal(gotDB, updatedData) {
		t.Fatal("restored DB bytes do not match updatedData")
	}
	gotWAL, err := os.ReadFile(restorePath + ".wal")
	if err != nil {
		t.Fatalf("ReadFile restored wal: %v", err)
	}
	if !bytes.Equal(gotWAL, updatedWAL) {
		t.Fatalf("restored WAL = %q, want %q", gotWAL, updatedWAL)
	}

	// 4. Wrong key must fail restore.
	wrongKeyPath := filepath.Join(tempDir, "wrong.key")
	wrongKey := bytes.Repeat([]byte{0xab}, 32)
	if err := os.WriteFile(wrongKeyPath, wrongKey, 0600); err != nil {
		t.Fatalf("WriteFile wrong key: %v", err)
	}
	wrongCfg := *cfg
	wrongCfg.KeyFile = wrongKeyPath
	wrongMgr := NewManager(&wrongCfg, mockDB)
	if err := wrongMgr.Restore(t.Context(), fullBkp.ID, filepath.Join(tempDir, "wrong-restore.db")); err == nil {
		t.Fatal("Restore with wrong key should fail")
	}

	// 5. Bit-flip tampering in ciphertext must fail verifyBackup and Restore.
	tampered := append([]byte(nil), encBytes...)
	tampered[len(tampered)-10] ^= 0x01
	if err := os.WriteFile(fullBkp.Destination, tampered, 0600); err != nil {
		t.Fatalf("WriteFile tampered: %v", err)
	}
	if err := mgr.verifyBackup(fullBkp); err == nil {
		t.Fatal("verifyBackup should fail on tampered ciphertext")
	}
	if err := mgr.Restore(t.Context(), fullBkp.ID, filepath.Join(tempDir, "tampered-restore.db")); err == nil {
		t.Fatal("Restore should fail on tampered ciphertext")
	}
}
