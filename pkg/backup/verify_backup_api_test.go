package backup

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestManagerVerifyBackupEncryptedAndTamperDetection(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	walPath := filepath.Join(dir, "app.db.wal")
	backupDir := filepath.Join(dir, "backups")
	keyFile := filepath.Join(dir, "backup.key")

	if err := os.WriteFile(dbPath, make([]byte, 16384), 0600); err != nil {
		t.Fatalf("write db: %v", err)
	}
	if err := os.WriteFile(walPath, []byte("wal-payload-for-verify-test"), 0600); err != nil {
		t.Fatalf("write wal: %v", err)
	}
	if err := os.WriteFile(keyFile, []byte("0123456789abcdef0123456789abcdef"), 0600); err != nil {
		t.Fatalf("write key: %v", err)
	}

	cfg := DefaultConfig()
	cfg.BackupDir = backupDir
	cfg.Encrypt = true
	cfg.KeyFile = keyFile
	cfg.CompressionLevel = 6
	cfg.IncludeWAL = true
	cfg.Verify = false // verify explicitly via VerifyBackup API below

	db := &MockDatabase{dbPath: dbPath, walPath: walPath, lsn: 42}
	mgr := NewManager(cfg, db)
	ctx := context.Background()

	b, err := mgr.CreateBackup(ctx, TypeFull)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	if !b.Encrypted {
		t.Fatal("expected backup to be encrypted")
	}

	// 1. Intact encrypted backup + WAL passes VerifyBackup.
	if err := mgr.VerifyBackup(ctx, b.ID); err != nil {
		t.Fatalf("VerifyBackup intact backup failed: %v", err)
	}

	// 2. Non-existent backup ID fails.
	if err := mgr.VerifyBackup(ctx, "does-not-exist"); err == nil {
		t.Fatal("expected VerifyBackup on missing ID to fail")
	}

	// 3. Tampering a byte in the encrypted payload is caught by AES-256-GCM auth tag.
	raw, err := os.ReadFile(b.Destination)
	if err != nil {
		t.Fatalf("read backup file: %v", err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(b.Destination, raw, 0600); err != nil {
		t.Fatalf("tamper backup file: %v", err)
	}
	if err := mgr.VerifyBackup(ctx, b.ID); err == nil {
		t.Fatal("expected VerifyBackup to detect tampered ciphertext")
	}
}
