package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

func TestDurabilityMultiCheckpointWALArchivePITRE2E(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "app.cdb")
	archiveDir := filepath.Join(dir, "wal_archive")

	ctx := context.Background()
	db, err := engine.Open(dbPath, &engine.Options{
		CoreStorage: engine.CoreStorage{
			WALArchiveDir: archiveDir,
		},
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE ledger (id INT PRIMARY KEY, amount INT)"); err != nil {
		_ = db.Close()
		t.Fatalf("create table: %v", err)
	}
	for i := 1; i <= 10; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO ledger (id, amount) VALUES (?, ?)", i, i*100); err != nil {
			_ = db.Close()
			t.Fatalf("insert batch 1 (%d): %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("checkpoint 1: %v", err)
	}

	for i := 11; i <= 20; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO ledger (id, amount) VALUES (?, ?)", i, i*100); err != nil {
			_ = db.Close()
			t.Fatalf("insert batch 2 (%d): %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("checkpoint 2: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	segs, err := storage.ListWALArchiveSegments(archiveDir)
	if err != nil {
		t.Fatalf("ListWALArchiveSegments: %v", err)
	}
	if len(segs) < 2 {
		t.Fatalf("expected at least 2 archived WAL segments across 2 checkpoints, got %d", len(segs))
	}

	// Reopen and verify all 20 rows survived multi-checkpoint archiving cleanly.
	db2, err := engine.Open(dbPath, nil)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer db2.Close()

	rows, err := db2.Query(ctx, "SELECT COUNT(*), SUM(amount) FROM ledger")
	if err != nil {
		t.Fatalf("query ledger: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected aggregate row")
	}
	var cnt, sum int64
	if err := rows.Scan(&cnt, &sum); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if cnt != 20 || sum != 21000 {
		t.Fatalf("after reopen: count=%d sum=%d, want count=20 sum=21000", cnt, sum)
	}
}

func TestDurabilityEncryptedRekeyReopenE2E(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "enc.cdb")
	keyA := []byte("0123456789abcdef0123456789abcdef")
	keyB := []byte("fedcba9876543210fedcba9876543210")

	ctx := context.Background()
	db, err := engine.Open(dbPath, &engine.Options{
		Security: engine.Security{EncryptionKey: keyA},
	})
	if err != nil {
		t.Fatalf("open encrypted db with keyA: %v", err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE secrets (id INT PRIMARY KEY, val VARCHAR(64))"); err != nil {
		_ = db.Close()
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO secrets (id, val) VALUES (1, 'alpha'), (2, 'beta')"); err != nil {
		_ = db.Close()
		t.Fatalf("insert: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		t.Fatalf("checkpoint before rekey: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close before rekey: %v", err)
	}

	oldCfg := &storage.EncryptionConfig{Enabled: true, Key: keyA, Algorithm: "aes-256-gcm", UseArgon2: true}
	newCfg := &storage.EncryptionConfig{Enabled: true, Key: keyB, Algorithm: "aes-256-gcm", UseArgon2: true}
	if err := storage.RotateEncryptedDatabase(dbPath, oldCfg, newCfg); err != nil {
		t.Fatalf("RotateEncryptedDatabase: %v", err)
	}

	// Opening with old keyA must fail cleanly.
	if badDB, err := engine.Open(dbPath, &engine.Options{
		Security: engine.Security{EncryptionKey: keyA},
	}); err == nil {
		_ = badDB.Close()
		t.Fatal("expected opening rotated database with old keyA to fail")
	}

	// Opening with new keyB must succeed and preserve all rows.
	db2, err := engine.Open(dbPath, &engine.Options{
		Security: engine.Security{EncryptionKey: keyB},
	})
	if err != nil {
		t.Fatalf("reopen encrypted db with keyB: %v", err)
	}
	defer db2.Close()

	rows, err := db2.Query(ctx, "SELECT COUNT(*) FROM secrets")
	if err != nil {
		t.Fatalf("query secrets: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected count row")
	}
	var cnt int64
	if err := rows.Scan(&cnt); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if cnt != 2 {
		t.Fatalf("secrets count after rekey = %d, want 2", cnt)
	}
}
