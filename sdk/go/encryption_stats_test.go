package cobaltdb

import (
	"context"
	"path/filepath"
	"testing"
)

func TestOpenEncryptedDBAndStatsAfterClose(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "enc_sdk.cdb")
	key := []byte("0123456789abcdef0123456789abcdef")

	db, err := Open(&Config{
		Database:      dbPath,
		EncryptionKey: key,
	})
	if err != nil {
		t.Fatalf("Open encrypted: %v", err)
	}
	if st := db.Stats(); st.OpenConnections != 1 || st.Idle != 1 {
		t.Fatalf("Stats while open = %+v, want OpenConnections=1 Idle=1", st)
	}

	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE kv (k INT PRIMARY KEY, v VARCHAR(32))"); err != nil {
		_ = db.Close()
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO kv VALUES (1, 'secret')"); err != nil {
		_ = db.Close()
		t.Fatalf("INSERT: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if st := db.Stats(); st.OpenConnections != 0 || st.Idle != 0 {
		t.Fatalf("Stats after Close = %+v, want all zeros", st)
	}

	// Reopening without the encryption key must fail.
	if bad, err := Open(&Config{Database: dbPath}); err == nil {
		_ = bad.Close()
		t.Fatal("expected reopening encrypted DB without key to fail")
	}

	// Reopening with the same key must succeed and preserve data.
	db2, err := Open(&Config{
		Database:      dbPath,
		EncryptionKey: key,
	})
	if err != nil {
		t.Fatalf("reopen encrypted: %v", err)
	}
	defer db2.Close()

	rows, err := db2.Query(ctx, "SELECT v FROM kv WHERE k = 1")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected row k=1")
	}
	var val string
	if err := rows.Scan(&val); err != nil || val != "secret" {
		t.Fatalf("val = %q, err = %v; want secret", val, err)
	}
}
