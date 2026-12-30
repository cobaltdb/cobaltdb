package main

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestLoadEncryptionKeyFileAndOpenEncryptedDB(t *testing.T) {
	dir := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")

	rawPath := filepath.Join(dir, "raw.key")
	if err := os.WriteFile(rawPath, key, 0600); err != nil {
		t.Fatal(err)
	}
	gotRaw, err := loadEncryptionKeyFile(rawPath)
	if err != nil || string(gotRaw) != string(key) {
		t.Fatalf("loadEncryptionKeyFile(raw) = %q, %v; want %q", gotRaw, err, key)
	}

	hexPath := filepath.Join(dir, "hex.key")
	if err := os.WriteFile(hexPath, []byte(hex.EncodeToString(key)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	gotHex, err := loadEncryptionKeyFile(hexPath)
	if err != nil || string(gotHex) != string(key) {
		t.Fatalf("loadEncryptionKeyFile(hex) = %q, %v; want %q", gotHex, err, key)
	}

	badPath := filepath.Join(dir, "bad.key")
	if err := os.WriteFile(badPath, []byte("short"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadEncryptionKeyFile(badPath); err == nil {
		t.Fatal("expected error for short key file")
	}

	// Create an encrypted DB, then reopen it using openDB with flagEncryptionKeyFile.
	dbPath := filepath.Join(dir, "enc.cdb")
	db, err := engine.Open(dbPath, &engine.Options{
		Security: engine.Security{EncryptionKey: key},
	})
	if err != nil {
		t.Fatalf("engine.Open encrypted: %v", err)
	}
	if _, err := db.Exec(context.Background(), "CREATE TABLE t (id INT PRIMARY KEY)"); err != nil {
		_ = db.Close()
		t.Fatalf("create table in encrypted db: %v", err)
	}
	if _, err := db.Exec(context.Background(), "INSERT INTO t VALUES (1)"); err != nil {
		_ = db.Close()
		t.Fatalf("insert in encrypted db: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close encrypted db: %v", err)
	}

	prev := flagEncryptionKeyFile
	flagEncryptionKeyFile = hexPath
	defer func() { flagEncryptionKeyFile = prev }()

	reopened := openDB(dbPath, false)
	defer reopened.Close()
	rows, err := reopened.Query(context.Background(), "SELECT COUNT(*) FROM t")
	if err != nil {
		t.Fatalf("query reopened encrypted db: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("expected count row")
	}
	var cnt int64
	if err := rows.Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("count = %d, err = %v; want 1", cnt, err)
	}
}
