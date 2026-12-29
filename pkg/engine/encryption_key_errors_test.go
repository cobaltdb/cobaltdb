package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// Opening an encrypted database with the wrong key, or with none, must say
// so: the errors were "decryption failed: cipher: message authentication
// failed" and "page is corrupted", the second sending an operator to
// restore a backup of a database that was fine.
func TestEncryptedDatabaseKeyErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "enc.cb")
	open := func(key string) (*DB, error) {
		opts := DefaultOptions()
		if key != "" {
			opts.Security.EncryptionKey = []byte(key)
		}
		return Open(path, opts)
	}
	db, err := open("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(context.Background(), "CREATE TABLE t (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := open("fedcba9876543210fedcba9876543210"); err == nil || !strings.Contains(err.Error(), "encryption key is wrong") {
		t.Fatalf("wrong key: %v", err)
	}
	if _, err := open(""); err == nil || !strings.Contains(err.Error(), "database file is encrypted") {
		t.Fatalf("no key: %v", err)
	}
	db, err = open("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatalf("right key after the failed opens: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(context.Background(), "INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
}
