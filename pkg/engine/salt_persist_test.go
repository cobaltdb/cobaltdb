package engine

import (
	"os"
	"path/filepath"
	"testing"
)

// A new encrypted database whose salt sidecar could not be written only
// logged a warning and opened anyway; everything written under that random
// salt was unreadable after a restart. Open now fails instead.
func TestOpenFailsWhenEncryptionSaltCannotBePersisted(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "enc.db")
	// A directory where the salt file should go makes the write fail.
	if err := os.Mkdir(dbPath+".salt", 0o700); err != nil {
		t.Fatal(err)
	}
	opts := durabilityTestOptions()
	opts.Security.EncryptionKey = []byte("0123456789abcdef0123456789abcdef")
	db, err := Open(dbPath, opts)
	if err == nil {
		_ = db.Close()
		t.Fatal("Open succeeded although the encryption salt could not be persisted")
	}
}
