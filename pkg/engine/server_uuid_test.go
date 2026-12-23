package engine

import (
	"path/filepath"
	"testing"
)

func TestDBServerUUIDPersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "uuid.db")

	db1, err := Open(dbPath, nil)
	if err != nil {
		t.Fatalf("open 1: %v", err)
	}
	u1 := db1.ServerUUID()
	if len(u1) != 36 {
		t.Fatalf("unexpected ServerUUID length: %q", u1)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close 1: %v", err)
	}

	db2, err := Open(dbPath, nil)
	if err != nil {
		t.Fatalf("open 2: %v", err)
	}
	defer func() { _ = db2.Close() }()
	if u2 := db2.ServerUUID(); u2 != u1 {
		t.Fatalf("ServerUUID changed across reopen: %q -> %q", u1, u2)
	}
}
