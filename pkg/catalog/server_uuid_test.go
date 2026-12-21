package catalog

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadOrCreateServerUUID(t *testing.T) {
	dir := t.TempDir()

	// Read-only on empty directory must not create auto.cnf.
	if _, err := LoadOrCreateServerUUID(dir, true); err != nil {
		t.Fatalf("readOnly LoadOrCreateServerUUID: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "auto.cnf")); !os.IsNotExist(err) {
		t.Fatalf("readOnly open must not create auto.cnf, stat err=%v", err)
	}

	// Read-write creates auto.cnf in MySQL's format with valid UUIDv4.
	u1, err := LoadOrCreateServerUUID(dir, false)
	if err != nil {
		t.Fatalf("LoadOrCreateServerUUID create: %v", err)
	}
	if !isValidUUID(u1) {
		t.Fatalf("generated uuid %q is not valid", u1)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "auto.cnf"))
	if err != nil {
		t.Fatalf("read auto.cnf: %v", err)
	}
	if !strings.Contains(string(raw), "[auto]\nserver-uuid="+u1+"\n") {
		t.Fatalf("unexpected auto.cnf content: %q", string(raw))
	}

	// Reopening (read-write or read-only) returns the exact same UUID.
	u2, err := LoadOrCreateServerUUID(dir, false)
	if err != nil || u2 != u1 {
		t.Fatalf("reopen rw = (%q, %v), want (%q, nil)", u2, err, u1)
	}
	u3, err := LoadOrCreateServerUUID(dir, true)
	if err != nil || u3 != u1 {
		t.Fatalf("reopen ro = (%q, %v), want (%q, nil)", u3, err, u1)
	}
}
