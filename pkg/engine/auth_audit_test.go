package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/audit"
)

// TestLogAuthEventWritesTheAuditLog: login attempts — failed ones in
// particular — were never written to the audit log (S6).
func TestLogAuthEventWritesTheAuditLog(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "audit.log")
	db, err := Open(":memory:", &Options{Security: Security{AuditConfig: &audit.Config{
		Enabled: true, LogFile: logPath, LogFormat: "json",
	}}})
	if err != nil {
		t.Fatal(err)
	}
	db.LogAuthEvent("mallory", "203.0.113.7", "password", false, errors.New("invalid credentials"))
	db.LogAuthEvent("alice", "198.51.100.2", "mysql_native_password", true, nil)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	b, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	log := string(b)
	for _, want := range []string{"mallory", "203.0.113.7", "LOGIN password FAILED", "alice", "LOGIN mysql_native_password"} {
		if !strings.Contains(log, want) {
			t.Fatalf("audit log lacks %q:\n%s", want, log)
		}
	}
	if _, err := audit.VerifyLogFile(logPath, nil); err != nil {
		t.Fatalf("audit log chain: %v", err)
	}
}
