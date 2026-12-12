package engine

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/audit"
)

func TestAuditLogsActualSQLClientIPAndAdminEvents(t *testing.T) {
	dir := t.TempDir()
	auditPath := filepath.Join(dir, "audit.log")

	db, err := Open(filepath.Join(dir, "audit.cdb"), &Options{
		CoreStorage: CoreStorage{
			CacheSize: 64,
		},
		Security: Security{
			AuditConfig: &audit.Config{
				Enabled:    true,
				LogFile:    auditPath,
				LogFormat:  "json",
				LogQueries: true,
				LogDDL:     true,
			},
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	ctx := WithAuditClientIP(context.Background(), "198.51.100.42")
	if _, err := db.Exec(ctx, "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO accounts (id, name) VALUES (1, 'alice')"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	rows, err := db.Query(ctx, "SELECT name FROM accounts WHERE id = 1")
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	_ = rows.Close()
	db.LogAdminEvent("admin", "GRANT SELECT ON tenant_a.accounts (alice)", "198.51.100.42", nil)

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	raw, err := os.ReadFile(auditPath)
	if err != nil {
		t.Fatalf("ReadFile audit log: %v", err)
	}
	content := string(raw)
	if !strings.Contains(content, "INSERT INTO accounts") {
		t.Fatalf("audit log missing actual INSERT SQL text:\n%s", content)
	}
	if !strings.Contains(content, "SELECT name FROM accounts") {
		t.Fatalf("audit log missing actual SELECT SQL text:\n%s", content)
	}
	if !strings.Contains(content, "198.51.100.42") {
		t.Fatalf("audit log missing client IP:\n%s", content)
	}
	if !strings.Contains(content, "GRANT SELECT ON tenant_a.accounts (alice)") {
		t.Fatalf("audit log missing admin GRANT event:\n%s", content)
	}
}
