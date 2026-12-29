package audit

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAuditCategoryFiltersHonored(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "audit.log")
	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.LogFile = logPath
	cfg.LogFormat = "json"
	cfg.LogQueries = false
	cfg.LogDDL = true
	cfg.LogConnections = false
	cfg.LogFailedLogins = false

	al, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	al.LogQuery("alice", "SELECT 1", time.Millisecond, 1, nil)
	al.LogDDL("alice", "CREATE", "CREATE TABLE t (id INT)", nil)
	al.LogConnection("127.0.0.1", "CONNECT", nil)
	al.LogAuth("alice", "LOGIN", false, "127.0.0.1", nil)
	al.LogAuth("alice", "LOGIN", true, "127.0.0.1", nil)

	if err := al.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	content := string(raw)
	if strings.Contains(content, `"type":0`) {
		t.Fatalf("expected QUERY (type 0) to be filtered out when LogQueries=false: %s", content)
	}
	if strings.Contains(content, `"type":4`) {
		t.Fatalf("expected CONNECTION (type 4) to be filtered out when LogConnections=false: %s", content)
	}
	if strings.Contains(content, `"status":"FAILURE"`) {
		t.Fatalf("expected failed login to be filtered out when LogFailedLogins=false: %s", content)
	}
	if !strings.Contains(content, `"type":1`) {
		t.Fatalf("expected DDL (type 1) event to be logged when LogDDL=true: %s", content)
	}
	if !strings.Contains(content, `"type":3`) {
		t.Fatalf("expected successful AUTH (type 3) event to remain logged: %s", content)
	}
}

func TestMaskPasswordPatternHandlesEscapedQuotesAndReplace(t *testing.T) {
	al := &Logger{config: DefaultConfig()}

	cases := []struct {
		name     string
		query    string
		mustHide []string
	}{
		{
			name:     "doubled single quotes",
			query:    "ALTER USER 'bob' IDENTIFIED BY 'pa''ss_secret_1'",
			mustHide: []string{"pa''ss_secret_1", "ss_secret_1"},
		},
		{
			name:     "backslash escaped quote",
			query:    `CREATE USER 'carol' IDENTIFIED BY 'sec\'ret_tail'`,
			mustHide: []string{`sec\'ret_tail`, "ret_tail"},
		},
		{
			name:     "set password with replace",
			query:    "SET PASSWORD FOR 'dave' = 'new_s3cret' REPLACE 'old_s3cret'",
			mustHide: []string{"new_s3cret", "old_s3cret"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev := &Event{Query: tc.query}
			al.maskSensitiveData(ev)
			for _, secret := range tc.mustHide {
				if strings.Contains(ev.Query, secret) {
					t.Fatalf("secret %q leaked in masked query: %q", secret, ev.Query)
				}
			}
		})
	}
}
