package main

import "testing"

func TestResolveBinlogDir(t *testing.T) {
	if got := resolveBinlogDir("", ""); got != "" {
		t.Fatalf("empty = %q, want empty", got)
	}
	if got := resolveBinlogDir("", " /var/lib/cobaltdb/binlog "); got != "/var/lib/cobaltdb/binlog" {
		t.Fatalf("env fallback = %q", got)
	}
	if got := resolveBinlogDir(" /cli/binlog ", "/env/binlog"); got != "/cli/binlog" {
		t.Fatalf("flag precedence = %q, want /cli/binlog", got)
	}
}
