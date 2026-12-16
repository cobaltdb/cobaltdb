package main

import "testing"

func TestParseBackupRestoreArgs(t *testing.T) {
	id, target, wal, err := parseBackupRestoreArgs([]string{"bkp-1"}, "app.db.restored")
	if err != nil || id != "bkp-1" || target != "app.db.restored" || wal != "" {
		t.Fatalf("basic restore parse = (%q, %q, %q, %v)", id, target, wal, err)
	}

	id, target, wal, err = parseBackupRestoreArgs([]string{"bkp-2", "--to", "/tmp/pitr.db", "--wal", "/tmp/archive.wal"}, "default.db")
	if err != nil || id != "bkp-2" || target != "/tmp/pitr.db" || wal != "/tmp/archive.wal" {
		t.Fatalf("pitr restore parse = (%q, %q, %q, %v)", id, target, wal, err)
	}

	for _, bad := range [][]string{
		{},
		{"bkp-3", "--to"},
		{"bkp-3", "--wal"},
		{"bkp-3", "--bogus"},
	} {
		if _, _, _, err := parseBackupRestoreArgs(bad, "default.db"); err == nil {
			t.Errorf("parseBackupRestoreArgs(%v) succeeded, want error", bad)
		}
	}
}
