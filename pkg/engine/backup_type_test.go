package engine

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/backup"
)

// An unknown backup type used to silently create a full backup, so the
// CLI's documented "differential" (and any typo) never did what it said.
func TestCreateBackupTypeSelection(t *testing.T) {
	dir := t.TempDir()
	opts := durabilityTestOptions()
	opts.Backup.Dir = filepath.Join(dir, "backups")
	db, err := Open(filepath.Join(dir, "b.db"), opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}

	if _, err := db.CreateBackup(ctx, "differentail"); err == nil {
		t.Fatal("CreateBackup accepted an unknown backup type")
	}
	full, err := db.CreateBackup(ctx, "full")
	if err != nil {
		t.Fatalf("full backup: %v", err)
	}
	if full.Type != backup.TypeFull {
		t.Fatalf("full backup has type %v", full.Type)
	}
	diff, err := db.CreateBackup(ctx, "differential")
	if err != nil {
		t.Fatalf("differential backup: %v", err)
	}
	if diff.Type != backup.TypeDifferential {
		t.Fatalf("differential request produced type %v, want TypeDifferential", diff.Type)
	}
}
