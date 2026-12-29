package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/cobaltdb/cobaltdb/sdk/go"
)

func TestCreateMigrationHeaderMatchesTimestampVersion(t *testing.T) {
	dir := t.TempDir()
	if err := createMigration(dir, "add_users"); err != nil {
		t.Fatalf("createMigration: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 migration files, got %d", len(entries))
	}
	for _, e := range entries {
		prefix := strings.SplitN(e.Name(), "_", 2)[0]
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("ReadFile %s: %v", e.Name(), err)
		}
		if !strings.Contains(string(data), "-- Version: "+prefix) {
			t.Fatalf("%s header version mismatch: %q (want -- Version: %s)", e.Name(), string(data), prefix)
		}
	}
}

func TestMigrateDownToZeroRevertsAllMigrations(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "test.cdb")

	if err := os.WriteFile(filepath.Join(dir, "1_init_up.sql"), []byte("CREATE TABLE t1 (id INT PRIMARY KEY);"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "1_init_down.sql"), []byte("DROP TABLE t1;"), 0600); err != nil {
		t.Fatal(err)
	}

	db, err := sql.Open("cobaltdb", "database="+dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	if err := ensureMigrationsTable(db); err != nil {
		t.Fatalf("ensureMigrationsTable: %v", err)
	}
	if err := migrateUp(db, dir, 0); err != nil {
		t.Fatalf("migrateUp: %v", err)
	}
	if err := migrateDown(db, dir, 0); err != nil {
		t.Fatalf("migrateDown(0): %v", err)
	}
	applied, err := getAppliedMigrations(db)
	if err != nil {
		t.Fatalf("getAppliedMigrations: %v", err)
	}
	if len(applied) != 0 {
		t.Fatalf("expected 0 applied migrations after migrateDown(0), got %d", len(applied))
	}
	if err := migrateDown(db, dir, -1); err == nil {
		t.Fatal("expected migrateDown(-1) to fail")
	}
}
