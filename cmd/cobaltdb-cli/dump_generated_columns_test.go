package main

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A dump wrote every column of a row, generated ones included, and the
// restore refuses explicit values for generated columns; the dump now
// leaves them out and the restore computes them again.
func TestDumpRestoreGeneratedColumns(t *testing.T) {
	ctx := context.Background()
	opts := &engine.Options{CoreStorage: engine.CoreStorage{InMemory: true}}
	src, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for _, s := range []string{
		`CREATE TABLE g (id INTEGER PRIMARY KEY, a INTEGER, twice INTEGER AS (a * 2) STORED)`,
		`INSERT INTO g (id, a) VALUES (1, 21)`,
	} {
		if _, err := src.Exec(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	dumpPath := filepath.Join(t.TempDir(), "gen.sql")
	if err := dumpDatabase(src, dumpPath); err != nil {
		t.Fatalf("dump: %v", err)
	}
	dst, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	if err := restoreDatabase(dst, dumpPath); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if got := scalarCLI(t, dst, `SELECT twice FROM g WHERE id = 1`); got != "42" {
		t.Fatalf("restored generated value = %s, want 42", got)
	}
	if _, err := dst.Exec(ctx, `INSERT INTO g (id, a) VALUES (2, 5)`); err != nil {
		t.Fatal(err)
	}
	if got := scalarCLI(t, dst, `SELECT twice FROM g WHERE id = 2`); got != "10" {
		t.Fatalf("generated column after restore = %s, want 10 (definition lost)", got)
	}
}
