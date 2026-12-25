package engine

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestEmbeddedOptionsAndIdiomaticScanHelpers(t *testing.T) {
	opts := EmbeddedOptions()
	if opts.CoreStorage.CacheSize != 2048 {
		t.Fatalf("EmbeddedOptions CacheSize = %d, want 2048", opts.CoreStorage.CacheSize)
	}
	if opts.Scheduler.EnableScheduler {
		t.Fatal("EmbeddedOptions should disable background scheduler by default")
	}

	// Non-":memory:" path with InMemory: true must not start disk flusher, fail, or write auto.cnf.
	t.Chdir(t.TempDir())
	opts.CoreStorage.InMemory = true
	db, err := Open("virtual-embedded-name", opts)
	if err != nil {
		t.Fatalf("Open(InMemory=true): %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := os.Stat("auto.cnf"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("InMemory=true must not write auto.cnf, stat err=%v", err)
	}

	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE nums (id INTEGER PRIMARY KEY, u INTEGER, f REAL, label TEXT)"); err != nil {
		t.Fatalf("create: %v", err)
	}

	// ErrNoRows on DB.QueryRow
	var dummy int
	if err := db.QueryRow(ctx, "SELECT id FROM nums WHERE id = 999").Scan(&dummy); !errors.Is(err, ErrNoRows) {
		t.Fatalf("DB.QueryRow empty err = %v, want ErrNoRows", err)
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO nums VALUES (1, 42, 3.5, NULL)"); err != nil {
		t.Fatalf("tx insert: %v", err)
	}

	// Tx.QueryRow + sql.Scanner + int32/uint64/float32 scanning
	var (
		id32  int32
		u64   uint64
		f32   float32
		label sql.NullString
	)
	if err := tx.QueryRow(ctx, "SELECT id, u, f, label FROM nums WHERE id = 1").Scan(&id32, &u64, &f32, &label); err != nil {
		t.Fatalf("Tx.QueryRow Scan: %v", err)
	}
	if id32 != 1 || u64 != 42 || f32 != 3.5 || label.Valid {
		t.Fatalf("unexpected scanned values: id32=%d u64=%d f32=%v label=%+v", id32, u64, f32, label)
	}
	if err := tx.QueryRow(ctx, "SELECT id FROM nums WHERE id = 999").Scan(&dummy); !errors.Is(err, ErrNoRows) {
		t.Fatalf("Tx.QueryRow empty err = %v, want ErrNoRows", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rows, err := db.Query(ctx, "SELECT id FROM nums")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("Scan: %v", err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("Rows.Err: %v", err)
	}
}

func TestEmbeddedMultiDBSecureFilePrivIsolated(t *testing.T) {
	dirA := t.TempDir()

	optsA := EmbeddedOptions()
	optsA.CoreStorage.InMemory = true
	optsA.Security.FDWAllowedDirs = []string{dirA}
	dbA, err := Open(":memory:", optsA)
	if err != nil {
		t.Fatalf("Open dbA: %v", err)
	}
	defer func() { _ = dbA.Close() }()

	optsB := EmbeddedOptions()
	optsB.CoreStorage.InMemory = true
	dbB, err := Open(":memory:", optsB)
	if err != nil {
		t.Fatalf("Open dbB: %v", err)
	}
	defer func() { _ = dbB.Close() }()

	var privA sql.NullString
	if err := dbA.QueryRow(context.Background(), "SELECT @@secure_file_priv").Scan(&privA); err != nil {
		t.Fatalf("dbA @@secure_file_priv: %v", err)
	}
	wantA := filepath.Clean(dirA) + string(filepath.Separator)
	if !privA.Valid || privA.String != wantA {
		t.Fatalf("dbA @@secure_file_priv = %+v, want %q", privA, wantA)
	}

	var privB sql.NullString
	if err := dbB.QueryRow(context.Background(), "SELECT @@secure_file_priv").Scan(&privB); err != nil {
		t.Fatalf("dbB @@secure_file_priv: %v", err)
	}
	if privB.Valid {
		t.Fatalf("dbB @@secure_file_priv leaked %q, want NULL", privB.String)
	}
}
