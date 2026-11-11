package engine

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRowsLargerThan64KiBSurviveCrashRecovery pins P8: the WAL record length
// was a uint16, so INSERT/UPDATE of a row past ~64 KiB failed on every disk
// database. Such rows must now commit and come back from WAL replay after a
// crash (files copied while the database is still open).
func TestRowsLargerThan64KiBSurviveCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "big.db")
	ctx := context.Background()
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, "CREATE TABLE docs (id INTEGER PRIMARY KEY, body LONGTEXT)")
	big := strings.Repeat("lorem ipsum ", 100_000) // ~1.2 MB
	if _, err := db.Exec(ctx, "INSERT INTO docs VALUES (1, ?)", big); err != nil {
		t.Fatalf("insert of a %d-byte row: %v", len(big), err)
	}
	if _, err := db.Exec(ctx, "UPDATE docs SET body = ? WHERE id = 1", big+"!"); err != nil {
		t.Fatalf("update of a %d-byte row: %v", len(big)+1, err)
	}

	crash := filepath.Join(dir, "crash")
	if err := os.Mkdir(crash, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", ".wal", "-journal"} {
		b, err := os.ReadFile(path + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(crash, "big.db"+suffix), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	for _, p := range []string{path, filepath.Join(crash, "big.db")} {
		r, err := Open(p, nil)
		if err != nil {
			t.Fatalf("reopen %s: %v", p, err)
		}
		var n int
		if err := r.QueryRow(ctx, "SELECT LENGTH(body) FROM docs WHERE id = 1").Scan(&n); err != nil {
			t.Fatalf("%s: read back: %v", p, err)
		}
		_ = r.Close()
		if n != len(big)+1 {
			t.Fatalf("%s: body length %d, want %d", p, n, len(big)+1)
		}
	}
}
