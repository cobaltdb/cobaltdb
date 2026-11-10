package engine

import (
	"context"
	"path/filepath"
	"testing"
)

// Stored expressions are parsed again on open. NOT was written without
// parentheses, so DEFAULT ((NOT (b > 1)) * 1) came back as NOT ((b > 1)
// * 1) after a restart and new rows got another default; a minus of a
// negative number was written `--3`, which reads as a comment.
func TestStoredUnaryOperatorsKeepPrecedence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "unary.db")
	ctx := context.Background()
	db, err := Open(path, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE t (id INT PRIMARY KEY, h INT DEFAULT ((NOT ('' > 1)) * 2), m INT DEFAULT (-(-3)), CHECK ((NOT (id > 100)) * 1 = 1))"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = Open(path, DefaultOptions()); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "INSERT INTO t (id) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO t (id) VALUES (200)"); err == nil {
		t.Error("CHECK with NOT not enforced after reopen")
	}
	var h, m int
	if err := db.QueryRow(ctx, "SELECT h, m FROM t WHERE id = 1").Scan(&h, &m); err != nil {
		t.Fatal(err)
	}
	if h != 2 || m != 3 {
		t.Errorf("defaults after reopen: h=%d m=%d, want 2 3", h, m)
	}
}
