package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// A RepeatableRead Tx takes its read view at its first read, as InnoDB
// does: a commit made between BeginWith and that read is seen, later ones
// are not. Its own writes stay visible.
func TestRepeatableReadTxViewAtFirstRead(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "rv.cdb"), EmbeddedOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{"CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)", "INSERT INTO t VALUES (1, 10), (2, 20)"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	other := func(q string) {
		t.Helper()
		done := make(chan error)
		go func() { _, err := db.Exec(ctx, q); done <- err }()
		if err := <-done; err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	opts := txn.DefaultOptions()
	opts.Isolation = txn.RepeatableRead
	tx, err := db.BeginWith(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	read := func(id int) int64 {
		t.Helper()
		var v int64
		if err := tx.QueryRow(ctx, "SELECT v FROM t WHERE id = ?", id).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	other("UPDATE t SET v = 11 WHERE id = 1") // before the first read: seen
	if v := read(1); v != 11 {
		t.Fatalf("first read = %d, want 11", v)
	}
	other("UPDATE t SET v = 12 WHERE id = 1") // after it: not seen
	other("UPDATE t SET v = 21 WHERE id = 2")
	if v := read(1); v != 11 {
		t.Fatalf("second read = %d, want 11", v)
	}
	if v := read(2); v != 20 {
		t.Fatalf("other row = %d, want 20", v)
	}
	if _, err := tx.Exec(ctx, "UPDATE t SET v = v + 100 WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	if v := read(2); v != 121 { // own update over the current row
		t.Fatalf("own update = %d, want 121", v)
	}
	other("CREATE TABLE later (id INTEGER PRIMARY KEY)")
	if _, err := tx.Query(ctx, "SELECT COUNT(*) FROM later"); !errors.Is(err, catalog.ErrTableDefinitionChanged) {
		t.Fatalf("read of a table created after the read view: %v, want 1412", err)
	}
}
