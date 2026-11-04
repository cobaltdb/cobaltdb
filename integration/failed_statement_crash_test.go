package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A statement that fails inside a transaction drops its buffered writes,
// but the transaction manager kept its own copies, which COMMIT writes to
// the WAL: after a crash, recovery replayed the rows of the failed
// statement. Here an UPDATE of two rows fails in its AFTER trigger on the
// second row, the transaction commits another row, and the database
// crashes before a checkpoint; the UPDATE must not reappear.
func TestFailedStatementIsNotReplayedAfterCrash(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "failed_stmt.db")
	db, err := engine.Open(path, engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE f (id INT PRIMARY KEY, v INT)",
		"INSERT INTO f VALUES (1, 0), (2, 0)",
		"CREATE TRIGGER f_guard AFTER UPDATE ON f FOR EACH ROW BEGIN IF NEW.id = 2 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'refused'; END IF; END",
	} {
		mustExec(t, db, ctx, q)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE f SET v = 10"); err == nil {
		t.Fatal("the UPDATE passed its failing trigger")
	}
	if _, err := tx.Exec(ctx, "INSERT INTO f VALUES (3, 3)"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	r, err := engine.Open(copyForCrash(t, path), engine.DefaultOptions())
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer r.Close()
	got, err := idxDiffRows(r, ctx, "SELECT id, v FROM f ORDER BY id", nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "1 0;2 0;3 3"; got != want {
		t.Fatalf("rows after crash: %s, want %s (the failed UPDATE was replayed)", got, want)
	}
}
