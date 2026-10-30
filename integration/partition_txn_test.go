package integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A DELETE on a partitioned table inside a transaction writes the
// partition trees directly (partitioned deletes are not buffered); its
// undo record named the table, whose main tree partitioned tables do not
// use, so ROLLBACK put the rows back where no scan finds them: a rolled
// back DELETE lost them. A committed one must also survive a crash.
func TestPartitionedDeleteRollbackAndRecovery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pt.db")
	db, err := engine.Open(path, &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE pt (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100))",
		"INSERT INTO pt VALUES (1, 0), (50, 0), (60, 0)",
		"BEGIN", "DELETE FROM pt WHERE id = 50", "ROLLBACK",
		"BEGIN", "DELETE FROM pt WHERE v = 0", "ROLLBACK",
	} {
		mustExec(t, db, ctx, s)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM pt ORDER BY id"); got != "1;50;60" {
		t.Fatalf("after rolled-back DELETEs: %s", got)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"BEGIN", "DELETE FROM pt WHERE id = 60", "COMMIT", "DELETE FROM pt WHERE id = 1"} {
		mustExec(t, db, ctx, s)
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
		if err := os.WriteFile(filepath.Join(crash, "pt.db"+suffix), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	reopened, err := engine.Open(filepath.Join(crash, "pt.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if got := rowsToStr(t, reopened, ctx, "SELECT id FROM pt ORDER BY id"); got != "50" {
		t.Errorf("after a crash: %s, want 50", got)
	}
}

// copyForCrash copies a database's files as an unclean shutdown leaves
// them and returns the copy's path.
func copyForCrash(t *testing.T, path string) string {
	t.Helper()
	crash := filepath.Join(t.TempDir(), "crash")
	if err := os.Mkdir(crash, 0o700); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(crash, filepath.Base(path))
	for _, suffix := range []string{"", ".wal", "-journal", ".salt"} {
		b, err := os.ReadFile(path + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst+suffix, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

// Foreign-key actions write the child rows directly. Their WAL records
// carried the catalog's transaction ID, which in an autocommit statement
// is not the ID the transaction manager commits, so recovery dropped
// them: after a crash the cascaded rows were back while their parent was
// gone.
func TestForeignKeyActionsSurviveCrash(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fk.db")
	db, err := engine.Open(path, &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY)",
		"CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p(id) ON DELETE CASCADE ON UPDATE CASCADE)",
		"INSERT INTO p VALUES (1), (2), (3)",
		"INSERT INTO c VALUES (10, 1), (20, 2), (30, 3)",
	} {
		mustExec(t, db, ctx, s)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, "DELETE FROM p WHERE id = 1")
	mustExec(t, db, ctx, "UPDATE p SET id = 22 WHERE id = 2")
	reopened, err := engine.Open(copyForCrash(t, path), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	if got := rowsToStr(t, reopened, ctx, "SELECT id, pid FROM c ORDER BY id"); got != "20|22;30|3" {
		t.Errorf("children after a crash: %s, want 20|22;30|3", got)
	}
}
