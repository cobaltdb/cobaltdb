package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL's multi-table UPDATE (SET a.x = ..., b.y = ...) failed with
// "column not found" for the second table, and DELETE a, b FROM a JOIN b
// was a parse error. Expected results are MySQL 8.4's.
func TestMultiTableUpdateAndDelete(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "m.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	setup := func() {
		for _, sql := range []string{
			"DROP TABLE IF EXISTS m2", "DROP TABLE IF EXISTS m1",
			"CREATE TABLE m1 (id INT PRIMARY KEY, g VARCHAR(3), v INT)",
			"CREATE TABLE m2 (id INT PRIMARY KEY, g VARCHAR(3), total INT)",
			"INSERT INTO m1 VALUES (1,'a',10),(2,'a',20),(3,'b',5)",
			"INSERT INTO m2 VALUES (1,'a',30),(2,'b',5),(3,'c',NULL)",
		} {
			mustExec(t, db, ctx, sql)
		}
	}
	setup()
	r, err := db.Exec(ctx, "UPDATE m1 a JOIN m2 b ON b.g = a.g SET a.v = b.total, b.total = 0 WHERE a.id = 2")
	if err != nil {
		t.Fatal(err)
	}
	if r.RowsAffected != 2 {
		t.Errorf("multi-table UPDATE affected %d rows, want 2", r.RowsAffected)
	}
	if got := rowsToStr(t, db, ctx, "SELECT a.id, a.v, b.total FROM m1 a JOIN m2 b ON b.g = a.g ORDER BY a.id"); got != "1|10|0;2|30|0;3|5|5" {
		t.Errorf("after multi-table UPDATE: %q", got)
	}
	if _, err := db.Exec(ctx, "UPDATE m1 a JOIN m2 b ON b.g = a.g SET nope.v = 1"); err == nil {
		t.Error("SET on an unknown table was accepted")
	}

	r, err = db.Exec(ctx, "DELETE a, b FROM m1 a JOIN m2 b ON b.g = a.g WHERE a.id = 3")
	if err != nil {
		t.Fatal(err)
	}
	if r.RowsAffected != 2 {
		t.Errorf("multi-table DELETE affected %d rows, want 2", r.RowsAffected)
	}
	if got := rowsToStr(t, db, ctx, "SELECT (SELECT COUNT(*) FROM m1), (SELECT COUNT(*) FROM m2)"); got != "2|2" {
		t.Errorf("after multi-table DELETE: %q", got)
	}

	// Both statements roll back as a whole.
	setup()
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE m1 a JOIN m2 b ON b.g = a.g SET a.v = 0, b.total = 0"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE m1, m2 FROM m1 JOIN m2 ON m2.g = m1.g"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT SUM(v), (SELECT SUM(total) FROM m2), (SELECT COUNT(*) FROM m2) FROM m1"); got != "35|35|3" {
		t.Errorf("after ROLLBACK: %q, want 35|35|3", got)
	}
}
