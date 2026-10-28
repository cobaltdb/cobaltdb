package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestPrimaryKeyUpdateKeepsSecondaryIndexes: an UPDATE that changes the
// primary key inside a transaction (and every autocommit UPDATE on a disk
// database, which runs as an implicit transaction) wrote the row's new
// secondary-index entries pointing at the OLD key, which the rekey
// tombstones. After COMMIT the row was missing from every index, so index
// lookups — and UPDATE/DELETE ... WHERE on an indexed column — silently
// skipped it.
func TestPrimaryKeyUpdateKeepsSecondaryIndexes(t *testing.T) {
	ctx := context.Background()
	db, err := engine.Open(filepath.Join(t.TempDir(), "rekey.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE t (id INT PRIMARY KEY, a INT, u TEXT UNIQUE)`)
	mustExec(t, db, ctx, `CREATE INDEX ia ON t (a)`)
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1, 3, 'x'), (2, 4, 'y')`)

	mustExec(t, db, ctx, `UPDATE t SET id = id + 500 WHERE id = 1`) // autocommit
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE t SET id = 7, a = 9 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct{ sql, want string }{
		{`SELECT id FROM t WHERE a = 3`, "501"},
		{`SELECT id FROM t WHERE a = 9`, "7"},
		{`SELECT id FROM t WHERE a = 4`, ""},
		{`SELECT id FROM t WHERE u = 'x'`, "501"},
		{`SELECT id FROM t WHERE u = 'y'`, "7"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	// A write through the index reaches the rekeyed row.
	mustExec(t, db, ctx, `DELETE FROM t WHERE a = 3`)
	if got := rowsToStr(t, db, ctx, `SELECT COUNT(*) FROM t`); got != "1" {
		t.Errorf("rows after DELETE ... WHERE a = 3: %s, want 1", got)
	}
}
