package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestKeylessTableInsertID pins that an INSERT into a table without a
// primary key or AUTO_INCREMENT column reports no insert id and leaves
// LAST_INSERT_ID() alone, as in MySQL. The hidden row number keying such
// rows was reported, so an insert into a log table after an insert into
// an AUTO_INCREMENT table made LAST_INSERT_ID() return the log row's
// number.
func TestKeylessTableInsertID(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "k.db")} {
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := engine.WithSession(context.Background(), engine.NewSession())
		mustExec(t, db, ctx, "CREATE TABLE k (v INT)")
		mustExec(t, db, ctx, "CREATE TABLE a (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
		for _, q := range []string{"INSERT INTO k VALUES (5)", "INSERT INTO k VALUES (6), (7)", "REPLACE INTO k VALUES (8)"} {
			res, err := db.Exec(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			if res.LastInsertID != 0 || res.OKInsertID() != 0 {
				t.Errorf("%s %s: insert id %d / %d, want 0", path, q, res.LastInsertID, res.OKInsertID())
			}
		}
		mustExec(t, db, ctx, "INSERT INTO a (v) VALUES (1)")
		mustExec(t, db, ctx, "INSERT INTO k VALUES (9)")
		if got := rowsToStr(t, db, ctx, "SELECT LAST_INSERT_ID()"); got != "1" {
			t.Errorf("%s: LAST_INSERT_ID() = %s, want 1", path, got)
		}
		if got := rowsToStr(t, db, ctx, "SELECT COUNT(*), SUM(v) FROM k"); got != "5|35" {
			t.Errorf("%s: rows = %s", path, got)
		}
		_ = db.Close()
	}
}
