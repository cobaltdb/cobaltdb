package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TRUNCATE did not restart AUTO_INCREMENT, and ON DUPLICATE KEY UPDATE
// reported 1 affected row for a row it updated (MySQL reports 2, which
// clients use to tell an update from an insert). Expected values are
// MySQL 8.4's.
func TestTruncateAndUpsertCounts(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "k.db")} {
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE k (id INT AUTO_INCREMENT PRIMARY KEY, code VARCHAR(5) UNIQUE, qty INT)")
		mustExec(t, db, ctx, "INSERT INTO k (code, qty) VALUES ('a', 1), ('b', 2)")

		r, err := db.Exec(ctx, "INSERT INTO k (code, qty) VALUES ('a', 5), ('d', 4) ON DUPLICATE KEY UPDATE qty = qty + VALUES(qty)")
		if err != nil {
			t.Fatal(err)
		}
		if r.RowsAffected != 3 {
			t.Errorf("%s: ON DUPLICATE KEY UPDATE affected %d rows, want 3 (2 for the update, 1 for the insert)", path, r.RowsAffected)
		}
		r, err = db.Exec(ctx, "INSERT INTO k (code, qty) VALUES ('b', 5) ON CONFLICT (code) DO UPDATE SET qty = 0")
		if err != nil {
			t.Fatal(err)
		}
		if r.RowsAffected != 1 {
			t.Errorf("%s: ON CONFLICT DO UPDATE affected %d rows, want 1 (PostgreSQL's count)", path, r.RowsAffected)
		}

		mustExec(t, db, ctx, "TRUNCATE TABLE k")
		mustExec(t, db, ctx, "INSERT INTO k (code) VALUES ('z')")
		if got := rowsToStr(t, db, ctx, "SELECT id, code FROM k"); got != "1|z" {
			t.Errorf("%s: after TRUNCATE: %q, want 1|z", path, got)
		}
		mustExec(t, db, ctx, "CREATE TABLE nk (c VARCHAR(5))")
		mustExec(t, db, ctx, "INSERT INTO nk VALUES ('a'), ('b')")
		mustExec(t, db, ctx, "TRUNCATE nk")
		mustExec(t, db, ctx, "INSERT INTO nk VALUES ('c')")
		if got := rowsToStr(t, db, ctx, "SELECT c FROM nk"); got != "c" {
			t.Errorf("%s: keyless table after TRUNCATE: %q, want c", path, got)
		}
		_ = db.Close()
	}
}
