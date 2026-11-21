package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpsertGeneratedKeyAndRowAlias pins MySQL 8.4's ON DUPLICATE KEY
// UPDATE and INSERT IGNORE details: a UNIQUE key over a generated column
// finds the conflicting row (it failed with 1062); VALUES(c) of a column
// the INSERT leaves out is its default; new.c of such a column is 1054
// before any row is written; a row INSERT IGNORE skips gives its
// AUTO_INCREMENT value to the statement's next row; and FULL names a
// column.
func TestUpsertGeneratedKeyAndRowAlias(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "u.db")} {
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE ai (id INT AUTO_INCREMENT PRIMARY KEY, u VARCHAR(5), c INT DEFAULT 7, full VARCHAR(6) AS (CONCAT(u, 'x')) STORED, UNIQUE KEY (full))")
		mustExec(t, db, ctx, "INSERT INTO ai (u) VALUES ('a')")
		mustExec(t, db, ctx, "INSERT INTO ai (u) VALUES ('a') ON DUPLICATE KEY UPDATE c = VALUES(c) + 1")
		if got := rowsToStr(t, db, ctx, "SELECT id, full, c FROM ai"); got != "1|ax|8" {
			t.Errorf("%s: after ODKU on the generated key: %s, want 1|ax|8", path, got)
		}
		if _, err := db.Exec(ctx, "INSERT INTO ai (u) VALUES ('d') AS n ON DUPLICATE KEY UPDATE c = n.c"); err == nil || err.Error() != "Unknown column 'n.c' in 'field list'" {
			t.Errorf("%s: new.c of an omitted column: %v", path, err)
		}
		if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM ai"); got != "1" {
			t.Errorf("%s: the failing statement wrote rows: %s", path, got)
		}
		mustExec(t, db, ctx, "INSERT IGNORE INTO ai (u) VALUES ('a'), ('c')")
		if got := rowsToStr(t, db, ctx, "SELECT id, full FROM ai ORDER BY id"); got != "1|ax;3|cx" {
			t.Errorf("%s: INSERT IGNORE ids: %s, want 1|ax;3|cx", path, got)
		}
		// MySQL 8.4's ids: a skipped row's id goes to the next row of the
		// statement, and the statement uses up one id per row.
		mustExec(t, db, ctx, "CREATE TABLE ai2 (id INT PRIMARY KEY AUTO_INCREMENT, code VARCHAR(8) UNIQUE)")
		mustExec(t, db, ctx, "INSERT INTO ai2 (code) VALUES ('a')")
		mustExec(t, db, ctx, "INSERT IGNORE INTO ai2 (code) VALUES ('a')")
		mustExec(t, db, ctx, "INSERT IGNORE INTO ai2 (code) VALUES ('a'), ('b')")
		mustExec(t, db, ctx, "INSERT IGNORE INTO ai2 (code) VALUES ('c'), ('a'), ('d')")
		if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(id, code ORDER BY id) FROM ai2"); got != "1a,3b,5c,6d" {
			t.Errorf("%s: INSERT IGNORE id sequence %s, want 1a,3b,5c,6d", path, got)
		}
		_ = db.Close()
	}
}
