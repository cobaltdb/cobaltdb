package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A BEFORE UPDATE trigger could not repair a row: the row's CHECK and NOT
// NULL constraints were checked before the trigger ran, so
// SET NEW.qty = GREATEST(NEW.qty, 0) never got the chance and the UPDATE
// failed. INSERT IGNORE failed on a CHECK or FOREIGN KEY violation instead
// of skipping the row. Expected results are MySQL 8.4's.
func TestBeforeTriggerRunsBeforeChecksAndInsertIgnoreSkips(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "tc.db")} {
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE tc (id INT PRIMARY KEY, code VARCHAR(10) UNIQUE, qty INT NOT NULL DEFAULT 0 CHECK (qty >= 0), price DECIMAL(8,2))")
		mustExec(t, db, ctx, "CREATE TABLE tcc (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES tc(id))")
		mustExec(t, db, ctx, "CREATE TRIGGER tc_bu BEFORE UPDATE ON tc FOR EACH ROW SET NEW.qty = GREATEST(NEW.qty, 0)")
		mustExec(t, db, ctx, "INSERT INTO tc VALUES (1, 'a', 2, 1.5), (2, 'b', 3, 2)")

		mustExec(t, db, ctx, "UPDATE tc SET qty = -5 WHERE id = 1")
		mustExec(t, db, ctx, "BEGIN")
		mustExec(t, db, ctx, "UPDATE tc SET qty = qty - 10 WHERE id = 2")
		mustExec(t, db, ctx, "COMMIT")
		if got := rowsToStr(t, db, ctx, "SELECT id, qty FROM tc ORDER BY id"); got != "1|0;2|0" {
			t.Errorf("%s: after the repairing trigger: %q, want 1|0;2|0", path, got)
		}
		// The trigger cannot repair NULL (GREATEST(NULL, 0) is NULL).
		if _, err := db.Exec(ctx, "UPDATE tc SET qty = NULL WHERE id = 2"); err == nil || !strings.Contains(err.Error(), "NOT NULL") {
			t.Errorf("%s: NULL qty: %v, want a NOT NULL error", path, err)
		}

		mustExec(t, db, ctx, "INSERT IGNORE INTO tc VALUES (1, 'zz', 1, 1), (8, 'h', -3, 1), (9, 'i', 4, 1)")
		if got := rowsToStr(t, db, ctx, "SELECT id, code, qty FROM tc ORDER BY id"); got != "1|a|0;2|b|0;9|i|4" {
			t.Errorf("%s: INSERT IGNORE with a CHECK violation: %q", path, got)
		}
		r, err := db.Exec(ctx, "INSERT IGNORE INTO tcc VALUES (1, 1), (2, 99), (3, 2)")
		if err != nil {
			t.Fatal(err)
		}
		if r.RowsAffected != 2 {
			t.Errorf("%s: INSERT IGNORE affected %d rows, want 2", path, r.RowsAffected)
		}
		if got := rowsToStr(t, db, ctx, "SELECT id, pid FROM tcc ORDER BY id"); got != "1|1;3|2" {
			t.Errorf("%s: INSERT IGNORE with a FOREIGN KEY violation: %q", path, got)
		}
		// Without IGNORE they still fail.
		if _, err := db.Exec(ctx, "INSERT INTO tc VALUES (10, 'j', -1, 1)"); err == nil {
			t.Errorf("%s: CHECK violation without IGNORE succeeded", path)
		}
		_ = db.Close()
	}
}
