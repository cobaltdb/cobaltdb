package integration

import (
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A row a BEFORE INSERT trigger refuses (SIGNAL) was never written, so
// InnoDB has not used its AUTO_INCREMENT value: the next row takes it, as
// in MySQL 8.4 (the value was lost).
func TestBeforeInsertTriggerFailureKeepsAutoIncrement(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "tg.db")} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			ctx := t.Context()
			mustExec(t, db, ctx, "CREATE TABLE tg (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
			mustExec(t, db, ctx, `CREATE TRIGGER tg_bi BEFORE INSERT ON tg FOR EACH ROW BEGIN
				IF NEW.v < 0 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'negative'; END IF;
			END`)
			mustExec(t, db, ctx, "INSERT INTO tg (v) VALUES (1), (2)")
			if _, err := db.Exec(ctx, "INSERT INTO tg (v) VALUES (-1)"); err == nil {
				t.Fatal("the trigger did not refuse the row")
			}
			mustExec(t, db, ctx, "INSERT INTO tg (v) VALUES (5)")
			if got := rowsToStr(t, db, ctx, "SELECT id FROM tg WHERE v = 5"); got != "3" {
				t.Errorf("id after a refused row = %s, want 3", got)
			}
		})
	}
}
