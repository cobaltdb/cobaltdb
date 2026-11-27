package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestReplaceConflictsAfterBeforeInsertTrigger pins MySQL 8.4's REPLACE
// on a table whose BEFORE INSERT trigger changes a UNIQUE column: the rows
// replaced are those the row conflicts with after the trigger (they were
// computed from the written values, so the REPLACE failed with 1062).
func TestReplaceConflictsAfterBeforeInsertTrigger(t *testing.T) {
	for _, c := range []struct{ disk, inTxn, session bool }{{false, false, false}, {false, true, false}, {true, false, false}, {true, true, false}, {true, false, true}, {true, true, true}} {
		inTxn := c.inTxn
		path := ":memory:"
		if c.disk {
			path = filepath.Join(t.TempDir(), "r.db") // autocommit runs as an implicit transaction
		}
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if c.session {
			sess := engine.NewSession()
			sess.SetSequentialUpdateSet(true) // as the MySQL protocol's sessions
			ctx = engine.WithSession(ctx, sess)
		}
		for _, q := range []string{
			"CREATE TABLE tg (id INT PRIMARY KEY AUTO_INCREMENT, a INT, b VARCHAR(10), UNIQUE KEY ua (a))",
			"CREATE TABLE lg (n INT PRIMARY KEY AUTO_INCREMENT, x VARCHAR(40))",
			"CREATE TRIGGER tbi BEFORE INSERT ON tg FOR EACH ROW SET NEW.a = IFNULL(NEW.a, 0) + 1",
			"CREATE TRIGGER tbd BEFORE DELETE ON tg FOR EACH ROW INSERT INTO lg (x) VALUES (CONCAT('bd ', OLD.id, ':', OLD.b))",
			"INSERT INTO tg (a, b) VALUES (2, 'p'), (1, 'q')",
		} {
			mustExec(t, db, ctx, q)
		}
		if inTxn {
			mustExec(t, db, ctx, "BEGIN")
		}
		mustExec(t, db, ctx, "REPLACE INTO tg (id, a, b) VALUES (1, 1, 'rp')")
		if got, want := rowsToStr(t, db, ctx, "SELECT * FROM tg ORDER BY id"), "1|2|rp"; got != want {
			t.Errorf("disk=%v txn=%v session=%v: tg = %s, want %s", c.disk, inTxn, c.session, got, want)
		}
		mustExec(t, db, ctx, "REPLACE INTO tg (id, a, b) VALUES (7, 1, 'r2')")
		if inTxn {
			mustExec(t, db, ctx, "COMMIT")
		}
		if got, want := rowsToStr(t, db, ctx, "SELECT * FROM tg ORDER BY id"), "7|2|r2"; got != want {
			t.Errorf("disk=%v txn=%v session=%v: tg = %s, want %s", c.disk, inTxn, c.session, got, want)
		}
		if got, want := rowsToStr(t, db, ctx, "SELECT * FROM lg ORDER BY n"), "1|bd 1:p;2|bd 2:q;3|bd 1:rp"; got != want {
			t.Errorf("disk=%v txn=%v session=%v: lg = %s, want %s", c.disk, inTxn, c.session, got, want)
		}
		_ = db.Close()
	}
}
