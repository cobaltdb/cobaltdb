package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpsertAfterBeforeInsertTrigger pins MySQL 8.4's INSERT ... ON
// DUPLICATE KEY UPDATE on a table whose BEFORE INSERT trigger changes a
// UNIQUE column: the row updated is the one the triggered row conflicts
// with, and VALUES(c) and the row alias read the triggered row (the
// statement failed with 1062).
func TestUpsertAfterBeforeInsertTrigger(t *testing.T) {
	for _, c := range []struct{ disk, session bool }{{false, false}, {true, false}, {true, true}} {
		path := ":memory:"
		if c.disk {
			path = filepath.Join(t.TempDir(), "u.db")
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
			"CREATE TABLE tg (id INT PRIMARY KEY AUTO_INCREMENT, a INT, b VARCHAR(20), c INT NOT NULL DEFAULT 0, UNIQUE KEY ua (a))",
			"CREATE TRIGGER tbi BEFORE INSERT ON tg FOR EACH ROW SET NEW.a = IFNULL(NEW.a, 0) + 1, NEW.b = CONCAT(NEW.b, '!')",
			"INSERT INTO tg (id, a, b) VALUES (3, 20, 'od')",
			"INSERT INTO tg (id, a, b) VALUES (1, 20, 'x') ON DUPLICATE KEY UPDATE b = CONCAT('dup:', VALUES(b), ':', VALUES(a)), c = c + 1",
		} {
			mustExec(t, db, ctx, q)
		}
		if got, want := rowsToStr(t, db, ctx, "SELECT * FROM tg ORDER BY id"), "3|21|dup:x!:21|1"; got != want {
			t.Errorf("disk=%v session=%v: tg = %s, want %s", c.disk, c.session, got, want)
		}
		mustExec(t, db, ctx, "INSERT INTO tg (id, a, b) VALUES (1, 20, 'y') AS n ON DUPLICATE KEY UPDATE b = CONCAT('al:', n.b, ':', n.a, ':', n.id)")
		mustExec(t, db, ctx, "INSERT INTO tg (a, b) VALUES (5, 'p'), (20, 'q'), (5, 'r') ON DUPLICATE KEY UPDATE c = c + 10")
		if got, want := rowsToStr(t, db, ctx, "SELECT * FROM tg ORDER BY id"), "3|21|al:y!:21:1|11;4|6|p!|10"; got != want {
			t.Errorf("disk=%v session=%v: tg = %s, want %s", c.disk, c.session, got, want)
		}
		_ = db.Close()
	}
}
