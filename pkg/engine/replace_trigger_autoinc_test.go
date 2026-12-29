package engine

import (
	"context"
	"testing"
)

// A REPLACE whose holder's BEFORE DELETE trigger refuses the delete has
// used up its AUTO_INCREMENT value as InnoDB's insert attempt does: a
// generated value is taken and an explicit one raises the counter.
func TestReplaceRefusedDeleteUsesAutoIncrement(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct{ q, want string }{
		{"REPLACE INTO ta (id, a) VALUES (10, 1)", "1,1 2,2 11,99"},
		{"REPLACE INTO ta (a) VALUES (1)", "1,1 2,2 4,99"},
		{"REPLACE INTO ta (a) VALUES (7), (1)", "1,1 2,2 5,99"},
		{"REPLACE INTO ta (id, a) VALUES (1, 9)", "1,1 2,2 3,99"},
	} {
		db, err := Open(":memory:", nil)
		if err != nil {
			t.Fatal(err)
		}
		execAll(t, db, ctx,
			"CREATE TABLE ta (id INT PRIMARY KEY AUTO_INCREMENT, a INT, UNIQUE KEY ua (a))",
			"INSERT INTO ta (a) VALUES (1), (2)",
			"CREATE TRIGGER tbd BEFORE DELETE ON ta FOR EACH ROW BEGIN IF OLD.a = 1 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'no'; END IF; END")
		if _, err := db.Exec(ctx, c.q); err == nil {
			t.Errorf("%s: no error", c.q)
		}
		execAll(t, db, ctx, "INSERT INTO ta (a) VALUES (99)")
		if got := queryRowsText(t, db, ctx, "SELECT id, a FROM ta ORDER BY id"); got != c.want {
			t.Errorf("%s: got %s, want %s", c.q, got, c.want)
		}
		_ = db.Close()
	}
}
