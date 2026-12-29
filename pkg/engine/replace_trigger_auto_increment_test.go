package engine

import "testing"

// A REPLACE with an explicit AUTO_INCREMENT key that meets its conflict
// keeps the counter raise when deleting the conflicting row fails, also
// on a table with BEFORE INSERT triggers (whose conflicts are found after
// them): MySQL 8.4 then gives the next row 11, not 3.
func TestReplaceFailingDeleteKeepsAutoIncrementRaise(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ra (id INT PRIMARY KEY AUTO_INCREMENT, a INT, UNIQUE KEY ua (a))",
		"CREATE TRIGGER rabd BEFORE DELETE ON ra FOR EACH ROW BEGIN IF OLD.a = 2 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'no'; END IF; END",
		"CREATE TRIGGER rabi BEFORE INSERT ON ra FOR EACH ROW SET NEW.a = NEW.a",
		"INSERT INTO ra (a) VALUES (1), (2)")
	if _, err := db.Exec(ctx, "REPLACE INTO ra (id, a) VALUES (10, 2)"); err == nil {
		t.Fatal("REPLACE deleting a = 2 succeeded")
	}
	execAll(t, db, ctx, "INSERT INTO ra (a) VALUES (3)")
	if got, want := queryRowsText(t, db, ctx, "SELECT id, a FROM ra ORDER BY id"), "1,1 2,2 11,3"; got != want {
		t.Errorf("rows %q, want %q", got, want)
	}
}
