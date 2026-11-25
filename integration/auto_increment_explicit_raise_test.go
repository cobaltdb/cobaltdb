package integration

import "testing"

// An explicit AUTO_INCREMENT value raises the counter only when its row is
// stored, as in InnoDB: a row turned into ON DUPLICATE KEY UPDATE, skipped
// by INSERT IGNORE, or refused by a CHECK, a foreign key or another UNIQUE
// key leaves the counter alone (the next generated id was past the
// refused value).
func TestExplicitAutoIncrementRaisedOnlyByStoredRows(t *testing.T) {
	for _, txn := range []bool{false, true} {
		db, ctx := p2db(t)
		mustExec(t, db, ctx, "CREATE TABLE ap (id INT PRIMARY KEY)")
		mustExec(t, db, ctx, "CREATE TABLE ai (id INT PRIMARY KEY AUTO_INCREMENT, a INT UNIQUE, p INT, CHECK (a < 100), FOREIGN KEY (p) REFERENCES ap (id))")
		mustExec(t, db, ctx, "INSERT INTO ai (id, a) VALUES (2, 1)")
		if txn {
			mustExec(t, db, ctx, "BEGIN")
		}
		mustExec(t, db, ctx, "INSERT INTO ai (id, a) VALUES (5, 1) ON DUPLICATE KEY UPDATE a = a")
		mustExec(t, db, ctx, "INSERT INTO ai (a) VALUES (2)")
		mustExec(t, db, ctx, "INSERT IGNORE INTO ai (id, a) VALUES (9, 2)")
		mustExec(t, db, ctx, "INSERT INTO ai (a) VALUES (3)")
		for _, bad := range []string{
			"INSERT INTO ai (id, a) VALUES (7, 500)",
			"INSERT INTO ai (id, a, p) VALUES (20, 4, 99)",
			"INSERT INTO ai (id, a) VALUES (21, 1)",
		} {
			if _, err := db.Exec(ctx, bad); err == nil {
				t.Fatalf("%s was accepted", bad)
			}
		}
		mustExec(t, db, ctx, "INSERT INTO ai (a) VALUES (6)")
		// A stored row keeps its raise, the failing row of the statement not.
		if _, err := db.Exec(ctx, "INSERT INTO ai (id, a) VALUES (30, 7), (31, 500)"); err == nil {
			t.Fatal("multi-row insert with a CHECK failure was accepted")
		}
		mustExec(t, db, ctx, "INSERT INTO ai (a) VALUES (8)")
		if txn {
			mustExec(t, db, ctx, "COMMIT")
		}
		if got := rowsToStr(t, db, ctx, "SELECT id, a FROM ai ORDER BY id"); got != "2|1;3|2;4|3;5|6;31|8" {
			t.Errorf("txn=%v: rows = %q", txn, got)
		}
	}
}
