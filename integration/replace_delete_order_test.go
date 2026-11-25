package integration

import "testing"

// REPLACE deletes the rows its new row conflicts with key by key, PRIMARY
// first and then the unique keys in MySQL's key order, as MySQL meets the
// conflicts; DELETE triggers fire in that order. One DELETE of all of them
// fired them in row order. (In a transaction: the direct path of an
// autocommit REPLACE on a database without a WAL fires no DELETE trigger.)
func TestReplaceDeletesInKeyOrder(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE rl (n INT AUTO_INCREMENT PRIMARY KEY, x INT)")
	mustExec(t, db, ctx, "CREATE TABLE ro (id INT PRIMARY KEY, a INT, b INT, UNIQUE KEY ub (b), UNIQUE KEY ua (a))")
	mustExec(t, db, ctx, "CREATE TRIGGER ro_ad AFTER DELETE ON ro FOR EACH ROW INSERT INTO rl (x) VALUES (OLD.id)")
	mustExec(t, db, ctx, "INSERT INTO ro VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)")
	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "REPLACE INTO ro VALUES (3, 10, 200)")
	mustExec(t, db, ctx, "COMMIT")
	if got := rowsToStr(t, db, ctx, "SELECT x FROM rl ORDER BY n"); got != "3;2;1" {
		t.Errorf("deleted %q, want 3;2;1", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT * FROM ro"); got != "3|10|200" {
		t.Errorf("rows %q", got)
	}
}
