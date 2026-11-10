package integration

import "testing"

// UPDATE/DELETE ... ORDER BY ... LIMIT on a table without a primary key
// failed ("requires a primary key"); the picked rows are matched by their
// values now, at most as many rows of each value as were picked. And a
// multi-table UPDATE's unqualified SET column belongs to the joined table
// that has it. Shapes from MySQL's mysql-test/t/update.
func TestKeylessLimitedDMLAndMultiTableSet(t *testing.T) {
	for _, txn := range []bool{false, true} {
		db, ctx := p2db(t)
		mustExec(t, db, ctx, "CREATE TABLE t1 (a INT NOT NULL, b INT NOT NULL)")
		mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1,1),(1,2),(1,3),(2,4),(2,5),(3,7)")
		mustExec(t, db, ctx, "CREATE TABLE d (a INT, b INT)")
		mustExec(t, db, ctx, "INSERT INTO d VALUES (0,0),(0,0),(0,0),(0,0),(1,1)")
		if txn {
			mustExec(t, db, ctx, "BEGIN")
		}
		mustExec(t, db, ctx, "UPDATE t1 SET b = 99 WHERE a = 1 ORDER BY b ASC LIMIT 1")
		mustExec(t, db, ctx, "DELETE FROM t1 ORDER BY a DESC, b DESC LIMIT 1")
		mustExec(t, db, ctx, "UPDATE d SET a = a + 10 ORDER BY a LIMIT 3")
		mustExec(t, db, ctx, "DELETE FROM d WHERE a = 0 LIMIT 5")
		if txn {
			mustExec(t, db, ctx, "COMMIT")
		}
		runCases(t, db, ctx, []struct{ name, sql, want string }{
			{"update limit", "SELECT a, b FROM t1 ORDER BY a, b", "1|2;1|3;1|99;2|4;2|5"},
			{"duplicates", "SELECT a, b FROM d ORDER BY a, b", "1|1;10|0;10|0;10|0"},
		})
		_ = db.Close()
	}

	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE m1 (f1 INT, x INT)")
	mustExec(t, db, ctx, "CREATE TABLE m2 (f2 INT, x INT)")
	mustExec(t, db, ctx, "INSERT INTO m1 VALUES (1, 1), (2, 2)")
	mustExec(t, db, ctx, "INSERT INTO m2 VALUES (1, 1), (2, 2)")
	mustExec(t, db, ctx, "UPDATE m1, m2 SET f1 = 3, f2 = 3 WHERE f1 = f2 AND f1 = 1")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"m1", "SELECT f1 FROM m1 ORDER BY f1", "2;3"},
		{"m2", "SELECT f2 FROM m2 ORDER BY f2", "2;3"},
	})
	if _, err := db.Exec(ctx, "UPDATE m1, m2 SET x = 9 WHERE f1 = f2"); err == nil {
		t.Fatal("an ambiguous SET column was accepted")
	}
}
