package engine

import (
	"strings"
	"testing"
)

// TestCommitAndChain: COMMIT/ROLLBACK AND CHAIN begin a new transaction
// with the ended one's access mode, RELEASE asks for the session's end,
// and AND CHAIN RELEASE is a syntax error, as in MySQL.
func TestCommitAndChain(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	sess := sessionFrom(ctx)
	execAll(t, db, ctx, "CREATE TABLE ch (id INT PRIMARY KEY)", "BEGIN", "INSERT INTO ch VALUES (1)",
		"COMMIT AND CHAIN", "INSERT INTO ch VALUES (2)", "ROLLBACK AND CHAIN", "INSERT INTO ch VALUES (3)",
		"ROLLBACK AND NO CHAIN")
	if got := queryRowsText(t, db, ctx, "SELECT id FROM ch"); got != "1" {
		t.Fatalf("rows %q, want 1", got)
	}
	execAll(t, db, ctx, "START TRANSACTION READ ONLY", "COMMIT AND CHAIN")
	if _, err := db.Exec(ctx, "INSERT INTO ch VALUES (4)"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("write in a chained read-only transaction: %v", err)
	}
	execAll(t, db, ctx, "ROLLBACK")
	if _, err := db.Exec(ctx, "COMMIT AND CHAIN RELEASE"); err == nil {
		t.Fatal("AND CHAIN RELEASE was accepted")
	}
	if sess.TakeRelease() {
		t.Fatal("release requested by a refused statement")
	}
	execAll(t, db, ctx, "COMMIT WORK AND NO CHAIN NO RELEASE", "ROLLBACK RELEASE")
	if !sess.TakeRelease() || sess.TakeRelease() {
		t.Fatal("ROLLBACK RELEASE did not ask once for the session's end")
	}
}

// TestCallReportsLastRowCount: a CALL's OK packet reports its last body
// statement's row count, and SELECT ... INTO sets ROW_COUNT() to the rows
// it assigned (0 with warning 1329 for none), as in MySQL.
func TestCallReportsLastRowCount(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE t62 (id INT PRIMARY KEY)",
		"CREATE PROCEDURE q1() INSERT INTO t62 VALUES (1), (2)",
		"CREATE PROCEDURE q2() BEGIN DECLARE x INT; SELECT COUNT(*) INTO x FROM t62; END",
		"CREATE PROCEDURE q3() BEGIN DECLARE x INT; SELECT id INTO x FROM t62 WHERE id > 100; END")
	for _, c := range []struct {
		call     string
		affected int64
		rowCount string
		warning  bool
	}{
		{"CALL q1()", 2, "2", false},
		{"CALL q2()", 1, "1", false},
		{"CALL q3()", 0, "0", true},
	} {
		rows, err := db.Query(ctx, c.call)
		if err != nil {
			t.Fatalf("%s: %v", c.call, err)
		}
		if got := rows.AffectedRows(); got != c.affected {
			t.Errorf("%s: affected %d, want %d", c.call, got, c.affected)
		}
		_ = rows.Close()
		warnings := queryRowsText(t, db, ctx, "SHOW WARNINGS")
		if got := strings.Contains(warnings, "No data - zero rows fetched"); got != c.warning {
			t.Errorf("%s: warnings %q", c.call, warnings)
		}
		if got := queryRowsText(t, db, ctx, "SELECT ROW_COUNT()"); got != "-1" {
			t.Errorf("ROW_COUNT() after SHOW WARNINGS = %s", got)
		}
		execAll(t, db, ctx, "DELETE FROM t62 WHERE id > 1", "DELETE FROM t62", c.call)
		if got := queryRowsText(t, db, ctx, "SELECT ROW_COUNT()"); got != c.rowCount {
			t.Errorf("%s: ROW_COUNT() = %s, want %s", c.call, got, c.rowCount)
		}
	}
}
