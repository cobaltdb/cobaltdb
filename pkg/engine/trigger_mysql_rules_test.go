package engine

import (
	"context"
	"strings"
	"testing"
)

// Trigger definitions MySQL refuses, bodies writing the firing table
// (1442), and FOLLOWS/PRECEDES ordering, as MySQL 8.4 answers them.
func TestTriggerMySQLRules(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t1 (a INT PRIMARY KEY, b INT)",
		"CREATE TABLE t2 (a INT, b INT)",
		"CREATE TEMPORARY TABLE tt (a INT)",
		"CREATE TRIGGER base BEFORE INSERT ON t1 FOR EACH ROW SET @x = 'b'")
	for _, c := range []struct{ sql, want string }{
		{"CREATE TRIGGER e1 AFTER INSERT ON t1 FOR EACH ROW SET NEW.b = 5", "Updating of NEW row is not allowed in after trigger"},
		{"CREATE TRIGGER e2 BEFORE DELETE ON t1 FOR EACH ROW SET @y = NEW.a", "There is no NEW row in on DELETE trigger"},
		{"CREATE TRIGGER e3 BEFORE INSERT ON t1 FOR EACH ROW SET @y = OLD.a", "There is no OLD row in on INSERT trigger"},
		{"CREATE TRIGGER e4 BEFORE UPDATE ON t1 FOR EACH ROW SET OLD.b = 5", "Updating of OLD row is not allowed in trigger"},
		{"CREATE TRIGGER e5 BEFORE INSERT ON t1 FOR EACH ROW SET NEW.nope = 1", "Unknown column 'nope' in 'NEW'"},
		{"CREATE TRIGGER base BEFORE INSERT ON t1 FOR EACH ROW SET @y = 1", "Trigger already exists"},
		{"CREATE TRIGGER e6 BEFORE INSERT ON nope FOR EACH ROW SET @y = 1", "not found"},
		{"CREATE TRIGGER e7 BEFORE INSERT ON tt FOR EACH ROW SET @y = 1", "Trigger's 'tt' is view or temporary table"},
		{"CREATE TRIGGER e8 BEFORE INSERT ON t1 FOR EACH ROW COMMIT", "Explicit or implicit commit is not allowed in stored function or trigger."},
		{"CREATE TRIGGER e9 BEFORE INSERT ON t1 FOR EACH ROW CREATE TABLE z (a INT)", "Explicit or implicit commit"},
		{"CREATE TRIGGER e10 BEFORE INSERT ON t1 FOR EACH ROW PREPARE s FROM 'SELECT 1'", "Dynamic SQL is not allowed in stored function or trigger"},
		{"CREATE TRIGGER e11 BEFORE INSERT ON t1 FOR EACH ROW FLUSH TABLES", "FLUSH is not allowed in stored function or trigger"},
		{"CREATE TRIGGER e12 BEFORE INSERT ON t1 FOR EACH ROW SET autocommit = 1", "Not allowed to set autocommit from a stored function or trigger"},
		{"CREATE TRIGGER e13 BEFORE INSERT ON t1 FOR EACH ROW SHOW TABLES", "Not allowed to return a result set from a trigger"},
		{"CREATE PROCEDURE e14() BEGIN LOCK TABLES t1 READ; END", "LOCK is not allowed in stored procedures"},
		{"CREATE PROCEDURE e15() BEGIN CHECK TABLE t1; END", "CHECK is not allowed in stored procedures"},
		{"CREATE FUNCTION e16() RETURNS INT DETERMINISTIC BEGIN TRUNCATE t1; RETURN 1; END", "Explicit or implicit commit"},
		{"CREATE TRIGGER e17 AFTER INSERT ON t1 FOR EACH ROW FOLLOWS base SET @y = 1", "Referenced trigger 'base' for the given action time and event type does not exist."},
	} {
		if _, err := db.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %q", c.sql, err, c.want)
		}
	}
	// Allowed in procedures and functions.
	execAll(t, db, ctx,
		"CREATE PROCEDURE ok1() BEGIN COMMIT; PREPARE s FROM 'SELECT 1'; FLUSH TABLES; END",
		"CREATE FUNCTION ok2() RETURNS INT DETERMINISTIC BEGIN CREATE TEMPORARY TABLE z (a INT); SAVEPOINT a; RETURN 1; END")

	// Firing order: creation order, FOLLOWS/PRECEDES placing a trigger.
	execAll(t, db, ctx,
		"CREATE TRIGGER aa BEFORE INSERT ON t1 FOR EACH ROW PRECEDES base SET @x = 'a'",
		"CREATE TRIGGER cc BEFORE INSERT ON t1 FOR EACH ROW FOLLOWS aa SET @x = CONCAT(@x, 'c')",
		"CREATE TRIGGER dd BEFORE INSERT ON t1 FOR EACH ROW SET @x = CONCAT(@x, 'd')",
		"INSERT INTO t1 VALUES (1, 1)")
	if got := queryRowsText(t, db, ctx, "SELECT @x"); got != "bd" {
		t.Errorf("@x = %q, want bd (aa, cc, base, dd)", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT TRIGGER_NAME, ACTION_ORDER FROM information_schema.TRIGGERS WHERE EVENT_OBJECT_TABLE = 't1' ORDER BY ACTION_ORDER"); got != "aa,1 cc,2 base,3 dd,4" {
		t.Errorf("ACTION_ORDER: %q", got)
	}
	if got := queryRowsText(t, db, ctx, "SHOW CREATE TRIGGER cc"); !strings.Contains(got, "CREATE DEFINER=`root`@`localhost` TRIGGER `cc` BEFORE INSERT ON `t1` FOR EACH ROW SET @x = CONCAT(@x, 'c')") {
		t.Errorf("SHOW CREATE TRIGGER cc: %q", got)
	}

	// A body writing the table whose statement fired it is 1442.
	execAll(t, db, ctx,
		"CREATE TRIGGER w1 AFTER INSERT ON t2 FOR EACH ROW DELETE FROM t1",
		"CREATE TRIGGER w2 AFTER UPDATE ON t1 FOR EACH ROW INSERT INTO t2 VALUES (NEW.a, 1)")
	if _, err := db.Exec(ctx, "UPDATE t1 SET b = 2"); err == nil || !strings.Contains(err.Error(), "Can't update table 't1' in stored function/trigger") {
		t.Errorf("UPDATE through w2 -> w1: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO t2 VALUES (5, 5)"); err != nil {
		t.Errorf("INSERT INTO t2: %v", err)
	}
}

// The order FOLLOWS/PRECEDES gives survives a reopen.
func TestTriggerOrderPersists(t *testing.T) {
	path := t.TempDir() + "/order.db"
	open := func() (*DB, context.Context) {
		db, err := Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		sess := NewSession()
		sess.SetSequentialUpdateSet(true)
		return db, WithSession(context.Background(), sess)
	}
	db, ctx := open()
	execAll(t, db, ctx,
		"CREATE TABLE t1 (a INT PRIMARY KEY)",
		"CREATE TRIGGER b BEFORE INSERT ON t1 FOR EACH ROW SET @x = CONCAT(IFNULL(@x, ''), 'b')",
		"CREATE TRIGGER a BEFORE INSERT ON t1 FOR EACH ROW FOLLOWS b SET @x = CONCAT(@x, 'a')",
		"CREATE TRIGGER c BEFORE INSERT ON t1 FOR EACH ROW PRECEDES b SET @x = 'c'")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, ctx = open()
	defer db.Close()
	execAll(t, db, ctx, "INSERT INTO t1 VALUES (1)")
	if got := queryRowsText(t, db, ctx, "SELECT @x"); got != "cba" {
		t.Errorf("@x = %q, want cba", got)
	}
}
