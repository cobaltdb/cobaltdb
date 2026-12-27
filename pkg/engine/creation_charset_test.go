package engine

import (
	"context"
	"testing"
	"time"
)

// Views, triggers and routines keep the session's character_set_client
// and collation_connection at creation, reported by information_schema
// and SHOW CREATE across a reopen, as MySQL keeps them.
func TestCreationCharsetPersists(t *testing.T) {
	path := t.TempDir() + "/cs.db"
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
		"CREATE TABLE t1 (a INT)",
		"SET NAMES latin1",
		"CREATE VIEW v1 AS SELECT a FROM t1",
		"CREATE TRIGGER tr1 BEFORE INSERT ON t1 FOR EACH ROW SET NEW.a = NEW.a + 1",
		"SET NAMES utf8mb4 COLLATE utf8mb4_bin",
		"CREATE PROCEDURE p1() SELECT 1",
		"CREATE FUNCTION f1() RETURNS INT DETERMINISTIC RETURN 1")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, ctx = open()
	defer db.Close()
	for q, want := range map[string]string{
		"SELECT CHARACTER_SET_CLIENT, COLLATION_CONNECTION FROM information_schema.VIEWS WHERE TABLE_NAME = 'v1'":       "latin1,latin1_swedish_ci",
		"SELECT CHARACTER_SET_CLIENT, COLLATION_CONNECTION FROM information_schema.TRIGGERS WHERE TRIGGER_NAME = 'tr1'": "latin1,latin1_swedish_ci",
		"SELECT ROUTINE_NAME, CHARACTER_SET_CLIENT, COLLATION_CONNECTION FROM information_schema.ROUTINES ORDER BY 1":   "f1,utf8mb4,utf8mb4_bin p1,utf8mb4,utf8mb4_bin",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
	rows, err := db.Query(ctx, "SHOW CREATE VIEW V1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var name, text, client, connection interface{}
	if !rows.Next() || rows.Scan(&name, &text, &client, &connection) != nil || client != "latin1" || connection != "latin1_swedish_ci" {
		t.Errorf("SHOW CREATE VIEW: %v %v", client, connection)
	}
}

// An event keeps its creating session's sql_mode and character sets
// (ALTER EVENT takes the altering session's character sets, not its
// sql_mode), and its body runs under that sql_mode.
func TestEventKeepsSessionSettings(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true)
	ctx := WithSession(context.Background(), sess)
	execAll(t, db, ctx,
		"CREATE TABLE ev_t (s VARCHAR(3))",
		"SET sql_mode = ''",
		"SET NAMES latin1",
		"CREATE EVENT e ON SCHEDULE EVERY 1 SECOND STARTS '2099-01-01 00:00:00' DO INSERT INTO ev_t VALUES ('abcdef')")
	if got := queryRowsText(t, db, ctx, "SELECT SQL_MODE, CHARACTER_SET_CLIENT, COLLATION_CONNECTION FROM information_schema.EVENTS"); got != ",latin1,latin1_swedish_ci" {
		t.Errorf("EVENTS: %q", got)
	}
	execAll(t, db, ctx, "SET sql_mode = 'ANSI_QUOTES'", "SET NAMES utf8mb4 COLLATE utf8mb4_bin", "ALTER EVENT e COMMENT 'x'")
	if got := queryRowsText(t, db, ctx, "SELECT SQL_MODE, CHARACTER_SET_CLIENT, COLLATION_CONNECTION FROM information_schema.EVENTS"); got != ",utf8mb4,utf8mb4_bin" {
		t.Errorf("EVENTS after ALTER: %q", got)
	}
	db.runDueEvents(time.Date(2099, 1, 1, 0, 0, 1, 0, time.UTC))
	if got := queryRowsText(t, db, ctx, "SELECT s FROM ev_t"); got != "abc" {
		t.Errorf("the body ran under its sql_mode: %q, want abc (cut, not refused)", got)
	}
}
