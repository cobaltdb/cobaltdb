package engine

import (
	"context"
	"testing"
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
