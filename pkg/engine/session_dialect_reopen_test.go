package engine

import (
	"context"
	"path/filepath"
	"testing"
)

// Views, triggers and procedures a MySQL session creates with "text" and
// || keep their meaning once the database is opened again: their stored
// text is parsed without the session's sql_mode. GROUP_CONCAT(a, b)
// concatenates a and b in such a session, as in MySQL.
func TestSessionDialectDefinitionsSurviveReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "d.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	sess := NewSession()
	sess.SetSequentialUpdateSet(true)
	sess.SetDoubleQuotedStrings(true)
	ctx := WithSession(context.Background(), sess)
	for _, q := range []string{
		`CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(20))`,
		`CREATE TABLE lg (s VARCHAR(40))`,
		`CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW INSERT INTO lg VALUES (CONCAT("ins ", NEW.s))`,
		`CREATE PROCEDURE p() BEGIN SELECT "it's" AS c, 1 || 0 AS o; END`,
		`CREATE VIEW v AS SELECT "a\"b" AS c, 0 || 0 AS o`,
		`CREATE VIEW vg AS SELECT GROUP_CONCAT(s, "-") AS g FROM t`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(ctx, `INSERT INTO t VALUES (1, 'x')`); err != nil {
		t.Fatalf("trigger after reopen: %v", err)
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT s FROM lg", "ins x"},
		{"CALL p()", "it's,true"},
		{"SELECT c, o FROM v", `a"b,false`},
		{"INSERT INTO t VALUES (2, 'y')", ""},
		{"SELECT g FROM vg", "x-,y-"},
		{"SELECT GROUP_CONCAT(s, '+') FROM t", "x+,y+"},
	} {
		if c.want == "" {
			if _, err := db.Exec(ctx, c.q); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
}
