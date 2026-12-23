package engine

import (
	"context"
	"strings"
	"testing"
)

// A strict write reports the first value that fails in the order the
// statement assigns them (the INSERT's column list or the table's
// columns, the UPDATE's SET list), an ENUM or UNSIGNED column's refused
// value included; MODIFY of a DECIMAL or FLOAT(M,D) column to text writes
// the old scale, of an ENUM to a number its position, and a value that
// becomes the zero date is refused under NO_ZERO_DATE, as MySQL 8.4 does.
func TestAssignmentOrderErrorsAndModifyText(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true) // a MySQL protocol session
	ctx := WithSession(context.Background(), sess)
	execAll(t, db, ctx,
		"CREATE TABLE o (id INT PRIMARY KEY, e ENUM('a','b'), i INT, u INT UNSIGNED)",
		"INSERT INTO o VALUES (1, 'a', 1, 1)")
	for _, c := range []struct{ q, want string }{
		{"INSERT INTO o VALUES (2, 'x', 'y', 1)", "column 'e'"},
		{"INSERT INTO o (id, i, e) VALUES (2, 'y', 'x')", "column 'i'"},
		{"INSERT INTO o (id, u, e) VALUES (2, -1, 'x')", "column 'u'"},
		{"INSERT INTO o (id, e, u) VALUES (2, 'x', -1)", "column 'e'"},
		{"UPDATE o SET e = 'x', i = 'y'", "column 'e'"},
		{"UPDATE o SET i = 'y', e = 'x'", "column 'i'"},
		{"UPDATE o SET u = -1, i = 'y'", "column 'u'"},
	} {
		if _, err := db.Exec(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.q, err, c.want)
		}
	}

	execAll(t, db, ctx,
		"CREATE TABLE m (id INT PRIMARY KEY, d DECIMAL(5,2), f FLOAT(6,2), w DECIMAL(4,1) DEFAULT 300, e ENUM('3','3.00'))",
		"INSERT INTO m (id, d, f, e) VALUES (1, 3, 1.5, '3.00'), (2, -0.5, NULL, '3')",
		"ALTER TABLE m MODIFY d VARCHAR(10), MODIFY f CHAR(10), MODIFY w TEXT, MODIFY e INT")
	if got, want := queryRowsText(t, db, ctx, "SELECT d, f, w, e FROM m ORDER BY id"), "3.00,1.50,300.0,2 -0.50,<nil>,300.0,1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	execAll(t, db, ctx,
		"CREATE TABLE n (id INT PRIMARY KEY, d DECIMAL(8,2), z INT, y YEAR)",
		"INSERT INTO n VALUES (1, 12, 0, 0)")
	for _, c := range []struct{ q, want string }{
		{"ALTER TABLE n MODIFY d VARCHAR(3)", "too long"},
		{"ALTER TABLE n MODIFY z DATE", "'0'"},
		{"ALTER TABLE n MODIFY y DATETIME", "'0000'"},
	} {
		if _, err := db.Exec(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.q, err, c.want)
		}
	}
}
