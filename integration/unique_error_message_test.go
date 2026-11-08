package integration

import (
	"strings"
	"testing"
)

// TestUniqueViolationMessageIsReadable: a UNIQUE violation reported the
// internal index key, with type tags and NUL separators for composite keys
// ('S:b\x00I:1'), in the error sent to clients.
func TestUniqueViolationMessageIsReadable(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE p (id INT PRIMARY KEY, code TEXT, x INT, UNIQUE (code, x))`)
	mustExec(t, db, ctx, `CREATE TABLE q (id INT PRIMARY KEY, email TEXT UNIQUE)`)
	mustExec(t, db, ctx, `INSERT INTO p VALUES (1, 'b', 1)`)
	mustExec(t, db, ctx, `INSERT INTO q VALUES (1, 'a@x')`)
	mustExec(t, db, ctx, `INSERT INTO p VALUES (2, 'b', 2)`)

	for _, tc := range []struct{ sql, want string }{
		{`INSERT INTO p VALUES (3, 'b', 1)`, "'b, 1'"},
		{`UPDATE p SET x = 1 WHERE id = 2`, "code"}, // MySQL's name: the first column
		{`INSERT INTO q VALUES (2, 'a@x')`, "email"},
	} {
		_, err := db.Exec(ctx, tc.sql)
		if err == nil {
			t.Errorf("%s succeeded, want a UNIQUE violation", tc.sql)
			continue
		}
		msg := err.Error()
		if strings.ContainsRune(msg, 0) || strings.Contains(msg, "S:") || strings.Contains(msg, "I:") {
			t.Errorf("%s: error exposes the internal key: %q", tc.sql, msg)
		}
		if !strings.Contains(msg, "UNIQUE") || !strings.Contains(msg, tc.want) {
			t.Errorf("%s: error = %q, want a UNIQUE violation naming %s", tc.sql, msg, tc.want)
		}
	}
}
