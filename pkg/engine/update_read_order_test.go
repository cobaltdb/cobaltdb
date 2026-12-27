package engine

import (
	"strings"
	"testing"
)

// MySQL writes an UPDATE's rows in the order it reads them through the
// WHERE's index range, so whether a changed unique value is still held
// when its row is written, and which value 1062 names, follow that
// order (MySQL 8.4's answers; the protocol words the error as
// "Duplicate entry '1' for key 't.ua'").
func TestUpdateWritesInReadOrder(t *testing.T) {
	setup := []string{
		"CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, UNIQUE KEY ua (a), KEY kb (b))",
	}
	for _, c := range []struct{ rows, stmt, err, want string }{
		// Read through ua: a = 4 (id 5) frees 4 before id 3 takes it.
		{"(1, 0, 3), (2, NULL, 3), (3, 12, 4), (5, 4, NULL), (7, NULL, 1), (8, 7, 1)",
			"UPDATE t SET a = b, b = a WHERE a > 2", "",
			"1,0,3 2,<nil>,3 3,4,4 5,<nil>,<nil> 7,<nil>,1 8,1,1"},
		// a = 6 (id 11) comes first and meets id 2's 1.
		{"(1, 0, 2), (2, 1, 2), (3, 2, 4), (5, NULL, NULL), (8, 19, 2), (11, 6, 1)",
			"UPDATE t SET a = b, b = a WHERE a > 2", "'1'",
			"1,0,2 2,1,2 3,2,4 5,<nil>,<nil> 8,19,2 11,6,1"},
	} {
		db, ctx := mysqlWriteSession(t)
		execAll(t, db, ctx, setup...)
		execAll(t, db, ctx, "INSERT INTO t VALUES "+c.rows)
		_, err := db.Exec(ctx, c.stmt)
		got := ""
		if err != nil {
			got = err.Error()
		}
		if c.err == "" && got != "" || c.err != "" && !strings.Contains(got, c.err) {
			t.Errorf("%s over %s: error %q, want one naming %q", c.stmt, c.rows, got, c.err)
		}
		if rows := queryRowsText(t, db, ctx, "SELECT id, a, b FROM t ORDER BY id"); rows != c.want {
			t.Errorf("%s over %s: got %q, want %q", c.stmt, c.rows, rows, c.want)
		}
	}
}
