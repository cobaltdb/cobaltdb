package engine

import (
	"strings"
	"testing"
)

// SET q.col of a single-table UPDATE, DEFAULT(col) and an INSERT column
// list's qualified names resolve as MySQL 8.4 resolves them: the table's
// name (its alias when it has one), as written, else 1054.
func TestDMLColumnQualifiers(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE t1 (a INT, b INT)", "INSERT INTO t1 VALUES (1, 1)")
	for sql, want := range map[string]string{
		"UPDATE t1 SET T1.a = 3":                   "Unknown column 'T1.a' in 'field list'",
		"UPDATE t1 SET t2.a = 3":                   "Unknown column 't2.a' in 'field list'",
		"UPDATE t1 x SET t1.a = 3":                 "Unknown column 't1.a' in 'field list'",
		"UPDATE t1 SET a = DEFAULT(t2.b)":          "Unknown column 't2.b' in 'field list'",
		"UPDATE t1 SET a = DEFAULT(nope)":          "Unknown column 'nope' in 'field list'",
		"INSERT INTO t1 VALUES (DEFAULT(nope), 1)": "Unknown column 'nope' in 'field list'",
		"INSERT INTO t1 (T1.a) VALUES (5)":         "Unknown column 'T1.a' in 'field list'",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	execAll(t, db, ctx,
		"UPDATE t1 x SET x.b = 2",
		"UPDATE t1 SET t1.a = DEFAULT(t1.a) + 4",
		"INSERT INTO t1 (t1.a, cobaltdb.t1.b) VALUES (5, 6)",
	)
	if got := queryRowsText(t, db, ctx, "SELECT a, b FROM t1 ORDER BY b"); got != "<nil>,2 5,6" {
		t.Fatalf("rows: %s", got)
	}
}
