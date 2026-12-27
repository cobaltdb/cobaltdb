package engine

import (
	"strings"
	"testing"
)

// SELECT DISTINCT ... ORDER BY a column the select list lacks is MySQL's
// 3065 (DISTINCT leaves that column no single value per row); a select
// expression repeated whole, an alias, aggregates of a grouped query and
// windows are allowed. Cases and messages are MySQL 8.4's.
func TestDistinctOrderByNeedsSelectedColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE se (a INT, b INT)", "INSERT INTO se VALUES (1, 2), (3, 4), (3, 1)")
	const tail = " which is not in SELECT list; this is incompatible with DISTINCT"
	for _, c := range []struct{ sql, want string }{
		{"SELECT DISTINCT a FROM se ORDER BY b", "Expression #1 of ORDER BY clause is not in SELECT list, references column 'cobaltdb.se.b'"},
		{"SELECT DISTINCT a FROM se ORDER BY a, ABS(b)", "Expression #2 of ORDER BY clause is not in SELECT list, references column 'cobaltdb.se.b'"},
		{"SELECT DISTINCT a + 1 FROM se ORDER BY (a + 1) * 2", "references column 'cobaltdb.se.a'"},
		{"SELECT DISTINCT s.a FROM se s ORDER BY s.b", "references column 'cobaltdb.s.b'"},
		{"SELECT DISTINCT e.a FROM se e JOIN se f ON e.a = f.a ORDER BY f.a", "references column 'cobaltdb.f.a'"},
		{"SELECT DISTINCT a FROM se GROUP BY a, b ORDER BY b", "references column 'cobaltdb.se.b'"},
	} {
		_, err := db.Query(ctx, c.sql)
		if err == nil || !strings.Contains(err.Error(), c.want) || !strings.HasSuffix(err.Error(), tail) {
			t.Errorf("%s: got %v, want %q...%q", c.sql, err, c.want, tail)
		}
	}
	for sql, want := range map[string]string{
		"SELECT DISTINCT a FROM se ORDER BY a + 1 DESC":                                 "3 1",
		"SELECT DISTINCT a + 1 AS x FROM se ORDER BY x":                                 "2 4",
		"SELECT DISTINCT a + 1 FROM se ORDER BY a + 1 DESC":                             "4 2",
		"SELECT DISTINCT a, b FROM se ORDER BY a + b":                                   "1,2 3,1 3,4",
		"SELECT DISTINCT a FROM se GROUP BY a ORDER BY SUM(b) DESC":                     "3 1",
		"SELECT DISTINCT a FROM se ORDER BY ROW_NUMBER() OVER (ORDER BY a), 1":          "1 3",
		"SELECT DISTINCT COUNT(*) FROM se ORDER BY a":                                   "3",
		"SELECT DISTINCT * FROM se ORDER BY b":                                          "3,1 1,2 3,4",
		"SELECT * FROM se WHERE a IN (SELECT DISTINCT a FROM se ORDER BY b) ORDER BY b": "3,1 1,2 3,4",
	} {
		if got := queryRowsText(t, db, ctx, sql); got != want {
			t.Errorf("%s: got %q, want %q", sql, got, want)
		}
	}
}
