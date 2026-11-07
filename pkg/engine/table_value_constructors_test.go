package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// MySQL 8.0 syntax that failed to parse:
//   - derived column lists, (SELECT ...) AS t (a, b);
//   - the TABLE t statement;
//   - VALUES ROW(...), ROW(...), whose columns are column_0, column_1, ...;
//   - these constructors as derived tables and as INSERT sources.
//
// Results are MySQL 8.4's.
func TestTableValueConstructorsAndDerivedColumnLists(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE kv (k VARCHAR(10) PRIMARY KEY, v INT)",
		"INSERT INTO kv VALUES ('a', 1), ('b', 2), ('c', 3)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	query := func(sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		defer rows.Close()
		cols := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(cols, ",") + ": " + strings.Join(out, "|")
	}
	for _, c := range []struct{ sql, want string }{
		{"TABLE kv", "k,v: a 1|b 2|c 3"},
		{"TABLE kv ORDER BY k DESC LIMIT 2", "k,v: c 3|b 2"},
		{"VALUES ROW(1, 'x'), ROW(2, 'y')", "column_0,column_1: 1 x|2 y"},
		{"SELECT * FROM (VALUES ROW(1, 2), ROW(3, 4)) AS t (a, b) ORDER BY a DESC", "a,b: 3 4|1 2"},
		{"SELECT t.b FROM (VALUES ROW(1, 2)) t(a, b)", "b: 2"},
		{"SELECT * FROM (SELECT 1, 2) AS t(a, b)", "a,b: 1 2"},
		{"SELECT a FROM (SELECT 1 x UNION SELECT 2) t(a) ORDER BY a", "a: 1|2"},
		{"SELECT c, d FROM (SELECT k, v FROM kv WHERE v > 1) AS q (c, d) ORDER BY c", "c,d: b 2|c 3"},
		{"SELECT kv.k, t.w FROM kv JOIN (VALUES ROW('a', 10), ROW('c', 30)) AS t (k, w) ON t.k = kv.k ORDER BY kv.k", "k,w: a 10|c 30"},
		{"WITH c(x, y) AS (SELECT 1, 2) SELECT y FROM c", "y: 2"},
	} {
		if got := query(c.sql); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
	if _, err := db.Query(ctx, "SELECT * FROM (SELECT 1, 2) AS t(a)"); err == nil || !strings.Contains(err.Error(), "different column counts") {
		t.Errorf("column list of the wrong length: %v", err)
	}
	for _, q := range []string{
		"INSERT INTO kv VALUES ROW('d', 4), ROW('e', 5)",
		"CREATE TABLE kv2 (k VARCHAR(10) PRIMARY KEY, v INT)",
		"INSERT INTO kv2 TABLE kv",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	if got := query("SELECT COUNT(*), SUM(v) FROM kv2"); got != "COUNT(*),SUM(v): 5 15" {
		t.Errorf("INSERT ... TABLE: %s", got)
	}
}
