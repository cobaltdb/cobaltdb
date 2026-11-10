package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// A subquery without FROM reads the outer row: OpenEMR's phpGACL runs
// `UPDATE gacl_aro_seq SET id = (SELECT MAX(id) + 1)`, which failed with
// "Unknown column 'id'". In a SELECT list an aggregate of outer columns in
// such a subquery aggregates the outer query (MySQL returns one row);
// COUNT(*) reads no column and counts the subquery's own row.
func TestFromlessSubqueryReadsOuterRow(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE s (id INT NOT NULL)",
		"INSERT INTO s VALUES (5), (7)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	rowsOf := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		n := len(rows.Columns())
		for rows.Next() {
			vals := make([]interface{}, n)
			ptrs := make([]interface{}, n)
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, n)
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, ","))
		}
		return strings.Join(out, ";")
	}
	checks := []struct{ q, want string }{
		{"SELECT id, (SELECT id + 1) FROM s ORDER BY id", "5,6;7,8"},
		{"SELECT (SELECT MAX(id) + 1) FROM s", "8"},
		{"SELECT COALESCE((SELECT MAX(id)), 0) + 1 FROM s", "8"},
		{"SELECT (SELECT COUNT(*)) FROM s", "1;1"},
	}
	for _, c := range checks {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
	if _, err := db.Exec(ctx, "UPDATE s SET id = (SELECT MAX(id) + 1)"); err != nil {
		t.Fatal(err)
	}
	if got := rowsOf("SELECT id FROM s ORDER BY id"); got != "6;8" {
		t.Fatalf("after UPDATE: %q", got)
	}
}
