package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// A query in parentheses - `(SELECT ... ORDER BY ... LIMIT 2) UNION
// (SELECT ... LIMIT 1)`, as ORMs build unions of sliced querysets - was a
// parse error. It is now a derived table, so its ORDER BY and LIMIT apply
// to it alone, and an ORDER BY / LIMIT after the last parenthesis to the
// whole set operation. Results are MySQL 8.4's.
func TestParenthesizedQueries(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE a (id INT PRIMARY KEY, k VARCHAR(5), v INT)",
		"CREATE TABLE b (id INT PRIMARY KEY, k VARCHAR(5), w INT)",
		"INSERT INTO a VALUES (1,'x',1),(2,'y',2),(3,'z',NULL),(4,'x',4)",
		"INSERT INTO b VALUES (1,'x',10),(2,'w',20),(3,NULL,30),(4,'x',40)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"(SELECT id FROM a ORDER BY id DESC LIMIT 2) UNION (SELECT id FROM b ORDER BY id LIMIT 1) ORDER BY id", "1|3|4"},
		{"(SELECT id FROM a ORDER BY id DESC LIMIT 2) UNION ALL (SELECT id FROM b ORDER BY id LIMIT 3) ORDER BY id DESC LIMIT 4", "4|3|3|2"},
		{"(SELECT id, k FROM a WHERE v > 1) UNION SELECT id, k FROM b WHERE w > 30 ORDER BY id", "2 y|4 x"},
		{"SELECT id FROM a UNION (SELECT id FROM b ORDER BY w DESC LIMIT 1) ORDER BY 1", "1|2|3|4"},
		{"(SELECT k FROM a) INTERSECT (SELECT k FROM b)", "x"},
		{"((SELECT id FROM a WHERE id < 3) UNION (SELECT id FROM b WHERE id > 3)) ORDER BY id DESC", "4|2|1"},
		{"(SELECT id FROM a ORDER BY id LIMIT 1)", "1"},
		{"(SELECT id, v FROM a) ORDER BY v DESC LIMIT 2", "4 4|2 2"},
		{"SELECT COUNT(*) FROM ((SELECT id FROM a LIMIT 2) UNION ALL (SELECT id FROM b LIMIT 2)) t", "4"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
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
		rows.Close()
		if got := strings.Join(out, "|"); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}
