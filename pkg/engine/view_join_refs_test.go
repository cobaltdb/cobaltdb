package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// A simple view over a join is inlined into the outer query, and the outer
// query's unqualified view columns were evaluated in the view's join: an
// `id` that both joined tables have failed with "ambiguous column name: id"
// in WHERE and ORDER BY, and an outer alias of the view (FROM v_item v)
// replaced the view's own table alias, so its i.id resolved to nothing and
// the query returned no rows. Outer references to the view's columns are
// now rewritten to the view's column expressions. Results are MySQL 8.4's.
func TestViewOverJoinColumnRefs(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE cat (id INT PRIMARY KEY, name VARCHAR(10))",
		"CREATE TABLE item (id INT PRIMARY KEY, cat INT, price INT)",
		"INSERT INTO cat VALUES (1,'a'),(2,'b')",
		"INSERT INTO item VALUES (10,1,5),(11,2,7),(12,1,9)",
		"CREATE VIEW v_item AS SELECT i.id, i.price, c.name FROM item i JOIN cat c ON c.id = i.cat",
		"CREATE VIEW v_cat AS SELECT c.id, COUNT(i.id) n FROM cat c LEFT JOIN item i ON i.cat = c.id GROUP BY c.id",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT * FROM v_item ORDER BY id DESC LIMIT 2", "12 9 a|11 7 b"},
		{"SELECT id, name FROM v_item WHERE id > 10 ORDER BY id", "11 b|12 a"},
		{"SELECT name, COUNT(*) FROM v_item GROUP BY name ORDER BY name", "a 2|b 1"},
		{"SELECT v.id FROM v_item v WHERE v.price > 5 ORDER BY v.id", "11|12"},
		{"SELECT id FROM v_item ORDER BY price DESC", "12|11|10"},
		{"SELECT * FROM v_cat ORDER BY id", "1 2|2 1"},
		{"SELECT id FROM v_cat WHERE n > 1", "1"},
		{"SELECT COUNT(*) FROM v_item WHERE name = 'a' AND id IN (10, 12)", "2"},
		{"SELECT v_item.name, SUM(v_item.price) FROM v_item GROUP BY v_item.name HAVING SUM(v_item.price) > 7 ORDER BY v_item.name", "a 14"},
		{"SELECT id, price * 2 AS dbl FROM v_item ORDER BY dbl DESC LIMIT 1", "12 18"},
		{"SELECT id FROM v_item WHERE price > (SELECT AVG(price) FROM item) ORDER BY id", "12"},
		{"SELECT x.id, y.name FROM v_item x JOIN cat y ON y.name = x.name ORDER BY x.id", "10 a|11 b|12 a"},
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
