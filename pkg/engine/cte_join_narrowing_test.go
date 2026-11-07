package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// A recursive CTE's step `FROM cat c JOIN t ON c.parent = t.id` read all
// of cat on every recursion (no WHERE gave the main table a lookup), so
// walking eleven ancestors of a 40,000-row tree took 260 ms. An inner
// join to a CTE or derived result held in memory now looks the main
// table's rows up by that result's ON-equality values
// (joinMainKeysThroughResult). Results are MySQL 8.4's.
func TestCTEJoinReadsOnlyReachedRows(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE cat (id INT PRIMARY KEY, parent INT, name VARCHAR(10), KEY cat_parent (parent))",
		"INSERT INTO cat VALUES (1,NULL,'root'),(2,1,'a'),(3,1,'b'),(4,2,'a1'),(5,2,'a2'),(6,4,'a1x'),(7,3,'b1'),(8,NULL,'other'),(9,8,'o1')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct {
		sql     string
		want    string
		noScans bool
	}{
		{"WITH RECURSIVE t AS (SELECT id, name, 0 depth FROM cat WHERE id = 2 UNION ALL SELECT c.id, c.name, t.depth + 1 FROM cat c JOIN t ON c.parent = t.id) SELECT id, name, depth FROM t ORDER BY id",
			"2 a 0|4 a1 1|5 a2 1|6 a1x 2", true},
		{"WITH RECURSIVE a AS (SELECT id, parent, name FROM cat WHERE id = 6 UNION ALL SELECT c.id, c.parent, c.name FROM cat c JOIN a ON c.id = a.parent) SELECT GROUP_CONCAT(name ORDER BY id) FROM a",
			"root,a,a1,a1x", true},
		{"WITH RECURSIVE t AS (SELECT id FROM cat WHERE parent IS NULL UNION ALL SELECT c.id FROM cat c JOIN t ON c.parent = t.id) SELECT COUNT(*) FROM t",
			"9", false},
		{"WITH s AS (SELECT id FROM cat WHERE name LIKE 'a%') SELECT c.name FROM cat c JOIN s ON c.parent = s.id ORDER BY c.id",
			"a1|a2|a1x", false},
	} {
		before, _ := db.catalog.ScanCounts()
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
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
		if after, _ := db.catalog.ScanCounts(); c.noScans && after != before {
			t.Errorf("%s: %d full table reads; each recursion should look up the rows it reaches", c.sql, after-before)
		}
	}
}
