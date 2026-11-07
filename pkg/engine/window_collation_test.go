package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Window functions compared byte-wise. Over a case-insensitive column:
// - PARTITION BY g split 'x' from 'X';
// - ORDER BY s made 'a' and 'A' separate RANK steps;
// - MIN(s)/MAX(s) OVER (...) returned the byte-wise extreme.
// MySQL folds all three. Covered here: single-table, framed (prefix and
// sliding), grouped and joined windows. Results are MySQL 8.4's.
func TestWindowFunctionsCompareUnderCollation(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE w (id INT PRIMARY KEY, g VARCHAR(10), s VARCHAR(10), n INT) COLLATE utf8mb4_0900_ai_ci",
		"INSERT INTO w VALUES (1,'X','b',1),(2,'x','A',2),(3,'y','c',3),(4,'Y','B',4),(5,'x','a',5)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, COUNT(*) OVER (PARTITION BY g) FROM w ORDER BY id", "1 3|2 3|3 2|4 2|5 3"},
		{"SELECT id, SUM(n) OVER (PARTITION BY g ORDER BY id) FROM w ORDER BY id", "1 1|2 3|3 3|4 7|5 8"},
		{"SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) FROM w ORDER BY id", "1 1|2 2|3 1|4 2|5 3"},
		{"SELECT id, MIN(s) OVER (PARTITION BY g), MAX(s) OVER () FROM w ORDER BY id", "1 A c|2 A c|3 B c|4 B c|5 A c"},
		{"SELECT id, RANK() OVER (ORDER BY s) FROM w ORDER BY id", "1 3|2 1|3 5|4 3|5 1"},
		{"SELECT id, DENSE_RANK() OVER (ORDER BY g) FROM w ORDER BY id", "1 1|2 1|3 2|4 2|5 1"},
		{"SELECT id, MIN(s) OVER (PARTITION BY g ORDER BY id), MAX(s) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), MIN(s) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w ORDER BY id",
			"1 b b A|2 A b A|3 c c A|4 B c a|5 A c a"},
		{"SELECT g, COUNT(*), RANK() OVER (ORDER BY g) FROM w GROUP BY g ORDER BY 1", "X 3 1|y 2 2"},
		{"SELECT a.id, COUNT(*) OVER (PARTITION BY a.g), RANK() OVER (ORDER BY b.s) FROM w a JOIN w b ON a.id = b.id ORDER BY a.id",
			"1 3 3|2 3 1|3 2 5|4 2 3|5 3 1"},
		{"SELECT id, FIRST_VALUE(s) OVER (PARTITION BY g ORDER BY s, id) FROM w ORDER BY id", "1 A|2 A|3 B|4 B|5 A"},
	} {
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
	}
}
