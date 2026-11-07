package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// `x IN (SELECT ...)` compared byte-wise. Over a case-insensitive column,
// s IN (SELECT 'A') missed 'a'. MySQL compares under the collation of the
// two sides:
// - an explicit COLLATE decides;
// - otherwise, of two implicit collations a declared binary one wins;
// - a literal takes the column's.
// Both small results and value-set results (32+ rows) are checked. Results
// are MySQL 8.4's.
func TestInSubqueryComparesUnderCollation(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE w (id INT PRIMARY KEY, g VARCHAR(10), s VARCHAR(10), KEY w_g (g)) COLLATE utf8mb4_0900_ai_ci",
		"CREATE TABLE bn (id INT PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_bin)",
		"CREATE TABLE many (id INT PRIMARY KEY, s VARCHAR(10)) COLLATE utf8mb4_0900_ai_ci",
		"INSERT INTO w VALUES (1,'X','b'),(2,'x','A'),(3,'y','c'),(4,'Y','B'),(5,'x','a')",
		"INSERT INTO bn VALUES (1,'a'),(2,'B'),(3,'y')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for i := 0; i < 40; i++ {
		if _, err := db.Exec(ctx, fmt.Sprintf("INSERT INTO many VALUES (%d, 'V%d')", i, i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO many VALUES (100, 'A')"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM w WHERE s IN (SELECT 'A') ORDER BY id", "2|5"},
		{"SELECT id FROM w WHERE s IN (SELECT s FROM w WHERE id = 2) ORDER BY id", "2|5"},
		{"SELECT id FROM w WHERE s NOT IN (SELECT 'a') ORDER BY id", "1|3|4"},
		{"SELECT id FROM w WHERE g IN (SELECT 'X') ORDER BY id", "1|2|5"},
		{"SELECT id FROM w WHERE g IN (SELECT s FROM bn) ORDER BY id", "3"},
		{"SELECT id FROM bn WHERE s IN (SELECT s FROM w) ORDER BY id", "1|2"},
		{"SELECT id FROM bn WHERE 'A' IN (SELECT s FROM bn) ORDER BY id", ""},
		{"SELECT id FROM w WHERE s COLLATE utf8mb4_bin IN (SELECT 'a') ORDER BY id", "5"},
		{"SELECT id, s IN (SELECT 'B' UNION SELECT 'C') FROM w ORDER BY id", "1 1|2 0|3 1|4 1|5 0"},
		{"SELECT COUNT(*) FROM w a WHERE a.s IN (SELECT b.s FROM w b WHERE b.id <> a.id)", "4"},
		{"SELECT id FROM w WHERE s IN (SELECT s FROM many) ORDER BY id", "2|5"},
		{"SELECT id FROM w WHERE s NOT IN (SELECT s FROM many) ORDER BY id", "1|3|4"},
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
				if b, ok := v.(bool); ok {
					v = 0
					if b {
						v = 1
					}
				}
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
