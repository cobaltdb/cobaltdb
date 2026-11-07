package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Two string literals compared byte-wise even when the default collation
// is case-insensitive. In MySQL they compare under the connection
// collation: under utf8mb4_0900_ai_ci, 'a' = 'A' and 'abc' LIKE 'ABC'
// are true. Columns still decide when one is involved, so a utf8mb4_bin
// column and a ->> result stay byte-wise, and an explicit COLLATE or
// BINARY wins. Results are MySQL 8.4's.
func TestLiteralComparisonsUseDefaultCollation(t *testing.T) {
	ctx := context.Background()
	opts := DefaultOptions()
	opts.InMemory = true
	opts.DefaultCollation = "utf8mb4_0900_ai_ci"
	db, err := Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE lb (id INT PRIMARY KEY, b VARCHAR(5) COLLATE utf8mb4_bin, j JSON)",
		`INSERT INTO lb VALUES (1, 'a', '{"k":"A"}')`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct {
		sql  string
		args []interface{}
		want string
	}{
		{"SELECT 'a' = 'A', 'a' < 'B', 'abc' LIKE 'ABC', 'b' IN ('A', 'B'), 'é' = 'e', 'a' = 'A' COLLATE utf8mb4_bin, BINARY 'a' = 'A', 0x61 = 'A'", nil, "1 1 1 1 1 0 0 0"},
		{"SELECT ? = ?", []interface{}{"x", "X"}, "1"},
		{"SELECT id FROM lb WHERE b = 'A'", nil, ""},
		{"SELECT id FROM lb WHERE j->>'$.k' = 'a'", nil, ""},
		{"SELECT id FROM lb WHERE 'A' = 'a'", nil, "1"},
	} {
		rows, err := db.Query(ctx, c.sql, c.args...)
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
