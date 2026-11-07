package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Over case-insensitive columns several paths compared byte-wise:
//   - GROUP_CONCAT(DISTINCT s) listed 'A' and 'a' both;
//   - GROUP_CONCAT's ORDER BY sorted upper case first;
//   - SELECT DISTINCT kept case variants apart in joins and grouped queries
//     (single-table DISTINCT already folded).
//
// MySQL folds them, keeping the first value met; binary columns stay
// byte-wise. Results are MySQL 8.4's.
func TestDistinctAndGroupConcatCompareUnderCollation(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE w (id INT PRIMARY KEY, g VARCHAR(10), s VARCHAR(10), n INT) COLLATE utf8mb4_0900_ai_ci",
		"CREATE TABLE bn (id INT PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_bin)",
		"INSERT INTO w VALUES (1,'X','b',1),(2,'x','A',2),(3,'y','c',3),(4,'Y','B',4),(5,'x','a',5)",
		"INSERT INTO bn VALUES (1,'a'),(2,'A'),(3,'b')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT GROUP_CONCAT(DISTINCT s ORDER BY s) FROM w", "A,b,c"},
		{"SELECT GROUP_CONCAT(s ORDER BY s, id) FROM w", "A,a,b,B,c"},
		{"SELECT g, GROUP_CONCAT(DISTINCT s ORDER BY s) FROM w GROUP BY g ORDER BY g", "X A,b|y B,c"},
		{"SELECT g, GROUP_CONCAT(DISTINCT s) FROM w GROUP BY g ORDER BY g", "X A,b|y B,c"},
		{"SELECT GROUP_CONCAT(DISTINCT s ORDER BY s) FROM bn", "A,a,b"},
		{"SELECT DISTINCT a.g FROM w a JOIN w b ON a.id = b.id ORDER BY 1", "X|y"},
		{"SELECT DISTINCT UPPER(a.g), b.n > 2 FROM w a JOIN w b ON a.id = b.id ORDER BY 1, 2", "X 0|X 1|Y 1"},
		{"SELECT DISTINCT g, COUNT(*) FROM w GROUP BY id, g ORDER BY 1", "X 1|y 1"},
		{"SELECT DISTINCT MAX(s) FROM w GROUP BY id ORDER BY 1", "A|b|c"},
		{"SELECT DISTINCT b.s FROM bn b JOIN w ON w.id = b.id ORDER BY 1", "A|a|b"},
		{"SELECT COUNT(*) FROM (SELECT DISTINCT a.s FROM w a JOIN w b ON a.id = b.id) x", "3"},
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
