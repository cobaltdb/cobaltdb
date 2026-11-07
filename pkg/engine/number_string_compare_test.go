package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// MySQL compares a number with a string as two doubles, the string read as
// its leading number: 0 = 'abc', 1 = '1abc' and 5 > '4x' are true. A
// string that was not a number was compared with the number's text, so
// these were false and `WHERE n = 'x'` missed n = 0. Covered: comparison
// operators, <=>, IN lists (small and value-set sized), BETWEEN, IN
// subqueries, and an indexed column. Results are MySQL 8.4's.
func TestNumberStringComparisonsUseLeadingNumber(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE ct (id INT PRIMARY KEY, n INT, s VARCHAR(10), d DOUBLE, KEY ct_n (n))",
		"INSERT INTO ct VALUES (1, 0, 'x', 0), (2, 1, '1', 1.5), (3, 2, '2abc', 2)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	bigList := "'x','y','z','a1','a2','a3','a4','a5','a6','a7','a8','a9','b1','b2','b3','b4','b5','b6','b7','b8','b9','c1','c2','c3','c4','c5','c6','c7','c8','c9','d1','d2','2q'"
	for _, c := range []struct{ sql, want string }{
		{"SELECT 0 = 'x', 1 = '1abc', 2.5 = '2.5x', 0 < 'abc', -1 < 'abc', 'abc' = 0, '' = 0, ' 1' = 1, '1e2' = 100, '0x10' = 16, 5 IN ('5', 'x'), 0 IN ('x'), 0 BETWEEN '' AND 'z'",
			"1 1 1 0 1 1 1 1 1 0 1 1 1"},
		{"SELECT 'abc' < 1, 'abc' > -1, NULL = 'x', 0 <=> 'x', 0 = 0x41, 65 = 0x41, TRUE = 'x', 1 <> '1.0x'", "1 1 <nil> 1 0 1 0 0"},
		{"SELECT id FROM ct WHERE n = 'x' ORDER BY id", "1"},
		{"SELECT id FROM ct WHERE s = 2 ORDER BY id", "3"},
		{"SELECT id FROM ct WHERE s = 0 ORDER BY id", "1"},
		{"SELECT id FROM ct WHERE d = s ORDER BY id", "1|3"},
		{"SELECT id FROM ct WHERE n IN ('x', '2') ORDER BY id", "1|3"},
		{"SELECT id FROM ct WHERE id = '1abc'", "1"},
		{"SELECT id FROM ct WHERE n BETWEEN 'a' AND '1z' ORDER BY id", "1|2"},
		{"SELECT id FROM ct WHERE n IN (SELECT 'x') ORDER BY id", "1"},
		{"SELECT id FROM ct WHERE n IN (" + bigList + ") ORDER BY id", "1|3"},
		{"SELECT id FROM ct WHERE s > 1 ORDER BY id", "3"},
		{"SELECT id FROM ct WHERE n < 'x5' ORDER BY id", ""},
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
