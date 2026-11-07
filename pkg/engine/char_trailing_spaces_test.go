package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// MySQL pads CHAR values to their length and strips trailing spaces when
// reading them: 'ab  ' in a CHAR(4) reads as 'ab' (length 2, equal to
// 'ab'), spaces past the length are no error, and a UNIQUE CHAR column
// sees 'y  ' and 'y' as the same value. CobaltDB kept the spaces. VARCHAR
// keeps them. Results are MySQL 8.4's.
func TestCharDropsTrailingSpaces(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE c (id INT PRIMARY KEY, c CHAR(4), v VARCHAR(4), u CHAR(3) UNIQUE)",
		"INSERT INTO c VALUES (1, 'ab  ', 'ab  ', 'x'), (2, '  a', '  a ', 'y  '), (3, 'abcd    ', 'abcd', NULL)",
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
		return strings.Join(out, "|")
	}
	want := "1 [ab] 2 [ab  ] 4 1 x|2 [  a] 3 [  a ] 4 0 y|3 [abcd] 4 [abcd] 4 0 <nil>"
	if got := query("SELECT id, CONCAT('[', c, ']'), LENGTH(c), CONCAT('[', v, ']'), LENGTH(v), c = 'ab', u FROM c ORDER BY id"); got != want {
		t.Errorf("CHAR values\n got %s\nwant %s", got, want)
	}
	if _, err := db.Exec(ctx, "INSERT INTO c VALUES (4, 'q', 'q', 'y')"); err == nil || !strings.Contains(err.Error(), "uplicate") {
		t.Errorf("'y' next to 'y  ' in a UNIQUE CHAR column: error %v, want a duplicate", err)
	}
	if _, err := db.Exec(ctx, "UPDATE c SET c = 'zz   ' WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if got := query("SELECT id, CONCAT('[', c, ']') FROM c WHERE c = 'zz'"); got != "1 [zz]" {
		t.Errorf("updated CHAR value: %s, want 1 [zz]", got)
	}
}
