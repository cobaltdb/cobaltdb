package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// A string in a boolean context (WHERE f, NOT, AND/OR, IF, CASE WHEN) was
// true when not empty; MySQL takes the number at its start, so '0', 'abc',
// '0.0' and 'true' are false and '2x' and ' 3' true. `WHERE flag` on a
// VARCHAR holding '0' kept the row. Results are MySQL 8.4's (NULL prints
// as <nil>).
func TestStringTruthiness(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE tb (id INT PRIMARY KEY, f VARCHAR(10))",
		"INSERT INTO tb VALUES (1,'0'),(2,'1'),(3,'abc'),(4,''),(5,'2x'),(6,NULL),(7,'0.0'),(8,' 3'),(9,'true')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM tb WHERE f ORDER BY id", "2|5|8"},
		{"SELECT id FROM tb WHERE NOT f ORDER BY id", "1|3|4|7|9"},
		{"SELECT id, IF(f, 'y', 'n'), f AND 1, f OR 0, CASE WHEN f THEN 1 ELSE 0 END FROM tb ORDER BY id", "1 n 0 0 0|2 y 1 1 1|3 n 0 0 0|4 n 0 0 0|5 y 1 1 1|6 n NULL NULL 0|7 n 0 0 0|8 y 1 1 1|9 n 0 0 0"},
		{"SELECT NOT 'x', NOT '', NOT '1', 'a' OR 'b', '1' AND 'x', IF('0.0', 1, 2)", "1 1 0 0 0 2"},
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
				switch x := v.(type) {
				case nil:
					parts[i] = "NULL"
				case bool:
					parts[i] = "0"
					if x {
						parts[i] = "1"
					}
				default:
					parts[i] = fmt.Sprint(x)
				}
			}
			out = append(out, strings.Join(parts, " "))
		}
		rows.Close()
		if got := strings.Join(out, "|"); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}
