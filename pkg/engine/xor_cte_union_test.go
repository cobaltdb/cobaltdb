package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Found by a random-SQL run against the engine: WITH ... SELECT ... UNION
// SELECT ... was a parse error ("unexpected token after statement: UNION"),
// the logical XOR operator was not parsed, and unary minus of a string
// failed ("cannot negate non-numeric value") where MySQL negates its
// leading number. Results are MySQL 8.4's (-'x' prints as -0 there).
func TestXorCTEUnionStringNegation(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, c := range []struct{ sql, want string }{
		{"WITH c AS (SELECT 1 v UNION ALL SELECT 3) SELECT v FROM c UNION SELECT 2 ORDER BY v DESC", "3|2|1"},
		{"WITH c AS (SELECT 1 v) SELECT v FROM c UNION ALL SELECT v + 1 FROM c", "1|2"},
		{"SELECT 1 XOR 0, 1 XOR 1, NULL XOR 1, 0 XOR 0, 2 XOR 3, 1 XOR 1 XOR 1, (1 = 1) XOR (2 = 3)", "true false <nil> false false true true"},
		{"SELECT -'x', -'3abc', -'2.5', - - '7', -'1e2x'", "-0 -3 -2.5 7 -100"},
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
