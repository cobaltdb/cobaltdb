package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// MySQL reads a string in a number context as its leading number and a
// JSON true as 1. Two gaps followed from that:
//   - JSON values from -> failed arithmetic: j->'$.k' + 0 errored with
//     "cannot add non-numeric values" for JSON true/false, null, arrays and
//     objects;
//   - SUM and AVG skipped non-numeric strings and booleans, so SUM('3x') was
//     0 and AVG divided by too few values.
//
// Results are MySQL 8.4's.
func TestArithmeticAndAggregatesReadStringsAsNumbers(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, j JSON)",
		`INSERT INTO t VALUES (1,'{"k":1}'),(2,'{"k":0}'),(3,'{"k":"v"}'),(4,'{"k":true}'),(5,'{"k":false}'),(6,'{"k":null}'),(7,'{"x":1}'),(8,'{"k":"0"}'),(9,'{"k":[1]}'),(10,'{"k":{"a":1}}'),(11,'{"k":2.5}'),(12,'{"k":"3x"}')`,
		"CREATE TABLE v (id INT PRIMARY KEY, g INT, s VARCHAR(10))",
		"INSERT INTO v VALUES (1, 1, '3x'), (2, 1, 'abc'), (3, 1, '2.5'), (4, 2, NULL), (5, 2, ' 4'), (6, 2, '1e1')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, j->'$.k' + 0, j->'$.k' * 2, j->'$.k' - 1 FROM t ORDER BY id",
			"1 1 2 0|2 0 0 -1|3 0 0 -1|4 1 2 0|5 0 0 -1|6 0 0 -1|7 <nil> <nil> <nil>|8 0 0 -1|9 0 0 -1|10 0 0 -1|11 2.5 5 1.5|12 3 6 2"},
		{"SELECT SUM(j->'$.k'), MAX(j->'$.k' + 0) FROM t", "7.5 3"},
		{"SELECT SUM(s), AVG(s), COUNT(s) FROM v", "19.5 3.9 5"},
		{"SELECT g, SUM(s), AVG(s) FROM v GROUP BY g ORDER BY g", "1 5.5 1.8333333333333333|2 14 7"},
		{"SELECT id, SUM(s) OVER (ORDER BY id), AVG(s) OVER (PARTITION BY g) FROM v ORDER BY id",
			"1 3 1.8333333333333333|2 3 1.8333333333333333|3 5.5 1.8333333333333333|4 5.5 7|5 9.5 7|6 19.5 7"},
		{"SELECT SUM(DISTINCT s) FROM v", "19.5"},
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
