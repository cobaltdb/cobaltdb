package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A JSON value compares as JSON in MySQL: the other operand becomes a
// JSON value and different JSON types order by type (BOOLEAN > ARRAY >
// OBJECT > STRING > numbers > null), so JSON true = 1 is false, "v" > 0 is
// true and "10" = '10' is true while 1 = '1' is false. As a condition a
// JSON value is true unless it is the number 0. ORDER BY of a JSON value
// uses the same order. CobaltDB compared the Go values (true = 1 matched,
// "v" > 1 did not). Expected values are MySQL 8.4's.
func TestJSONComparisonsFollowMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE jt (id INT PRIMARY KEY, j JSON)",
		`INSERT INTO jt VALUES (1, '{"k":1}'), (2, '{"k":"v"}'), (3, '{"k":"10"}'), (4, '{"k":true}'),
			(5, '{"k":null}'), (6, '{"k":2}'), (7, NULL), (8, '{"k":0}'), (9, '{"k":false}')`,
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		`SELECT JSON_EXTRACT('{"k":"v"}', '$.k') > 0, JSON_EXTRACT('{"k":1}', '$.k') = '1', CAST('[1]' AS JSON) > 5, CAST('true' AS JSON) = 1, CAST('true' AS JSON) = TRUE`: "1 0 1 0 1",
		"SELECT id FROM jt WHERE j->'$.k' ORDER BY id":                    "1 2 3 4 5 6 9",
		"SELECT id FROM jt WHERE NOT j->'$.k' ORDER BY id":                "8",
		"SELECT id FROM jt WHERE j->'$.k' > 1 ORDER BY id":                "2 3 4 6 9",
		"SELECT id FROM jt WHERE j->'$.k' = 1 ORDER BY id":                "1",
		"SELECT id FROM jt WHERE j->'$.k' = '10' ORDER BY id":             "3",
		"SELECT id FROM jt WHERE j->'$.k' IN (1, 'v') ORDER BY id":        "1 2",
		"SELECT id FROM jt WHERE j->'$.k' = TRUE ORDER BY id":             "4",
		"SELECT id FROM jt WHERE j->'$.k' IS TRUE AND id < 9 ORDER BY id": "1 2 3 4 5 6",
		"SELECT id FROM jt ORDER BY j->'$.k', id":                         "7 5 8 1 6 3 2 9 4",
		"SELECT id FROM jt ORDER BY j->'$.k' DESC, id":                    "4 9 2 3 6 1 8 5 7",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		cols := rows.Columns()
		var got []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			for _, v := range vals {
				if b, ok := v.(bool); ok {
					v = map[bool]int{true: 1, false: 0}[b]
				}
				got = append(got, fmt.Sprint(v))
			}
		}
		rows.Close()
		if strings.Join(got, " ") != want {
			t.Errorf("%s = %q, want %q", q, strings.Join(got, " "), want)
		}
	}
}
