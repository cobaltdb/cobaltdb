package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONPathLastAndRanges pins MySQL 8's array path forms $[last],
// $[last-N] and $[M to N] (refused with "invalid array index"), and
// JSON_REMOVE's rules: a path that does not exist leaves the document
// unchanged (it failed with "key not found"), paths apply in turn, NULL
// arguments give NULL, and $, wildcards and ranges are errors. Results
// from MySQL 8.4 (JSON_EXTRACT arrays in the embedded API's rendering).
func TestJSONPathLastAndRanges(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	cases := []struct{ q, want string }{
		{`SELECT JSON_EXTRACT('[1,2,3]', '$[last]'), JSON_EXTRACT('[1,2,3]', '$[last-1]'), JSON_EXTRACT('[1,2,3]', '$[last - 2]'), JSON_EXTRACT('[1,2,3]', '$[last-3]')`, "3|2|1|NULL"},
		{`SELECT JSON_EXTRACT('[1,2,3]', '$[0 to 1]'), JSON_EXTRACT('[1,2,3]', '$[1 to last]'), JSON_EXTRACT('[1,2,3]', '$[2 to 9]'), JSON_EXTRACT('[1,2,3]', '$[5 to 9]')`, "[1 2]|[2 3]|[3]|NULL"},
		{`SELECT JSON_EXTRACT('[[1,2],[3,4]]', '$[0 to 1][last]'), JSON_EXTRACT('{"a":[1,2]}', '$.a[last]'), JSON_EXTRACT('5', '$[last]'), JSON_EXTRACT('[]', '$[last]')`, "[2 4]|2|5|NULL"},
		{`SELECT JSON_INSERT('[1,2,3]', '$[last]', 9), JSON_REPLACE('[1,2,3]', '$[last-1]', 9)`, "[1, 2, 3]|[1, 9, 3]"},
		{`SELECT JSON_ARRAY_INSERT('[1,2,3]', '$[last]', 9), JSON_ARRAY_APPEND('[[1],[2]]', '$[last]', 9)`, "[1, 2, 9, 3]|[[1], [2, 9]]"},
		{`SELECT JSON_SET('[1,2,3]', '$[last]', 9), JSON_LENGTH('[[1,2,3]]', '$[last]'), JSON_CONTAINS_PATH('[1,2]', 'one', '$[last]')`, "[1, 2, 9]|3|1"},
		{`SELECT JSON_REMOVE('{"k": 2}', '$.tags'), JSON_REMOVE('{"k": 2}', '$.k.x'), JSON_REMOVE('[1,2]', '$[5]'), JSON_REMOVE('[1,2]', '$.a'), JSON_REMOVE('{"a":1}', '$[0]')`, `{"k": 2}|{"k": 2}|[1, 2]|[1, 2]|{"a": 1}`},
		{`SELECT JSON_REMOVE('[1,2,3]', '$[0]', '$[0]'), JSON_REMOVE('{"a":1,"b":2}', '$.a', '$.zz', '$.b'), JSON_REMOVE('[1,2,3]', '$[last]')`, "[3]|{}|[1, 2]"},
		{`SELECT JSON_REMOVE(NULL, '$.a'), JSON_REMOVE('{"a":1}', NULL), JSON_REMOVE('{"a":{"b":[1,{"c":2}]}}', '$.a.b[1].c')`, `NULL|NULL|{"a": {"b": [1, {}]}}`},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s =\n  %s\nwant\n  %s", c.q, got, c.want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{`SELECT JSON_REMOVE('{"a":1}', '$')`, "The path expression '$' is not allowed"},
		{`SELECT JSON_REMOVE('{"a":1}', '$.*')`, "may not contain the * and ** tokens or an array range"},
		{`SELECT JSON_SET('[1,2,3]', '$[0 to 1]', 9)`, "may not contain the * and ** tokens or an array range"},
		{`SELECT JSON_EXTRACT('[1,2,3]', '$[2 to 1]')`, "invalid JSON path"},
		{`SELECT JSON_EXTRACT('{"a":1}', 'a')`, "invalid JSON path"},
	} {
		rows, err := db.Query(ctx, c.q)
		if err == nil {
			_ = rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.q, err, c.want)
		}
	}
}
