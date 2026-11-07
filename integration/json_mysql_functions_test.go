package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL JSON functions that were unknown (JSON_CONTAINS, used by Laravel's
// whereJsonContains, and others) or that failed: JSON_UNQUOTE of a value
// that is not a JSON string returned an error instead of the value. The
// expected results are the examples of the MySQL 8 manual; JSON results
// are compared as parsed JSON (key order and spacing differ). One
// deliberate difference: a string value that parses as JSON is stored as
// that JSON, as JSON_SET already did (MySQL stores it as a string).
func TestMySQLJSONFunctions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	const doc = `'{"a": 1, "b": 2, "c": {"d": 4}}'`
	const arr = `'["abc", [{"k": "10"}, "def"], {"x":"abc"}, {"y":"bcd"}]'`
	const nested = `'["a", ["b", "c"], "d"]'`
	const ins = `'["a", {"b": [1, 2]}, [3, 4]]'`
	cases := []struct{ q, want string }{
		{"JSON_CONTAINS(" + doc + ", '1', '$.a')", "1"},
		{"JSON_CONTAINS(" + doc + ", '1', '$.b')", "0"},
		{"JSON_CONTAINS(" + doc + `, '{"d": 4}', '$.a')`, "0"},
		{"JSON_CONTAINS(" + doc + `, '{"d": 4}', '$.c')`, "1"},
		{"JSON_CONTAINS('[1, [2, 3]]', '[3, 1]')", "1"},
		{"JSON_CONTAINS(" + doc + ", '1', '$.zz')", "NULL"},
		// NULL in, NULL out: JSON_UNQUOTE(JSON_EXTRACT(doc, missing path))
		// returned '' (Laravel reads JSON columns this way).
		{"JSON_UNQUOTE(JSON_EXTRACT(" + doc + ", '$.zz'))", "NULL"},
		{"JSON_UNQUOTE(NULL)", "NULL"},
		{"JSON_QUOTE(NULL)", "NULL"},
		{"JSON_CONTAINS_PATH(" + doc + ", 'one', '$.a', '$.e')", "1"},
		{"JSON_CONTAINS_PATH(" + doc + ", 'all', '$.a', '$.e')", "0"},
		{"JSON_CONTAINS_PATH(" + doc + ", 'one', '$.c.d')", "1"},
		{"JSON_SEARCH(" + arr + ", 'one', 'abc')", `"$[0]"`},
		{"JSON_SEARCH(" + arr + ", 'all', 'abc')", `["$[0]", "$[2].x"]`},
		{"JSON_SEARCH(" + arr + ", 'all', '%b%')", `["$[0]", "$[2].x", "$[3].y"]`},
		{"JSON_SEARCH(" + arr + ", 'all', '10')", `"$[1][0].k"`},
		{"JSON_SEARCH(" + arr + ", 'all', 'ghi')", "NULL"},
		{"JSON_OVERLAPS('[1,3,5,7]', '[2,5,7]')", "1"},
		{"JSON_OVERLAPS('[1,3,5,7]', '[2,6,8]')", "0"},
		{`JSON_OVERLAPS('{"a":1,"b":10,"d":10}', '{"c":1,"e":10,"f":1,"d":10}')`, "1"},
		{"JSON_OVERLAPS('[4,5,6,7]', '6')", "1"},
		{`17 MEMBER OF('[23, "abc", 17, "ab", 10]')`, "1"},
		{`'ab' MEMBER OF('[23, "abc", 17, "ab", 10]')`, "1"},
		{`'a' MEMBER OF('[23, "abc", 17, "ab", 10]')`, "0"},
		{`JSON_LENGTH('[1, 2, {"a": 3}]')`, "3"},
		{`JSON_LENGTH('{"a": 1, "b": {"c": 30}}', '$.b')`, "1"},
		{"JSON_DEPTH('{}')", "1"},
		{"JSON_DEPTH('[10, 20]')", "2"},
		{"JSON_DEPTH('[[], {}]')", "2"},
		{`JSON_DEPTH('[10, {"a": 20}]')`, "3"},
		{`JSON_VALUE('{"fname": "Joe", "lname": "Palmer"}', '$.fname')`, "Joe"},
		{`JSON_INSERT('{ "a": 1, "b": [2, 3]}', '$.a', 10, '$.c', 'x')`, `{"a": 1, "b": [2, 3], "c": "x"}`},
		{`JSON_REPLACE('{ "a": 1, "b": [2, 3]}', '$.a', 10, '$.c', 'x')`, `{"a": 10, "b": [2, 3]}`},
		{"JSON_ARRAY_APPEND(" + nested + ", '$[1]', 1)", `["a", ["b", "c", 1], "d"]`},
		{"JSON_ARRAY_APPEND(" + nested + ", '$[0]', 2)", `[["a", 2], ["b", "c"], "d"]`},
		{"JSON_ARRAY_APPEND(" + nested + ", '$[1][0]', 3)", `["a", [["b", 3], "c"], "d"]`},
		{"JSON_ARRAY_INSERT(" + ins + ", '$[1]', 'x')", `["a", "x", {"b": [1, 2]}, [3, 4]]`},
		{"JSON_ARRAY_INSERT(" + ins + ", '$[100]', 'x')", `["a", {"b": [1, 2]}, [3, 4], "x"]`},
		{"JSON_ARRAY_INSERT(" + ins + ", '$[1].b[0]', 'x')", `["a", {"b": ["x", 1, 2]}, [3, 4]]`},
		{"JSON_ARRAY_INSERT(" + ins + ", '$[2][1]', 'y')", `["a", {"b": [1, 2]}, [3, "y", 4]]`},
		{"JSON_MERGE_PATCH('[1, 2]', '[true, false]')", `[true, false]`},
		{`JSON_MERGE_PATCH('{ "a": 1, "b":2 }','{ "a": 3, "c":4 }','{ "a": 5, "d":6 }')`, `{"a": 5, "b": 2, "c": 4, "d": 6}`},
		{`JSON_MERGE_PATCH('{"a":1, "b":2}', '{"b":null}')`, `{"a": 1}`},
		{"JSON_MERGE_PRESERVE('[1, 2]', '[true, false]')", `[1, 2, true, false]`},
		{"JSON_MERGE_PRESERVE('1', 'true')", `[1, true]`},
		{`JSON_MERGE_PRESERVE('[1, 2]', '{"id": 47}')`, `[1, 2, {"id": 47}]`},
		{`JSON_MERGE_PRESERVE('{ "a": 1, "b": 2 }', '{ "a": 3, "c": 4 }')`, `{"a": [1, 3], "b": 2, "c": 4}`},
		{"JSON_UNQUOTE('abc')", "abc"},
		{`JSON_UNQUOTE('"abc"')`, "abc"},
		{"JSON_UNQUOTE('[1, 2]')", "[1, 2]"},
	}
	for _, c := range cases {
		var got interface{}
		if err := db.QueryRow(ctx, "SELECT "+c.q).Scan(&got); err != nil {
			t.Errorf("%s: %v", c.q, err)
			continue
		}
		g := "NULL"
		if got != nil {
			g = fmt.Sprint(got)
		}
		if g == c.want {
			continue
		}
		var gj, wj interface{}
		if json.Unmarshal([]byte(g), &gj) == nil && json.Unmarshal([]byte(c.want), &wj) == nil && reflect.DeepEqual(gj, wj) {
			continue
		}
		t.Errorf("%s = %s, want %s", c.q, g, c.want)
	}

	// In a WHERE clause over a JSON column, as ORMs write them.
	for _, s := range []string{
		"CREATE TABLE posts (id INTEGER PRIMARY KEY, meta JSON)",
		`INSERT INTO posts VALUES (1, '{"tags": ["go", "db"], "n": 3}'), (2, '{"tags": ["rust"], "n": 5}')`,
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for q, want := range map[string]int64{
		`SELECT id FROM posts WHERE JSON_CONTAINS(meta->'$.tags', '"go"')`:   1,
		`SELECT id FROM posts WHERE JSON_CONTAINS(meta, '"rust"', '$.tags')`: 2,
		`SELECT id FROM posts WHERE 'db' MEMBER OF (meta->'$.tags')`:         1,
		`SELECT id FROM posts WHERE JSON_LENGTH(meta, '$.tags') = 1`:         2,
	} {
		var id int64
		if err := db.QueryRow(ctx, q).Scan(&id); err != nil || id != want {
			t.Errorf("%s = %d, %v; want %d", q, id, err, want)
		}
	}
}

// CAST(text AS JSON) returned invalid text as given; MySQL refuses it
// (3141). Valid documents and JSON values still convert.
func TestCastAsJSONValidates(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Query(ctx, "SELECT CAST('x' AS JSON)"); err == nil {
		t.Error("CAST('x' AS JSON) succeeded")
	}
	if _, err := db.Exec(ctx, "CREATE TABLE cj (s VARCHAR(20), j JSON)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO cj VALUES ('{"a": 1}', NULL), ('oops', NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "UPDATE cj SET j = CAST(s AS JSON)"); err == nil {
		t.Error("CAST of a column holding invalid JSON succeeded")
	}
	rows, err := db.Query(ctx, `SELECT CAST('{"a": 1}' AS JSON), CAST('[1, 2]' AS JSON) IS NOT NULL, CAST(NULL AS JSON)`)
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
}
