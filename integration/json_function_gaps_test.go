package integration

import (
	"context"
	"testing"
)

// TestJSONFunctionGaps pins MySQL 8.4's results: JSON_SET applies every
// (path, value) pair (only the first was applied), JSON_KEYS(doc, path)
// lists the keys of the object at path (the path was ignored),
// JSON_VALID(NULL) is NULL (was 0), $[*] of an empty array is NULL (was
// []), and $** matches at any depth, the current level included (it
// matched nothing).
func TestJSONFunctionGaps(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	cases := []struct{ q, want string }{
		{`SELECT JSON_SET('{"n": 1}', '$.n', 10, '$.new', 'v', '$.z', 2)`, `{"n": 10, "z": 2, "new": "v"}`},
		{`SELECT JSON_KEYS('{"a": 1, "nested": {"k": 1, "kk": 2}}', '$.nested')`, `["k", "kk"]`},
		{`SELECT JSON_KEYS('{"a": 1, "nested": null}', '$.nested')`, "NULL"},
		{`SELECT JSON_KEYS('{"a": 1}', '$.missing')`, "NULL"},
		{`SELECT JSON_VALID(NULL)`, "NULL"},
		{`SELECT JSON_EXTRACT('{"tags": []}', '$.tags[*]')`, "NULL"},
		{`SELECT JSON_ARRAYAGG(x) FROM (SELECT 1 x) d WHERE JSON_EXTRACT('{"a":{"b":1,"c":{"b":2}},"b":[{"b":3}]}', '$**.b') = CAST('[[{"b": 3}], 1, 2, 3]' AS JSON)`, `[1]`},
		{`SELECT JSON_EXTRACT('{"x":1}', '$**.y')`, "NULL"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}

// TestJSONValuesAsText pins MySQL 8.4's results: a JSON value cast to
// CHAR or written to a text column (UPDATE, INSERT ... SELECT) is its JSON
// text: arrays and objects in MySQL's form, strings quoted, booleans
// true/false. Arrays and objects came out in Go's form ([1 map[x:2]]).
func TestJSONValuesAsText(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if got := rowsToStr(t, db, ctx, `SELECT CAST(JSON_EXTRACT('{"a":[1,{"x":2}]}', '$.a') AS CHAR), CAST(JSON_EXTRACT('{"a":"s"}', '$.a') AS CHAR)`); got != `[1, {"x": 2}]|"s"` {
		t.Fatalf("CAST AS CHAR = %s", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE jc (id INT PRIMARY KEY, j JSON, s VARCHAR(50), n INT, t TEXT)")
	mustExec(t, db, ctx, `INSERT INTO jc VALUES (1, '{"k":"v","n":5,"b":true,"a":[1,{"x":2}]}', NULL, NULL, NULL)`)
	mustExec(t, db, ctx, "UPDATE jc SET s = j->'$.k', n = j->'$.n', t = j->'$.a' WHERE id = 1")
	if got := rowsToStr(t, db, ctx, "SELECT s, n, t FROM jc WHERE id = 1"); got != `"v"|5|[1, {"x": 2}]` {
		t.Fatalf("UPDATE = %s", got)
	}
	mustExec(t, db, ctx, "INSERT INTO jc (id, s, t) SELECT 2, j->'$.b', j->'$.a' FROM jc WHERE id = 1")
	if got := rowsToStr(t, db, ctx, "SELECT s, t FROM jc WHERE id = 2"); got != `true|[1, {"x": 2}]` {
		t.Fatalf("INSERT ... SELECT = %s", got)
	}
}

// TestPadWithEmptyString pins MySQL 8.4: LPAD/RPAD that need padding with
// an empty pad string return ” (they returned the input).
func TestPadWithEmptyString(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	if got := rowsToStr(t, db, context.Background(), "SELECT LPAD('abc', 6, ''), RPAD('ab', 5, ''), LPAD('abc', 3, ''), LPAD('abc', 2, '')"); got != "||abc|ab" {
		t.Fatalf("got %s", got)
	}
}
