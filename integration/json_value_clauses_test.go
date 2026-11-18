package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONValueClauses pins MySQL 8.4's JSON_VALUE(doc, path [RETURNING
// type] [... ON EMPTY] [... ON ERROR]): the clauses were a parse error.
// A value that does not convert is NULL (ON ERROR's default), a missing
// path NULL (ON EMPTY's), DEFAULT supplies a value and ERROR fails; an
// object or array is MySQL's text and a JSON true is 'true'.
func TestJSONValueClauses(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	checks := []struct{ sql, want string }{
		{`SELECT JSON_VALUE('{"a":"abc"}', '$.a' RETURNING SIGNED)`, "NULL"},
		{`SELECT JSON_VALUE('{"a":"12"}', '$.a' RETURNING SIGNED) + 1`, "13"},
		{`SELECT JSON_VALUE('{"a":{"b":1}}', '$.a'), JSON_VALUE('{"a":[1,2]}', '$.a')`, `{"b": 1}|[1, 2]`},
		{`SELECT JSON_VALUE('{"a":true}', '$.a'), JSON_VALUE('{"a":true}', '$.a' RETURNING UNSIGNED)`, "true|1"},
		{`SELECT JSON_VALUE('{"a":"2024-01-02"}', '$.a' RETURNING DATE)`, "2024-01-02"},
		{`SELECT JSON_VALUE('{"a":"abcdef"}', '$.a' RETURNING CHAR(3))`, "NULL"},
		{`SELECT JSON_VALUE('{"a":"x"}', '$.b' DEFAULT 'q' ON EMPTY NULL ON ERROR)`, "q"},
		{`SELECT JSON_VALUE('{"a":"x"}', '$.a' NULL ON EMPTY DEFAULT 'q' ON ERROR)`, "x"},
		{`SELECT JSON_VALUE('{"a":"abc"}', '$.a' RETURNING SIGNED DEFAULT 9 ON ERROR)`, "9"},
		{`SELECT JSON_VALUE('{"a":"x"}', '$.a' RETURNING JSON)`, `"x"`},
		{`SELECT JSON_VALUE('{"a":null}', '$.a' DEFAULT 'q' ON EMPTY)`, "NULL"},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
	for sql, want := range map[string]string{
		`SELECT JSON_VALUE('{"a":"abc"}', '$.a' RETURNING SIGNED ERROR ON ERROR)`: "out of range in 'json_value'",
		`SELECT JSON_VALUE('{"a":1}', '$.b' ERROR ON EMPTY)`:                      "No value was found by 'json_value'",
	} {
		if _, err := db.Query(ctx, sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", sql, err, want)
		}
	}
	// A view keeps the clauses (its stored text parses back).
	mustExec(t, db, ctx, `CREATE VIEW jv AS SELECT JSON_VALUE('{"a":"abc"}', '$.a' RETURNING SIGNED DEFAULT 7 ON ERROR) AS v`)
	if got := rowsToStr(t, db, ctx, "SELECT v FROM jv"); got != "7" {
		t.Errorf("view = %s, want 7", got)
	}
}

// TestJSONFunctionsReadExtractedStrings pins that a JSON function reading
// a document keeps an extracted JSON string a string: JSON_TYPE of
// JSON_EXTRACT(doc, '$.a') with "2" was INTEGER (MySQL: STRING) and with
// "x" failed as invalid JSON.
func TestJSONFunctionsReadExtractedStrings(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT, j JSON)")
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1, '{"a":"2"}'), (2, '{"a":"x"}'), (3, '{"a":2}')`)
	got := rowsToStr(t, db, ctx, `SELECT id, JSON_TYPE(j->'$.a'), JSON_TYPE(JSON_EXTRACT(j, '$.a')), JSON_CONTAINS(j->'$.a', '"2"'), JSON_EXTRACT(j->'$.a', '$') FROM t ORDER BY id`)
	want := `1|STRING|STRING|1|2;2|STRING|STRING|0|x;3|INTEGER|INTEGER|0|2`
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
