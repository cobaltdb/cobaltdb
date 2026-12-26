package engine

import "testing"

// JSON_VALUE without RETURNING is a VARCHAR holding the scalar's JSON
// text, as MySQL 8.4 returns it: doubles in JSON's form (100.0, 2.0,
// -0.0), integers exactly, a JSON-typed DECIMAL as written. RETURNING
// SIGNED rounds a JSON number but refuses a JSON string that is no integer.
func TestJSONValueReturnsJSONText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, c := range []struct{ q, want string }{
		{`SELECT JSON_VALUE('{"a":1.50}', '$.a')`, "1.5"},
		{`SELECT JSON_VALUE('{"a":1e2}', '$.a')`, "100.0"},
		{`SELECT JSON_VALUE('{"a":2.0}', '$.a')`, "2.0"},
		{`SELECT JSON_VALUE('{"a":-0.0}', '$.a')`, "-0.0"},
		{`SELECT JSON_VALUE('{"a":12345678901234567890}', '$.a')`, "12345678901234567890"},
		{`SELECT CONCAT(JSON_VALUE('{"a":0.1e1}', '$.a'), 'x')`, "1.0x"},
		{`SELECT JSON_VALUE(JSON_OBJECT('a', 1.50), '$.a')`, "1.50"},
		{`SELECT JSON_VALUE('[2.0]', '$[0]' NULL ON EMPTY)`, "2.0"},
		{`SELECT JSON_VALUE('[1.5]', '$[0]' RETURNING SIGNED)`, "2"},
		{`SELECT JSON_VALUE('["1.5"]', '$[0]' RETURNING SIGNED)`, "<nil>"},
		{`SELECT JSON_VALUE('["1e1"]', '$[0]' RETURNING SIGNED)`, "<nil>"},
		{`SELECT JSON_VALUE('[" 12"]', '$[0]' RETURNING SIGNED)`, "12"},
		{`SELECT JSON_VALUE('[12345678901234567890]', '$[0]' RETURNING UNSIGNED)`, "12345678901234567890"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %s, want %s", c.q, got, c.want)
		}
	}
}
