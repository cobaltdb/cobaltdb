package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONWildcardPaths pins MySQL 8.4's wildcard paths: an element or
// member the rest of the path does not reach adds nothing ($.a[*].b of
// [1, 2, {"b": "x"}] was NULL), nested wildcards give one flat list of
// matches, JSON_CONTAINS_PATH accepts wildcards (3149 before), a
// multi-path JSON_EXTRACT lists every match, and a JSON column of
// JSON_TABLE has MySQL's canonical text.
func TestJSONWildcardPaths(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	const d = `'{"a": [1, 2, {"b": "x", "c": [true, null]}], "x": [{"y": 1}, {"y": 2}, {"z": 3}], "o": {"p": {"q": 1}, "r": 2, "s": {"q": 3}}}'`
	for _, c := range []struct{ q, want string }{
		{"SELECT CAST(JSON_EXTRACT(" + d + ", '$.a[*].c') AS CHAR)", "[[true, null]]"},
		{"SELECT CAST(JSON_EXTRACT(" + d + ", '$.a[*].b') AS CHAR)", `["x"]`},
		{"SELECT CAST(JSON_EXTRACT(" + d + ", '$.x[*].y') AS CHAR)", "[1, 2]"},
		{"SELECT CAST(JSON_EXTRACT(" + d + ", '$.a[*].c[*]') AS CHAR)", "[true, null]"},
		{"SELECT CAST(JSON_EXTRACT(" + d + ", '$.o.*.q') AS CHAR)", "[1, 3]"},
		{"SELECT JSON_EXTRACT(" + d + ", '$.x[*].nope')", "NULL"},
		{"SELECT CAST(JSON_EXTRACT(" + d + ", '$.a[0 to 2].b') AS CHAR)", `["x"]`},
		{"SELECT JSON_CONTAINS_PATH(" + d + ", 'one', '$.x[*].z'), JSON_CONTAINS_PATH(" + d + ", 'all', '$.x[*].z', '$.o.*.nope')", "1|0"},
		{"SELECT CAST(JSON_EXTRACT(" + d + ", '$.x[*].y', '$.o.r') AS CHAR)", "[1, 2, 2]"},
		{`SELECT raw FROM JSON_TABLE('[{"d":"x","a":1}]', '$[*]' COLUMNS (raw JSON PATH '$')) t`, `{"a": 1, "d": "x"}`},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
