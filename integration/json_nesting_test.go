package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// JSON_OBJECT, JSON_ARRAY and the JSON aggregates wrote {} for a text
// column read by a table scan (the scan's string wrapper had no JSON
// encoding), and embedded JSON-typed arguments (a JSON column, a nested
// JSON function, CAST AS JSON) as strings. MySQL embeds JSON-typed values
// as JSON and other strings as JSON strings. Expected values are MySQL
// 8.4's (modulo its spacing, which the MySQL protocol adds).
func TestJSONConstructorsEmbedJSONArguments(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jn (id INT PRIMARY KEY, doc JSON, t TEXT)")
	mustExec(t, db, ctx, `INSERT INTO jn VALUES (1, '{"a":[1,2]}', '[5]')`)
	for _, tc := range []struct{ sql, want string }{
		{"SELECT JSON_OBJECT('t', t) FROM jn", `{"t": "[5]"}`},
		{"SELECT JSON_ARRAY(t, id) FROM jn", `["[5]", 1]`},
		{"SELECT JSON_OBJECT('d', doc) FROM jn", `{"d": {"a": [1, 2]}}`},
		{"SELECT JSON_OBJECT('d', jn.doc) FROM jn WHERE id = 1", `{"d": {"a": [1, 2]}}`},
		{"SELECT JSON_ARRAY(doc->'$.a', CAST('[3]' AS JSON), JSON_ARRAY(1, 2), JSON_QUOTE('x')) FROM jn", `[[1, 2], [3], [1, 2], "\"x\""]`},
		{"SELECT JSON_OBJECT('a', 1, 'b', JSON_OBJECT('c', NULL))", `{"a": 1, "b": {"c": null}}`},
		{"SELECT JSON_OBJECT('s', '[1]')", `{"s": "[1]"}`},
		{`SELECT JSON_ARRAY(JSON_EXTRACT('{"s":"[1]"}', '$.s'))`, `["[1]"]`},
		{"SELECT JSON_ARRAYAGG(t) FROM jn", `["[5]"]`},
		{"SELECT JSON_ARRAYAGG(doc) FROM jn", `[{"a": [1, 2]}]`},
		{"SELECT JSON_OBJECTAGG(id, doc) FROM jn", `{"1": {"a": [1, 2]}}`},
		{"SELECT id, JSON_ARRAYAGG(doc) FROM jn GROUP BY id", `1|[{"a": [1, 2]}]`},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %s, want %s", tc.sql, got, tc.want)
		}
	}
}
