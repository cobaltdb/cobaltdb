package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// JSON text that does not parse is reported as MySQL 8.4 does, with
// RapidJSON's reason and position and the function's name (the engine
// sent Go's decoder messages, some of them as error 1105), and
// JSON_VALUE without clauses is NULL for it (NULL ON ERROR).
func TestJSONSyntaxErrorText(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ q, want string }{
		{"SELECT JSON_EXTRACT('x', '$')", `Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 0.`},
		{"SELECT JSON_CONTAINS('[1]', 'x')", `Invalid JSON text in argument 2 to function json_contains: "Invalid value." at position 0.`},
		{"SELECT JSON_KEYS('{')", `Invalid JSON text in argument 1 to function json_keys: "Missing a name for object member." at position 1.`},
		{"SELECT JSON_LENGTH('[1')", `Invalid JSON text in argument 1 to function json_length: "Missing a comma or ']' after an array element." at position 2.`},
		{"SELECT JSON_TYPE('nul')", `Invalid JSON text in argument 1 to function json_type: "Invalid value." at position 3.`},
		{"SELECT JSON_DEPTH('')", `Invalid JSON text in argument 1 to function json_depth: "The document is empty." at position 0.`},
		{"SELECT JSON_MERGE_PATCH('{}', 'x')", `Invalid JSON text in argument 2 to function json_merge_patch: "Invalid value." at position 0.`},
		{"SELECT 1 MEMBER OF ('x')", `Invalid JSON text in argument 2 to function member of: "Invalid value." at position 0.`},
		{"SELECT JSON_PRETTY('x')", `Invalid JSON text in argument 1 to function json_pretty: "Invalid value." at position 0.`},
		{"SELECT CAST('[1,' AS JSON)", `Invalid JSON text in argument 1 to function cast_as_json: "Invalid value." at position 3.`},
		{"SELECT CAST('\"\\\\u12G4\"' AS JSON)", `Invalid JSON text in argument 1 to function cast_as_json: "Incorrect hex digit after \u escape in string." at position 1.`},
		{"SELECT JSON_VALUE('x', '$' ERROR ON ERROR)", `Invalid JSON text in argument 1 to function json_value: "Invalid value." at position 0.`},
	} {
		_, err := db.Query(ctx, c.q)
		if err == nil || err.Error() != c.want {
			t.Errorf("%s:\n got  %v\n want %s", c.q, err, c.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT JSON_VALUE('x', '$'), JSON_VALUE('x', '$' DEFAULT 'd' ON ERROR)"); got != "NULL|d" {
		t.Errorf("JSON_VALUE of invalid text: %s", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE jw (j JSON)")
	if _, err := db.Exec(ctx, "INSERT INTO jw VALUES ('[1,')"); err == nil || err.Error() != `Invalid JSON text: "Invalid value." at position 3 in value for column 'jw.j'.` {
		t.Errorf("JSON column: %v", err)
	}
}
