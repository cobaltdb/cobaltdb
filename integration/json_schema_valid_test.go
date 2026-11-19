package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONSchemaValid pins JSON_SCHEMA_VALID and
// JSON_SCHEMA_VALIDATION_REPORT to MySQL 8.4's results (draft 4 JSON
// Schema; "integer" excludes 1.0; const and format ignored). They were
// unknown functions, so a table with CHECK (JSON_SCHEMA_VALID(...))
// could not be created.
func TestJSONSchemaValid(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	obj := `{"type":"object","properties":{"a":{"type":"integer","minimum":2}},"required":["a"],"additionalProperties":false}`
	checks := []struct{ schema, doc, want string }{
		{obj, `{"a":3}`, "true"},
		{obj, `{"a":1}`, "false"},
		{obj, `{"a":3,"b":1}`, "false"},
		{`{"type":["string","null"]}`, `null`, "true"},
		{`{"enum":[1,"x"]}`, `"x"`, "true"},
		{`{"items":{"type":"number"},"minItems":2,"uniqueItems":true}`, `[1,1]`, "false"},
		{`{"pattern":"^a+$","maxLength":3}`, `"aaa"`, "true"},
		{`{"anyOf":[{"type":"string"},{"type":"number","multipleOf":5}]}`, `10`, "true"},
		{`{"not":{"type":"null"}}`, `null`, "false"},
		{`{"type":"integer"}`, `1.0`, "false"},
		{`{"definitions":{"p":{"type":"string"}},"properties":{"n":{"$ref":"#/definitions/p"}}}`, `{"n":5}`, "false"},
		{`{"maximum":5,"exclusiveMaximum":true}`, `5`, "false"},
		{`{"const":3}`, `4`, "true"},
		{`{"type":"bogus"}`, `1`, "false"},
	}
	for _, c := range checks {
		sql := "SELECT JSON_SCHEMA_VALID('" + c.schema + "', '" + c.doc + "')"
		if got := rowsToStr(t, db, ctx, sql); got != c.want {
			t.Errorf("%s = %s, want %s", sql, got, c.want)
		}
	}
	reports := []struct{ schema, doc, want string }{
		{`{"type":"string"}`, `"x"`, `{"valid": true}`},
		{`{"properties":{"a":{"properties":{"b":{"maxLength":1}}}}}`, `{"a":{"b":"xy"}}`,
			`{"valid": false, "reason": "The JSON document location '#/a/b' failed requirement 'maxLength' at JSON Schema location '#/properties/a/properties/b'", "schema-location": "#/properties/a/properties/b", "document-location": "#/a/b", "schema-failed-keyword": "maxLength"}`},
		{`{"additionalProperties":false,"properties":{"a":{}}}`, `{"a":1,"b":2}`,
			`{"valid": false, "reason": "The JSON document location '#/b' failed requirement 'additionalProperties' at JSON Schema location '#'", "schema-location": "#", "document-location": "#/b", "schema-failed-keyword": "additionalProperties"}`},
		{`{"type":"object","properties":{"a b":{"type":"string"}}}`, `{"a b":1}`,
			`{"valid": false, "reason": "The JSON document location '#/a%20b' failed requirement 'type' at JSON Schema location '#/properties/a%20b'", "schema-location": "#/properties/a%20b", "document-location": "#/a%20b", "schema-failed-keyword": "type"}`},
	}
	for _, c := range reports {
		sql := "SELECT JSON_SCHEMA_VALIDATION_REPORT('" + c.schema + "', '" + c.doc + "')"
		if got := rowsToStr(t, db, ctx, sql); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", sql, got, c.want)
		}
	}
	mustExec(t, db, ctx, `CREATE TABLE sv (id INT PRIMARY KEY, j JSON, CHECK (JSON_SCHEMA_VALID('{"type":"object","required":["a"]}', j)))`)
	if _, err := db.Exec(ctx, `INSERT INTO sv VALUES (1, '{}')`); err == nil || !strings.Contains(err.Error(), "sv_chk_1") {
		t.Errorf("CHECK violation: err = %v", err)
	}
	mustExec(t, db, ctx, `INSERT INTO sv VALUES (2, '{"a":1}')`)
	if got := rowsToStr(t, db, ctx, "SELECT JSON_SCHEMA_VALID('{}', NULL), JSON_SCHEMA_VALID('[1]', '1')"); !strings.Contains(got, "an object is required") {
		t.Errorf("non-object schema: %s", got)
	}
}
