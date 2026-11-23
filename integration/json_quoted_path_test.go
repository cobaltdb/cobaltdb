package integration

import (
	"strings"
	"testing"
)

// MySQL JSON paths may quote member names, $."key" (Django writes every
// key lookup this way, so JSONField filters such as meta__vip=True matched
// nothing): the quotes were read as part of the name.
func TestJSONQuotedPathMembers(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE c (id INTEGER PRIMARY KEY, meta JSON)`)
	mustExec(t, db, ctx, `INSERT INTO c VALUES (1, '{"vip": true, "a b": {"c.d": [5, 6]}, "q\\"x": 3}'), (2, '{}')`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"django exact", `SELECT id FROM c WHERE JSON_EXTRACT(meta, '$."vip"') = JSON_EXTRACT('true', '$')`, "1"},
		{"space and dot in names", `SELECT JSON_EXTRACT(meta, '$."a b"."c.d"[1]') FROM c WHERE id = 1`, "6"},
		{"escaped quote", `SELECT JSON_EXTRACT(meta, '$."q\\"x"') FROM c WHERE id = 1`, "3"},
		{"set", `SELECT JSON_EXTRACT(JSON_SET('{}', '$."k"', 1), '$.k')`, "1"},
		{"unclosed", `SELECT JSON_EXTRACT(meta, '$."vip') FROM c WHERE id = 1`, "ERR:invalid JSON path: Invalid JSON path expression. The error is around character position 6."},
	})
}

// A JSON column refuses text that is not a JSON document (MySQL error
// 3140); it stored any string.
func TestJSONColumnRejectsInvalidJSON(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE j (id INTEGER PRIMARY KEY, d JSON)`)
	mustExec(t, db, ctx, `INSERT INTO j VALUES (1, '{"a": 1}'), (2, '"text"'), (3, 42), (4, NULL), (5, 'true')`)
	for _, bad := range []string{
		`INSERT INTO j VALUES (6, '{bad')`,
		`INSERT INTO j VALUES (7, 'plain text')`,
		`UPDATE j SET d = '[1,' WHERE id = 1`,
	} {
		if _, err := db.Exec(ctx, bad); err == nil || !strings.Contains(err.Error(), "Invalid JSON text: ") {
			t.Errorf("%s: %v, want MySQL's 3140 text", bad, err)
		}
	}
	if got := rowsToStr(t, db, ctx, `SELECT COUNT(*) FROM j`); got != "5" {
		t.Errorf("rows: %s", got)
	}
}
