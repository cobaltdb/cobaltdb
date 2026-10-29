package integration

import "testing"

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
		{"unclosed", `SELECT JSON_EXTRACT(meta, '$."vip') FROM c WHERE id = 1`, "ERR:invalid JSON path: unclosed string in JSON path"},
	})
}
