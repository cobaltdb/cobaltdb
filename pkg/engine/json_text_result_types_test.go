package engine

import (
	"context"
	"strings"
	"testing"
)

// Strings read from a JSON value are LONGTEXT, as MySQL types them
// (JSON_UNQUOTE(j), j->>'$.k', CAST(j AS CHAR), CONCAT(j, 'x'),
// JSON_PRETTY), while JSON_UNQUOTE of a VARCHAR keeps its length; text
// that is no JSON read through j->'$' is MySQL's 3141.
func TestJSONTextResultTypes(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{"CREATE TABLE jt (j JSON, s VARCHAR(20))", `INSERT INTO jt VALUES ('{"k": "v"}', 'x')`} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(ctx, "SELECT JSON_UNQUOTE(j), j->>'$.k', CAST(j AS CHAR), CONCAT(j, 'x'), JSON_PRETTY(j), UPPER(j->>'$.k'), JSON_UNQUOTE(s), JSON_QUOTE(CAST(j AS CHAR)), JSON_UNQUOTE(JSON_EXTRACT(j, '$.k')) FROM jt")
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if want := "LONGTEXT|LONGTEXT|LONGTEXT|LONGTEXT|LONGTEXT(16777216)|LONGTEXT|VARCHAR(20)|LONGTEXT|LONGTEXT"; got != want { // JSON_PRETTY: 268435456 bytes on the wire
		t.Errorf("hints\n got  %s\n want %s", got, want)
	}
	for _, q := range []string{"SELECT s->'$' FROM jt", "SELECT s->>'$' FROM jt", "SELECT JSON_UNQUOTE(JSON_EXTRACT(s, '$')) FROM jt"} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), `Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 0.`) {
			t.Errorf("%s: got %v, want 3141", q, err)
		}
	}
}
