package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONUnquoteKeepsDecimalText pins ->> and JSON_UNQUOTE(JSON_EXTRACT())
// of a number to MySQL 8.4's text: a DECIMAL embedded by JSON_OBJECT or
// JSON_OBJECTAGG keeps its scale (5000.00; it read 5000) and an exponent
// number prints as MySQL prints a DOUBLE (1e2 is 100.0).
func TestJSONUnquoteKeepsDecimalText(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ju (id INT PRIMARY KEY, name VARCHAR(5), sal DECIMAL(8,2))")
	mustExec(t, db, ctx, "INSERT INTO ju VALUES (1, 'Ann', 5000), (2, 'Bob', 12.5)")
	checks := []struct{ sql, want string }{
		{"SELECT x->>'$.a' FROM (SELECT JSON_OBJECT('a', sal) x FROM ju WHERE id = 1) t", "5000.00"},
		{"SELECT JSON_UNQUOTE(JSON_EXTRACT(JSON_OBJECT('a', sal), '$.a')) FROM ju WHERE id = 2", "12.50"},
		{"SELECT s->>'$.Ann' FROM (SELECT JSON_OBJECTAGG(name, sal) s FROM ju) t", "5000.00"},
		{"SELECT JSON_UNQUOTE(JSON_EXTRACT('[1e2]', '$[0]')), JSON_UNQUOTE(JSON_EXTRACT('{\"a\":\"x\"}', '$.a'))", "100.0|x"},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
