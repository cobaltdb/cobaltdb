package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONAggregatesNestInJSON pins MySQL 8.4's results for JSON built from
// JSON aggregates, the shape of most nested-JSON reports
// (JSON_OBJECT('lines', JSON_ARRAYAGG(JSON_OBJECT(...)))). The aggregate's
// result was substituted as a plain string, so it was embedded as a JSON
// string ({"k": "[1, 2]"}); so were a derived table's JSON column, a
// scalar subquery's JSON and a windowed JSON_ARRAYAGG (which also
// returned NULL on its own). HAVING with an aggregate inside a function
// (ABS(SUM(x)), JSON_LENGTH(JSON_ARRAYAGG(s))) failed with "FUNCTION sum
// does not exist". JSON_STORAGE_SIZE was unknown.
func TestJSONAggregatesNestInJSON(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE o (id INT PRIMARY KEY, cust VARCHAR(10))")
	mustExec(t, db, ctx, "CREATE TABLE l (id INT PRIMARY KEY, oid INT, sku VARCHAR(10), qty INT)")
	mustExec(t, db, ctx, "INSERT INTO o VALUES (1,'ann'),(2,'bob')")
	mustExec(t, db, ctx, "INSERT INTO l VALUES (1,1,'a',2),(2,1,'b',1),(3,2,'c',5)")
	checks := []struct{ sql, want string }{
		{"SELECT JSON_OBJECT('k', JSON_ARRAYAGG(qty)) FROM l", `{"k": [2, 1, 5]}`},
		{"SELECT oid, JSON_OBJECT('k', JSON_ARRAYAGG(qty), 'm', JSON_OBJECTAGG(sku, qty)) FROM l GROUP BY oid ORDER BY oid",
			`1|{"k": [2, 1], "m": {"a": 2, "b": 1}};2|{"k": [5], "m": {"c": 5}}`},
		{"SELECT o.id, JSON_OBJECT('cust', o.cust, 'lines', JSON_ARRAYAGG(JSON_OBJECT('sku', l.sku, 'qty', l.qty))) FROM o JOIN l ON l.oid = o.id GROUP BY o.id, o.cust ORDER BY o.id",
			`1|{"cust": "ann", "lines": [{"qty": 2, "sku": "a"}, {"qty": 1, "sku": "b"}]};2|{"cust": "bob", "lines": [{"qty": 5, "sku": "c"}]}`},
		{"SELECT JSON_ARRAY(JSON_ARRAYAGG(qty), COUNT(*)) FROM l", `[[2, 1, 5], 3]`},
		{"SELECT JSON_ARRAYAGG(doc) FROM (SELECT JSON_OBJECT('id', id) doc FROM o) d", `[{"id": 1}, {"id": 2}]`},
		{"SELECT JSON_OBJECT('all', (SELECT JSON_ARRAYAGG(sku) FROM l))", `{"all": ["a", "b", "c"]}`},
		{"SELECT id, JSON_ARRAYAGG(qty) OVER (PARTITION BY oid), JSON_OBJECTAGG(sku, qty) OVER (PARTITION BY oid ORDER BY id) FROM l ORDER BY id",
			`1|[2, 1]|{"a": 2};2|[2, 1]|{"a": 2, "b": 1};3|[5]|{"c": 5}`},
		{"SELECT id, JSON_OBJECT('w', JSON_ARRAYAGG(qty) OVER (PARTITION BY oid)) FROM l ORDER BY id",
			`1|{"w": [2, 1]};2|{"w": [2, 1]};3|{"w": [5]}`},
		{"SELECT oid FROM l GROUP BY oid HAVING ABS(SUM(qty)) > 3", "2"},
		{"SELECT oid FROM l GROUP BY oid HAVING JSON_LENGTH(JSON_ARRAYAGG(sku)) > 1", "1"},
		{"SELECT oid FROM l GROUP BY oid HAVING LENGTH(GROUP_CONCAT(sku)) > 1", "1"},
		{`SELECT JSON_STORAGE_SIZE('[1,2,3]'), JSON_STORAGE_SIZE('{"ab":{"c":[1,"x"]}}'), JSON_STORAGE_SIZE('[70000]'), JSON_STORAGE_SIZE('1.5'), JSON_STORAGE_SIZE(NULL)`,
			"14|38|12|9|NULL"},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.sql, got, c.want)
		}
	}
	// A document past 64 KiB uses the large layout (4-byte offsets).
	sctx := engine.WithSession(ctx, engine.NewSession())
	mustExec(t, db, sctx, "SET SESSION cte_max_recursion_depth = 5000")
	if got := rowsToStr(t, db, sctx, "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 2000) SELECT JSON_STORAGE_SIZE(JSON_ARRAYAGG(REPEAT('x', 40))), JSON_STORAGE_SIZE(JSON_OBJECT('k', JSON_ARRAYAGG(REPEAT('y', 40)))), JSON_STORAGE_SIZE(JSON_ARRAYAGG(n * 100)) FROM r"); got != "92009|92029|12697" {
		t.Errorf("large JSON_STORAGE_SIZE = %s, want 92009|92029|12697", got)
	}
}
