package integration

import "testing"

// Expression subqueries could not contain a set operation ("expected ),
// got UNION"), ANY/SOME/ALL comparisons did not parse, and a set operation
// in a derived table or CTE ignored its own ORDER BY, LIMIT and OFFSET (and
// counted INTERSECT ALL / EXCEPT ALL copies wrongly).
func TestSubquerySetOperationsAndQuantifiers(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1,10),(2,20),(3,30),(4,NULL)`)

	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"in union", `SELECT id FROM t WHERE v IN (SELECT 10 UNION SELECT 30) ORDER BY id`, "1;3"},
		{"not in union", `SELECT id FROM t WHERE v NOT IN (SELECT 10 UNION ALL SELECT 30) ORDER BY id`, "2"},
		{"exists union", `SELECT COUNT(*) FROM t WHERE EXISTS (SELECT 1 FROM t WHERE id > 9 UNION SELECT 2)`, "4"},
		{"scalar union limit", `SELECT (SELECT v FROM t WHERE id = 1 UNION SELECT 5 ORDER BY 1 LIMIT 1)`, "5"},
		{"correlated union", `SELECT id FROM t a WHERE v IN (SELECT v FROM t b WHERE b.id = a.id UNION SELECT 99) ORDER BY id`, "1;2;3"},

		{"= any", `SELECT id FROM t WHERE v = ANY (SELECT 20)`, "2"},
		{"> any", `SELECT id FROM t WHERE v > ANY (SELECT v FROM t WHERE id < 3) ORDER BY id`, "2;3"},
		{"> some", `SELECT id FROM t WHERE v > SOME (SELECT v FROM t WHERE id < 3) ORDER BY id`, "2;3"},
		{">= all", `SELECT id FROM t WHERE v >= ALL (SELECT v FROM t WHERE v IS NOT NULL)`, "3"},
		{"<> all", `SELECT id FROM t WHERE v <> ALL (SELECT 10 UNION SELECT 20) ORDER BY id`, "3"},
		{"correlated all", `SELECT id FROM t a WHERE v > ALL (SELECT v FROM t b WHERE b.id < a.id) ORDER BY id`, "1;2;3"},
		// Three-valued results: a NULL in the set (or as the operand) gives
		// NULL unless another comparison decides; an empty set gives FALSE
		// for ANY and TRUE for ALL, even for a NULL operand.
		{"null semantics", `SELECT id, v > ALL (SELECT v FROM t), v < ANY (SELECT v FROM t WHERE id > 9), v <= ALL (SELECT v FROM t WHERE id > 9), v > ANY (SELECT v FROM t) FROM t ORDER BY id`,
			"1|false|false|true|NULL;2|false|false|true|true;3|false|false|true|true;4|NULL|false|true|NULL"},
		{"any two columns", `SELECT id FROM t WHERE v > ANY (SELECT id, v FROM t)`, "ERR:ANY/ALL subquery must return exactly 1 column, got 2"},

		{"derived order limit", `SELECT * FROM (SELECT 1 AS a UNION SELECT 5 ORDER BY 1 DESC LIMIT 1) x`, "5"},
		{"derived offset", `SELECT * FROM (SELECT 1 AS a UNION SELECT 5 UNION SELECT 3 ORDER BY a LIMIT 2 OFFSET 1) x`, "3;5"},
		{"intersect all", `WITH l AS (SELECT 1 AS a UNION ALL SELECT 1 UNION ALL SELECT 1), r AS (SELECT 1 AS a UNION ALL SELECT 1) SELECT COUNT(*) FROM (SELECT a FROM l INTERSECT ALL SELECT a FROM r) x`, "2"},
		{"except all", `WITH c AS (SELECT 1 AS a UNION ALL SELECT 1 UNION ALL SELECT 1 EXCEPT ALL SELECT 1) SELECT COUNT(*) FROM c`, "2"},
		{"column count", `SELECT * FROM (SELECT 1, 2 UNION SELECT 3) x`, "ERR:error in derived table 'x': each set operation query must have the same number of columns: left has 2, right has 1"},
	})
}
