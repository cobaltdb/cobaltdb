package integration

import (
	"strings"
	"testing"
)

// An aggregate in a subquery whose arguments read only columns of an
// enclosing query aggregates that query (MySQL's rule: the innermost query
// a column of the arguments belongs to), even when the subquery has its
// own FROM. It failed ("unknown function: SUM") or, as the subquery's own
// aggregate, summed the outer row's value once per subquery row. One in
// WHERE, ON or GROUP BY, or one of the subquery's own in its WHERE, is
// MySQL's 1111. The wanted results are MySQL 8.4.13's (predicates read
// true/false through the embedded API).
func TestSubqueryOuterAggregates(t *testing.T) {
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{
		`CREATE TABLE a (id INT PRIMARY KEY, x INT, ax INT)`,
		`CREATE TABLE b (id INT PRIMARY KEY, aid INT, y INT, bx INT)`,
		`CREATE TABLE c (id INT PRIMARY KEY, bid INT, z INT, cx INT)`,
		`INSERT INTO a VALUES (1,10,100),(2,20,200),(3,30,300)`,
		`INSERT INTO b VALUES (1,1,5,1),(2,1,15,2),(3,2,25,3),(4,3,35,4)`,
		`INSERT INTO c VALUES (1,1,4,7),(2,2,30,8),(3,3,10,9),(4,4,50,10)`,
	} {
		mustExec(t, db, ctx, q)
	}
	for _, tc := range []struct{ name, sql, want string }{
		{"implicit group", `SELECT (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) FROM a`, "4"},
		{"groups", `SELECT a.id % 2 AS g, (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) FROM a GROUP BY g ORDER BY g`, "0|2;1|3"},
		{"group per row", `SELECT a.id, (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) FROM a GROUP BY a.id ORDER BY a.id`, "1|1;2|2;3|2"},
		{"select item", `SELECT a.id, (SELECT SUM(a.x) FROM c LIMIT 1) FROM a GROUP BY a.id ORDER BY a.id`, "1|10;2|20;3|30"},
		{"select item, no GROUP BY", `SELECT (SELECT SUM(a.x) FROM c LIMIT 1) FROM a`, "60"},
		{"with own COUNT(*)", `SELECT (SELECT SUM(a.x) + COUNT(*) FROM c) FROM a`, "64"},
		{"MAX", `SELECT (SELECT MAX(c.z) FROM c WHERE c.z < MAX(a.x)) FROM a`, "10"},
		{"mixed columns stay inner", `SELECT a.id, (SELECT SUM(b.y + a.x) FROM b) FROM a ORDER BY a.id`, "1|120;2|160;3|200"},
		{"HAVING", `SELECT a.id % 2 AS g FROM a GROUP BY g HAVING (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) > 1 ORDER BY g`, "0;1"},
		{"HAVING EXISTS", `SELECT a.id FROM a GROUP BY a.id HAVING EXISTS (SELECT 1 FROM c WHERE c.z < SUM(a.x) AND c.z > 5) ORDER BY a.id`, "2;3"},
		{"two levels", `SELECT (SELECT COUNT(*) FROM b WHERE EXISTS (SELECT 1 FROM c WHERE c.z < SUM(a.x))) FROM a`, "4"},
		{"two levels, grouped", `SELECT a.id % 2 g, (SELECT COUNT(*) FROM b WHERE b.y < (SELECT MAX(c.z) FROM c WHERE c.z < SUM(a.x))) FROM a GROUP BY g ORDER BY g`, "0|1;1|3"},
		{"IN subquery", `SELECT (SELECT COUNT(*) FROM b WHERE b.y < SUM(a.x) AND b.aid IN (SELECT c.bid FROM c WHERE c.z < MAX(a.x))) FROM a`, "3"},
		{"EXISTS item", `SELECT a.id % 2 g, EXISTS (SELECT 1 FROM c WHERE c.z > SUM(a.x)) FROM a GROUP BY g ORDER BY g`, "0|true;1|true"},
		{"IN item", `SELECT a.id % 2 g, 30 IN (SELECT c.z FROM c WHERE c.z <= SUM(a.x)) FROM a GROUP BY g ORDER BY g`, "0|false;1|true"},
		{"join", `SELECT b.aid, (SELECT COUNT(*) FROM c WHERE c.z < SUM(b.y)) FROM a JOIN b ON b.aid = a.id GROUP BY b.aid ORDER BY b.aid`, "1|2;2|2;3|3"},
		{"join, two tables", `SELECT (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x + b.y)) FROM a JOIN b ON b.aid = a.id`, "4"},
		{"left join", `SELECT a.id, (SELECT MAX(c.z) FROM c WHERE c.z <= SUM(b.y)) FROM a LEFT JOIN b ON b.aid = a.id GROUP BY a.id ORDER BY a.id`, "1|10;2|10;3|30"},
		{"derived source", `SELECT d.g, (SELECT COUNT(*) FROM c WHERE c.z < SUM(d.x)) FROM (SELECT id % 2 g, x FROM a) d GROUP BY d.g ORDER BY d.g`, "0|2;1|3"},
		{"unqualified", `SELECT (SELECT COUNT(*) FROM c WHERE z < SUM(x)) FROM a`, "4"},
		{"ORDER BY", `SELECT a.id % 2 g, SUM(a.x) FROM a GROUP BY g ORDER BY (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) DESC, g`, "1|40;0|20"},
		{"ROLLUP", `SELECT a.id % 2 g, (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) FROM a GROUP BY g WITH ROLLUP`, "0|2;1|3;NULL|4"},
		{"GROUP_CONCAT", `SELECT (SELECT GROUP_CONCAT(c.z ORDER BY c.z) FROM c WHERE c.z < AVG(a.x)) FROM a`, "4,10"},
		{"DISTINCT argument", `SELECT (SELECT COUNT(*) FROM c WHERE c.z < SUM(DISTINCT a.x)) FROM a`, "4"},
		{"in a derived table", `SELECT t.v FROM (SELECT (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) v FROM a) t`, "4"},
		{"subquery HAVING", `SELECT (SELECT COUNT(*) FROM c GROUP BY c.id HAVING COUNT(*) < SUM(a.x) LIMIT 1) FROM a`, "1"},
		{"subquery ORDER BY", `SELECT (SELECT c.id FROM c ORDER BY ABS(c.z - SUM(a.x)) LIMIT 1) FROM a`, "4"},
		// Over no rows the subquery item is NULL in MySQL; an expression
		// around it, EXISTS and IN run it.
		{"no rows", `SELECT COUNT(*), (SELECT COUNT(*) FROM c WHERE c.z > SUM(a.x)) FROM a WHERE a.id > 5`, "0|NULL"},
		{"no rows, expression", `SELECT COUNT(*), (SELECT COUNT(*) FROM c WHERE c.z > SUM(a.x)) + 1 FROM a WHERE a.id > 5`, "0|1"},
		{"no rows, EXISTS", `SELECT COUNT(*), EXISTS (SELECT 1 FROM c WHERE c.z > SUM(a.x)) FROM a WHERE a.id > 5`, "0|false"},
		// COUNT(*) reads no column: in the subquery's WHERE it counts a.
		{"COUNT(*) in WHERE", `SELECT (SELECT COUNT(*) FROM b WHERE b.y < COUNT(*)) FROM a`, "0"},
		{"COUNT(*) in WHERE, grouped", `SELECT a.id, (SELECT COUNT(*) FROM b WHERE b.y < COUNT(*) * 10) FROM a GROUP BY a.id ORDER BY a.id`, "1|1;2|1;3|1"},
		{"no rows, join", `SELECT (SELECT COUNT(*) FROM c WHERE c.z > SUM(b.y)) FROM a JOIN b ON b.aid = a.id WHERE a.id > 5`, "NULL"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s: %s = %q, want %q", tc.name, tc.sql, got, tc.want)
		}
	}
	for _, sql := range []string{
		`SELECT a.id FROM a WHERE (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) > 0`,
		`SELECT a.id FROM a JOIN b ON (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x)) > b.y`,
		`SELECT a.id FROM a GROUP BY (SELECT COUNT(*) FROM c WHERE c.z < SUM(a.x))`,
		// The subquery's own aggregate in its WHERE.
		`SELECT (SELECT COUNT(*) FROM b WHERE b.y < SUM(b.y)) FROM a`,
	} {
		_, err := db.Query(ctx, sql)
		if err == nil || !strings.Contains(err.Error(), "Invalid use of group function") {
			t.Errorf("%s: err = %v, want 1111", sql, err)
		}
	}
}
