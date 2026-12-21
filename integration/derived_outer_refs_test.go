package integration

import (
	"strings"
	"testing"
)

// A derived table's query may read the columns of the queries around the
// one whose FROM holds it (MySQL 8.0.14 and later), and so may the SELECTs
// of a set operation in an expression subquery (parsed as SELECT * FROM
// (... UNION ...)). Such references were never substituted: the subquery
// looked uncorrelated, and a qualifier naming no source read a column of
// the same name from the row at hand, so the rows came out wrong without
// an error. A qualifier no scope has is now MySQL's 1054. The wanted
// results are MySQL 8.4.13's.
func TestDerivedTableOuterReferences(t *testing.T) {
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
		{"derived count", `SELECT id, (SELECT COUNT(*) FROM (SELECT * FROM b WHERE b.aid = a.id) d) FROM a ORDER BY id`, "1|2;2|1;3|1"},
		{"derived filtered", `SELECT id FROM a WHERE EXISTS (SELECT 1 FROM (SELECT * FROM b WHERE b.aid = a.id) d WHERE d.y > 10) ORDER BY id`, "1;2;3"},
		{"derived, nested unqualified", `SELECT id FROM a WHERE EXISTS (SELECT 1 FROM (SELECT * FROM b WHERE b.aid = a.id) d WHERE EXISTS (SELECT 1 FROM c WHERE c.bid = d.id AND c.z < ax/10)) ORDER BY id`, "1;2"},
		{"derived unqualified", `SELECT id, (SELECT SUM(t.y) FROM (SELECT y FROM b WHERE aid = a.id AND y < ax/10) t) FROM a ORDER BY id`, "1|5;2|NULL;3|NULL"},
		{"joined derived", `SELECT id, (SELECT COUNT(*) FROM c JOIN (SELECT id FROM b WHERE aid = a.id) t ON t.id = c.bid) FROM a ORDER BY id`, "1|2;2|1;3|1"},
		{"derived set operation", `SELECT id, (SELECT MAX(v) FROM (SELECT y v FROM b WHERE aid = a.id UNION SELECT z FROM c WHERE bid = a.id) u) FROM a ORDER BY id`, "1|15;2|30;3|35"},
		{"derived in derived", `SELECT id, (SELECT COUNT(*) FROM (SELECT * FROM (SELECT * FROM b WHERE aid = a.id) i) o) FROM a ORDER BY id`, "1|2;2|1;3|1"},
		{"UNION subquery", `SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.aid = a.id AND b.y < ax/10 UNION SELECT 1 FROM c WHERE c.z > ax) ORDER BY id`, "1"},
		{"UNION two levels", `SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.aid = a.id AND EXISTS (SELECT 1 FROM c WHERE c.bid = b.id AND c.z < ax/10 UNION SELECT 1 FROM c WHERE c.z > ax)) ORDER BY id`, "1;2"},
		{"IN with UNION", `SELECT id FROM a WHERE id IN (SELECT aid FROM b WHERE y > x UNION SELECT bid FROM c WHERE z > ax/10) ORDER BY id`, "1;2;3"},
		{"LATERAL", `SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b, LATERAL (SELECT * FROM c WHERE c.bid = b.id AND c.z < ax/10) d WHERE b.aid = a.id) ORDER BY id`, "1;2"},
		{"uncorrelated derived", `SELECT id, (SELECT COUNT(*) FROM (SELECT * FROM b WHERE aid = 1) d) FROM a ORDER BY id`, "1|2;2|2;3|2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s: %s = %q, want %q", tc.name, tc.sql, got, tc.want)
		}
	}
	for _, tc := range []struct{ sql, want string }{
		{`SELECT * FROM b WHERE b.aid = a.id`, "Unknown column 'a.id' in 'where clause'"},
		{`SELECT a.id FROM b`, "Unknown column 'a.id' in 'field list'"},
		{`SELECT b.id FROM b ORDER BY a.id`, "Unknown column 'a.id' in 'order clause'"},
		{`SELECT b.id FROM b AS x`, "Unknown column 'b.id' in 'field list'"},
		{`SELECT * FROM (SELECT * FROM b WHERE aid = a.id) d`, "Unknown column 'a.id' in 'where clause'"},
		{`SELECT * FROM b JOIN c ON c.bid = a.id`, "Unknown column 'a.id' in 'on clause'"},
		// A derived table does not see its sibling sources.
		{`SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b, (SELECT * FROM c WHERE c.bid = b.id) d)`, "Unknown column 'b.id' in 'where clause'"},
		{`SELECT id FROM a WHERE EXISTS (SELECT 1 FROM (SELECT * FROM b WHERE b.aid = nosuch.id) d)`, "Unknown column 'nosuch.id' in 'where clause'"},
	} {
		_, err := db.Query(ctx, tc.sql)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.sql, err, tc.want)
		}
	}
}
