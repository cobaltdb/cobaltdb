package integration

import "testing"

// TestTwoLevelCorrelatedSubquery: an innermost subquery that referenced the
// outermost query's table (two levels up) failed with "column not found";
// only one level of correlation was resolved.
func TestTwoLevelCorrelatedSubquery(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE c (id INT PRIMARY KEY, name TEXT, lim INT)`)
	mustExec(t, db, ctx, `CREATE TABLE o (id INT PRIMARY KEY, cid INT)`)
	mustExec(t, db, ctx, `CREATE TABLE l (id INT PRIMARY KEY, oid INT, amt INT)`)
	mustExec(t, db, ctx, `INSERT INTO c VALUES (1, 'ann', 10), (2, 'bob', 50), (3, 'cy', 5)`)
	mustExec(t, db, ctx, `INSERT INTO o VALUES (1, 1), (2, 1), (3, 2), (4, 3)`)
	mustExec(t, db, ctx, `INSERT INTO l VALUES (1, 1, 20), (2, 1, 5), (3, 2, 3), (4, 3, 40), (5, 4, 1)`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT c.name FROM c WHERE EXISTS (SELECT 1 FROM o WHERE o.cid = c.id AND EXISTS (SELECT 1 FROM l WHERE l.oid = o.id AND l.amt > c.lim)) ORDER BY c.name`, "ann"},
		{`SELECT c.name, (SELECT COUNT(*) FROM o WHERE o.cid = c.id AND (SELECT MAX(amt) FROM l WHERE l.oid = o.id) > c.lim) FROM c ORDER BY c.id`, "ann|1;bob|0;cy|0"},
		{`SELECT c.name FROM c WHERE c.id IN (SELECT o.cid FROM o WHERE o.id IN (SELECT l.oid FROM l WHERE l.amt < c.lim)) ORDER BY c.name`, "ann;bob;cy"},
		{`SELECT c.name FROM c WHERE NOT EXISTS (SELECT 1 FROM o WHERE o.cid = c.id AND NOT EXISTS (SELECT 1 FROM l WHERE l.oid = o.id AND l.amt >= c.lim)) ORDER BY c.name`, ""},
		// A table the inner query declares shadows the outer one.
		{`SELECT x.name FROM c x WHERE EXISTS (SELECT 1 FROM o WHERE o.cid = x.id AND EXISTS (SELECT 1 FROM c WHERE c.id = o.cid AND c.lim = x.lim AND c.lim > 6)) ORDER BY x.name`, "ann;bob"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
