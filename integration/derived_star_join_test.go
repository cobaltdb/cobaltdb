package integration

import "testing"

// TestDerivedTableStarInJoin: a derived table selecting * (or t.*) joined to
// another table lost all its columns from the projection — SELECT a.v, x.w
// ... JOIN (SELECT * FROM b) x returned only a.v — because its output
// column names were not inferred.
func TestDerivedTableStarInJoin(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE a (id INT PRIMARY KEY, v TEXT)`)
	mustExec(t, db, ctx, `CREATE TABLE b (id INT PRIMARY KEY, aid INT, w TEXT)`)
	mustExec(t, db, ctx, `INSERT INTO a VALUES (1, 'a1'), (2, 'a2'), (3, 'a3')`)
	mustExec(t, db, ctx, `INSERT INTO b VALUES (1, 1, 'b1'), (2, 1, 'b2'), (3, 2, 'b3')`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT a.v, x.w FROM a LEFT JOIN (SELECT * FROM b WHERE w <> 'b1') x ON x.aid = a.id ORDER BY a.id`, "a1|b2;a2|b3;a3|NULL"},
		{`SELECT a.v, x.w FROM a JOIN (SELECT b.* FROM b) x ON x.aid = a.id ORDER BY x.id`, "a1|b1;a1|b2;a2|b3"},
		{`SELECT * FROM a JOIN (SELECT * FROM b) x ON x.aid = a.id ORDER BY x.id`, "1|a1|1|1|b1;1|a1|2|1|b2;2|a2|3|2|b3"},
		// SELECT * over b JOIN a repeats id: MySQL's 1060 (TestDerivedTableDuplicateNames).
		{`SELECT a.v, x.w, x.v FROM a JOIN (SELECT b.*, a.v FROM b JOIN a ON a.id = b.aid) x ON x.aid = a.id ORDER BY x.w`, "a1|b1|a1;a1|b2|a1;a2|b3|a2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
