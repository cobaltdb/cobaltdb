package integration

import (
	"strings"
	"testing"
)

// TestJoinAggregateOfJoinedColumn: in a JOIN with aggregates, an unqualified
// aggregate argument was looked up only in the FROM table, so SUM(amt) with
// amt in a joined table returned NULL (COUNT returned 0) and no error. The
// same query through a view or CTE over a join hit it too.
func TestJoinAggregateOfJoinedColumn(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE acc (id INT PRIMARY KEY, owner TEXT)`)
	mustExec(t, db, ctx, `CREATE TABLE tx (id INT PRIMARY KEY, acc INT, amt INT)`)
	mustExec(t, db, ctx, `INSERT INTO acc VALUES (1, 'a'), (2, 'b')`)
	mustExec(t, db, ctx, `INSERT INTO tx VALUES (1, 1, 10), (2, 1, 7), (3, 2, 1)`)
	mustExec(t, db, ctx, `CREATE VIEW vj AS SELECT acc.owner, tx.amt FROM acc JOIN tx ON tx.acc = acc.id`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT SUM(amt) FROM acc JOIN tx ON tx.acc = acc.id`, "18"},
		{`SELECT owner, SUM(amt), MAX(amt), COUNT(amt) FROM acc JOIN tx ON tx.acc = acc.id GROUP BY owner ORDER BY owner`, "a|17|10|2;b|1|1|1"},
		{`SELECT owner FROM acc JOIN tx ON tx.acc = acc.id GROUP BY owner HAVING SUM(amt) > 5`, "a"},
		{`SELECT tx.acc, COUNT(owner) FROM tx JOIN acc ON tx.acc = acc.id GROUP BY tx.acc ORDER BY tx.acc`, "1|2;2|1"},
		{`SELECT owner, SUM(amt) FROM vj GROUP BY owner ORDER BY owner`, "a|17;b|1"},
		{`WITH c AS (SELECT acc.owner, tx.amt FROM acc JOIN tx ON tx.acc = acc.id) SELECT SUM(amt) FROM c`, "18"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// TestViewInJoin: a view joined to other tables lost its columns from the
// projection (SELECT t.a, v.b returned only t.a; SELECT * omitted the view's
// columns), and a simple view on the FROM side was inlined so its WHERE
// columns became ambiguous ("ambiguous column name: bal").
func TestViewInJoin(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE acc (id INT PRIMARY KEY, owner TEXT, bal INT)`)
	mustExec(t, db, ctx, `CREATE TABLE tx (id INT PRIMARY KEY, acc INT, amt INT)`)
	mustExec(t, db, ctx, `INSERT INTO acc VALUES (1, 'a', 100), (2, 'b', 50), (3, 'c', 5)`)
	mustExec(t, db, ctx, `INSERT INTO tx VALUES (1, 1, 10), (2, 1, -30), (3, 2, 5)`)
	mustExec(t, db, ctx, `CREATE VIEW totals AS SELECT acc, SUM(amt) AS total FROM tx GROUP BY acc`)
	mustExec(t, db, ctx, `CREATE VIEW alltx AS SELECT * FROM tx`)
	mustExec(t, db, ctx, `CREATE VIEW rich AS SELECT id, owner FROM acc WHERE bal >= 50`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT acc.owner, totals.total FROM acc LEFT JOIN totals ON totals.acc = acc.id ORDER BY acc.id`, "a|-20;b|5;c|NULL"},
		{`SELECT * FROM acc JOIN totals ON totals.acc = acc.id ORDER BY acc.id`, "1|a|100|1|-20;2|b|50|2|5"},
		{`SELECT a.owner, x.amt FROM acc a JOIN alltx x ON x.acc = a.id ORDER BY x.id`, "a|10;a|-30;b|5"},
		{`SELECT rich.owner, tx.amt FROM rich JOIN acc ON acc.owner = rich.owner JOIN tx ON tx.acc = acc.id ORDER BY tx.id`, "a|10;a|-30;b|5"},
		{`SELECT rich.owner FROM acc JOIN rich ON acc.owner = rich.owner ORDER BY rich.owner`, "a;b"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
	// A name both the view and the joined table have is still ambiguous.
	if got := rowsToStr(t, db, ctx, `SELECT owner FROM rich JOIN acc ON acc.id = rich.id`); !strings.Contains(got, "ambiguous") {
		t.Errorf("unqualified column of a view and a table = %q, want an ambiguous column error", got)
	}
}
