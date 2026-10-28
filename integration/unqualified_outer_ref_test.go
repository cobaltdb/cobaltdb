package integration

import (
	"strings"
	"testing"
)

// TestUnqualifiedOuterReferencesInSubqueries: a correlated subquery could
// reach the outer query's columns only when qualified (o.cust); an
// unqualified name that only the outer table has failed with "column not
// found", where MySQL resolves it to the outer row. Names the subquery's own
// tables have still bind there, and a name several outer columns share is
// not guessed.
func TestUnqualifiedOuterReferencesInSubqueries(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE o (oid INT PRIMARY KEY, cust TEXT, amt INT)`)
	mustExec(t, db, ctx, `CREATE TABLE l (lid INT PRIMARY KEY, oid INT, amt INT)`)
	mustExec(t, db, ctx, `INSERT INTO o VALUES (1, 'ann', 100), (2, 'bob', 200)`)
	mustExec(t, db, ctx, `INSERT INTO l VALUES (10, 1, 5), (11, 1, 7), (12, 2, 3)`)

	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"select list", `SELECT oid, (SELECT cust FROM l WHERE l.oid = o.oid LIMIT 1) FROM o ORDER BY oid`, "1|ann;2|bob"},
		{"where of scalar subquery", `SELECT oid FROM o WHERE (SELECT COUNT(*) FROM l WHERE l.oid = o.oid AND cust = 'ann') > 0`, "1"},
		{"exists", `SELECT oid FROM o WHERE EXISTS (SELECT 1 FROM l WHERE l.oid = o.oid AND cust = 'bob')`, "2"},
		{"inner column wins", `SELECT oid, (SELECT SUM(amt) FROM l WHERE l.oid = o.oid) FROM o ORDER BY oid`, "1|12;2|3"},
		{"subquery alias wins", `SELECT oid, (SELECT amt AS cust FROM l WHERE l.oid = o.oid ORDER BY cust DESC LIMIT 1) FROM o ORDER BY oid`, "1|7;2|3"},
	})

	// Through a join the outer row carries several tables' columns: a name
	// only one of them has still resolves...
	mustExec(t, db, ctx, `CREATE TABLE p (pid INT PRIMARY KEY, extra TEXT)`)
	mustExec(t, db, ctx, `INSERT INTO p VALUES (1, 'x')`)
	if got := rowsToStr(t, db, ctx, `SELECT o.oid FROM o JOIN p ON p.pid = o.oid WHERE EXISTS (SELECT 1 FROM p AS q WHERE q.pid = 1 AND cust = 'ann')`); got != "1" {
		t.Fatalf("join + unqualified outer reference = %q, want 1", got)
	}
	// ...but a name two outer columns share (o.oid and l.oid) is not guessed.
	got := rowsToStr(t, db, ctx, `SELECT o.oid FROM o JOIN l ON l.oid = o.oid WHERE EXISTS (SELECT 1 FROM p WHERE pid = oid)`)
	if !strings.HasPrefix(got, "ERR:") {
		t.Fatalf("an outer name shared by two joined tables resolved silently: %q", got)
	}
}
