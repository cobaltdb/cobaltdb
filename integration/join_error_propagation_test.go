package integration

import (
	"strings"
	"testing"
)

// TestJoinErrorsAreReported: in a JOIN, an error while evaluating the WHERE
// clause or an ON condition (an unknown column, invalid JSON, a failing
// subquery) was swallowed: the row was skipped, so the query returned no
// rows and no error, where the same predicate on one table fails.
func TestJoinErrorsAreReported(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE o (oid INT PRIMARY KEY, cust TEXT)`)
	mustExec(t, db, ctx, `CREATE TABLE l (lid INT PRIMARY KEY, oid INT)`)
	mustExec(t, db, ctx, `CREATE TABLE p (pid INT PRIMARY KEY)`)
	mustExec(t, db, ctx, `INSERT INTO o VALUES (1, 'ann')`)
	mustExec(t, db, ctx, `INSERT INTO l VALUES (10, 1)`)
	mustExec(t, db, ctx, `INSERT INTO p VALUES (1)`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT o.oid FROM o JOIN l ON l.oid = o.oid WHERE nosuch = 1`, "nosuch"},
		{`SELECT o.oid FROM o JOIN l ON l.oid = o.oid WHERE EXISTS (SELECT 1 FROM p WHERE nosuch = 1)`, "nosuch"},
		{`SELECT o.oid FROM o JOIN l ON l.oid = o.oid WHERE (SELECT CAST('x' AS JSON) FROM p) = 1`, "Invalid JSON text"},
		{`SELECT o.oid FROM o JOIN l ON l.oid = CAST(CONCAT('x', o.oid) AS JSON)`, "Invalid JSON text"},
		{`SELECT o.oid FROM o LEFT JOIN l ON l.nosuch = o.oid`, "nosuch"},
		{`SELECT o.oid, COUNT(*) FROM o JOIN l ON l.oid = CAST(CONCAT('x', o.oid) AS JSON) GROUP BY o.oid`, "Invalid JSON text"},
	} {
		got := rowsToStr(t, db, ctx, tc.sql)
		if !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, tc.want) {
			t.Errorf("%s returned %q, want an error mentioning %q", tc.sql, got, tc.want)
		}
	}
	// A valid join still works.
	if got := rowsToStr(t, db, ctx, `SELECT o.cust FROM o JOIN l ON l.oid = o.oid`); got != "ann" {
		t.Fatalf("valid join = %q, want ann", got)
	}
}
