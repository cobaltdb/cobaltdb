package engine

import (
	"strings"
	"testing"
)

// A CTE naming itself without a UNION was registered as a view and
// inlined into itself until the stack overflowed, killing the server.
// Under RECURSIVE it is MySQL's 3573; otherwise its own name in the body
// reads the table of that name.
func TestCTESelfReferenceWithoutUnion(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"WITH RECURSIVE r AS (SELECT n + 1 FROM r) SELECT * FROM r",
		"SELECT * FROM (WITH RECURSIVE r AS (SELECT n FROM r) SELECT * FROM r) t",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "Recursive Common Table Expression 'r' should contain a UNION") {
			t.Errorf("%s: %v", q, err)
		}
	}
	if rows, err := db.Query(ctx, "WITH r AS (SELECT 1 FROM r) SELECT * FROM r"); err == nil {
		rows.Close()
		t.Error("a CTE reading a missing table of its own name ran")
	}
	execAll(t, db, ctx, "CREATE TABLE r (n INT)", "INSERT INTO r VALUES (7)",
		"CREATE VIEW vr AS WITH r AS (SELECT n + 1 AS n FROM r) SELECT * FROM r")
	for q, want := range map[string]string{
		"WITH r AS (SELECT n + 1 AS n FROM r) SELECT * FROM r":          "8",
		"SELECT (WITH r AS (SELECT n * 3 AS n FROM r) SELECT n FROM r)": "21",
		"SELECT * FROM vr": "8",
		"WITH r AS (SELECT n + 1 AS n FROM r) SELECT r.n FROM r JOIN r r2 USING (n)": "8",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
