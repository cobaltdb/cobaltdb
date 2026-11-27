package integration

import (
	"context"
	"testing"
)

// TestViewTableUsage pins MySQL 8.4's information_schema.VIEW_TABLE_USAGE:
// one row per table or view a view's query names, subqueries included,
// CTEs left out; a view reading no table has none. The table was missing
// (1146). ENGINES reports XA support for InnoDB, which XA transactions
// now have.
func TestViewTableUsage(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE par (id INT PRIMARY KEY, code VARCHAR(10))",
		"CREATE TABLE ch (id INT PRIMARY KEY, pid INT, amt DECIMAL(10,2))",
		"CREATE VIEW v1 AS SELECT c.id, p.code FROM ch c JOIN par p ON p.id = c.pid",
		"CREATE VIEW v2 AS SELECT * FROM v1 WHERE id IN (SELECT id FROM ch WHERE amt > 0)",
		"CREATE VIEW v3 AS WITH x AS (SELECT id FROM par) SELECT * FROM x UNION SELECT pid FROM ch",
		"CREATE VIEW v4 AS SELECT 1 AS one",
	} {
		mustExec(t, db, ctx, q)
	}
	got := rowsToStr(t, db, ctx, "SELECT VIEW_NAME, TABLE_NAME FROM information_schema.VIEW_TABLE_USAGE ORDER BY VIEW_NAME, TABLE_NAME")
	if want := "v1|ch;v1|par;v2|ch;v2|v1;v3|ch;v3|par"; got != want {
		t.Errorf("VIEW_TABLE_USAGE = %s, want %s", got, want)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT XA FROM information_schema.ENGINES WHERE ENGINE = 'InnoDB'"), "YES"; got != want {
		t.Errorf("ENGINES.XA = %s, want %s", got, want)
	}
}
