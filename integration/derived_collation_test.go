package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Derived tables, grouped views, set operations and materialized CTEs
// handed their rows to the outer query without the columns' collations, so
// `name = 'ALICE'` over a case-insensitive column found nothing there
// (MySQL finds 'Alice'), and DISTINCT / COUNT(DISTINCT) counted case
// variants separately; a grouped outer query sorted them byte-wise.
func TestDerivedResultsKeepCollation(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, sql := range []string{
		"CREATE TABLE u (id INT PRIMARY KEY, name VARCHAR(20) COLLATE utf8mb4_general_ci, code VARCHAR(5))",
		"INSERT INTO u VALUES (1, 'Alice', 'a'), (2, 'bob', 'b'), (3, 'ALICE', 'A'), (4, 'Zed', 'z')",
		"CREATE VIEW vg AS SELECT name, COUNT(*) AS c FROM u GROUP BY name",
	} {
		mustExec(t, db, ctx, sql)
	}
	for _, tc := range []struct{ name, sql, want string }{
		{"derived table", "SELECT id FROM (SELECT * FROM u) d WHERE name = 'alice' ORDER BY id", "1;3"},
		{"grouped view", "SELECT c FROM vg WHERE name = 'ALICE'", "2"},
		{"union", "SELECT COUNT(*) FROM (SELECT id, name FROM u UNION ALL SELECT id, name FROM u) x WHERE name = 'BOB'", "2"},
		{"derived table in a join", "SELECT d.id FROM (SELECT * FROM u) d JOIN u ON u.id = d.id WHERE d.name = 'BOB'", "2"},
		{"materialized CTEs, LOWER keeps the collation",
			"WITH a AS (SELECT * FROM u), b AS (SELECT LOWER(name) AS n FROM a) SELECT COUNT(*) FROM b WHERE n = 'ALICE'", "2"},
		{"binary column stays binary", "SELECT COUNT(*) FROM (SELECT code FROM u) d WHERE code = 'a'", "1"},
		{"DISTINCT", "SELECT COUNT(*) FROM (SELECT DISTINCT name FROM (SELECT name FROM u) x) y", "3"},
		{"COUNT(DISTINCT)", "SELECT COUNT(DISTINCT name) FROM (SELECT name FROM u) x", "3"},
		{"GROUP BY", "SELECT COUNT(*) FROM (SELECT name FROM u) x GROUP BY name ORDER BY 1", "1;1;2"},
		// A grouped outer query sorted byte-wise: 'Zed' came before 'bob'.
		{"GROUP BY ... ORDER BY", "SELECT name, COUNT(*) FROM (SELECT name FROM u) x GROUP BY name ORDER BY name", "Alice|2;bob|1;Zed|1"},
		{"GROUP BY ... ORDER BY over a union",
			"SELECT name FROM (SELECT name FROM u UNION ALL SELECT 'apple') x GROUP BY name ORDER BY name DESC", "Zed;bob;apple;Alice"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s: %s = %q, want %q", tc.name, tc.sql, got, tc.want)
		}
	}
}
