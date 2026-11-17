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

// TestRecursiveCTEAndCastKeepCollation pins MySQL 8.4's order of a
// recursive CTE's path column under a case-insensitive connection
// collation: CAST(x AS CHAR) takes the connection collation, and a
// recursive CTE's columns keep the anchor's collations; both compared
// byte-wise, so 'SciFi' sorted before 'drama'.
func TestRecursiveCTEAndCastKeepCollation(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{DefaultCollation: "utf8mb4_0900_ai_ci"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE cat (id INT PRIMARY KEY, parent INT NULL, name VARCHAR(30))")
	mustExec(t, db, ctx, "INSERT INTO cat VALUES (1, NULL, 'root'), (2, 1, 'Books'), (3, 1, 'music'), (4, 2, 'SciFi'), (5, 2, 'drama')")
	cases := []struct{ q, want string }{
		{"WITH RECURSIVE tree AS (SELECT id, CAST(name AS CHAR(200)) AS path FROM cat WHERE parent IS NULL " +
			"UNION ALL SELECT c.id, CONCAT(t.path, ' > ', c.name) FROM cat c JOIN tree t ON c.parent = t.id) " +
			"SELECT id FROM tree ORDER BY path", "1;2;5;4;3"},
		{"SELECT id FROM (SELECT id, CAST(name AS CHAR) n FROM cat) d ORDER BY n", "2;5;3;1;4"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
