package engine

import (
	"strings"
	"testing"
)

// A derived table whose columns repeat a name (any case, a star over a
// join, a column list) is MySQL's 1060, and two derived tables of one
// alias are 1066; a table and a derived table may share one, and a
// parenthesized query is no derived table.
func TestDerivedTableDuplicateNames(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if _, err := db.Exec(ctx, "CREATE TABLE dn (a INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO dn VALUES (9)"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT * FROM (SELECT 1 a, 2 a) t", "Duplicate column name 'a'"},
		{"SELECT * FROM (SELECT a, A FROM dn) t", "Duplicate column name 'A'"},
		{"SELECT * FROM (SELECT * FROM dn x JOIN dn y) t", "Duplicate column name 'a'"},
		{"SELECT * FROM (SELECT 1 a, 2 b) t (x, x)", "Duplicate column name 'x'"},
		{"SELECT COUNT(*) FROM (SELECT 1 a, 2 a) t", "Duplicate column name 'a'"},
		{"SELECT 1 FROM dn, (SELECT 1 a, 1 a) u", "Duplicate column name 'a'"},
		{"SELECT * FROM (SELECT 1 a) t, (SELECT 2 b) t", "Not unique table/alias: 't'"},
		{"WITH c AS (SELECT 1 a, 2 a) SELECT * FROM c", "Duplicate column name 'a'"},
		{"WITH c (x, X) AS (SELECT 1, 2) SELECT * FROM c", "Duplicate column name 'X'"},
		{"WITH c AS (SELECT * FROM dn x JOIN dn y) SELECT * FROM c", "Duplicate column name 'a'"},
	} {
		rows, err := db.Query(ctx, c.q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v, want %s", c.q, err, c.want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"(SELECT 1 a, 2 a)", "1,2"},
		{"WITH c AS (SELECT 1 a, 2 b), d AS (SELECT a FROM c) SELECT * FROM d", "1"},
		{"SELECT * FROM (SELECT 1 a) T, (SELECT 2 b) t", "1,2"},
		{"SELECT x.a FROM dn x, (SELECT 2 b) d", "9"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
}
