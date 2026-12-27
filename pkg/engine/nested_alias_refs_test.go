package engine

import (
	"strings"
	"testing"
)

// TestNestedQueriesReadSelectAliases: a subquery in a SELECT item reads an
// earlier item's alias, one in HAVING or ORDER BY any alias, as MySQL
// resolves them; aggregate aliases are 1247 and window aliases 3594.
func TestNestedQueriesReadSelectAliases(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE a1 (id INT, x INT)", "CREATE TABLE b1 (id INT, y INT)",
		"INSERT INTO a1 VALUES (1, 10), (2, 20), (NULL, 5)",
		"INSERT INTO b1 VALUES (1, 100), (3, 300), (NULL, 6)")
	for _, c := range []struct{ q, want string }{
		{"SELECT x + 1 AS q, (SELECT q) FROM a1", "11,11 21,21 6,6"},
		{"SELECT x AS q, (SELECT q + y FROM b1 WHERE b1.id = 1) FROM a1", "10,110 20,120 5,105"},
		{"SELECT x AS q, (SELECT COUNT(*) FROM b1 WHERE y > q) c FROM a1", "10,2 20,2 5,3"},
		{"SELECT x AS q, EXISTS (SELECT 1 FROM b1 WHERE y = q) FROM a1", "10,false 20,false 5,false"},
		{"SELECT x AS q FROM a1 ORDER BY (SELECT q) DESC", "20 10 5"},
		{"SELECT x AS q FROM a1 HAVING (SELECT q) > 5", "10 20"},
		{"SELECT x AS y, (SELECT y FROM b1 LIMIT 1) FROM a1", "10,100 20,100 5,100"},
		{"SELECT x AS id, (SELECT id) FROM a1", "10,1 20,2 5,<nil>"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT SUM(x) AS q, (SELECT q) FROM a1", "Reference 'q' not supported (reference to group function)"},
		{"SELECT SUM(x) AS q FROM a1 ORDER BY (SELECT q)", "reference to group function"},
		{"SELECT ROW_NUMBER() OVER () AS r, (SELECT r) FROM a1", "You cannot use the alias 'r' of an expression containing a window function"},
		{"SELECT ROW_NUMBER() OVER () AS r FROM a1 HAVING r > 1", "alias 'r' of an expression containing a window function"},
		{"SELECT x AS q FROM a1 WHERE (SELECT q) > 5", "column not found: q"},
	} {
		rows, err := db.Query(ctx, c.q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err %v, want %q", c.q, err, c.want)
		}
	}
}
