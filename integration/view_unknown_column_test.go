package integration

import (
	"strings"
	"testing"
)

// Queries over views report MySQL 8.4's 1054 naming the clause: ORDER BY
// positions past a star's width (they sorted by nothing), unknown names
// in the WHERE of a view evaluated as a result ('field list' before, or
// no error at all without rows) and qualified names of a joined view's
// missing column (the ON clause read another table's column).
func TestViewUnknownColumns(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE vb (id INT PRIMARY KEY, a INT, b INT)",
		"CREATE TABLE vc (b INT, d INT)",
		"INSERT INTO vb VALUES (1, 2, 1), (2, 3, 2)",
		"INSERT INTO vc VALUES (1, 10), (2, 20)",
		"CREATE VIEW vg AS SELECT b, MAX(a) AS m FROM vb GROUP BY b",
		"CREATE VIEW vd AS SELECT DISTINCT b FROM vb",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT * FROM vd ORDER BY 1, 2", "Unknown column '2' in 'order clause'"},
		{"SELECT * FROM vg ORDER BY 3", "Unknown column '3' in 'order clause'"},
		{"SELECT * FROM vg WHERE id > 3 ORDER BY 1, 2", "Unknown column 'id' in 'where clause'"},
		{"SELECT * FROM vg v JOIN vc ON v.id = vc.b", "Unknown column 'v.id' in 'on clause'"},
	} {
		got := rowsToStr(t, db, ctx, c.sql)
		if !strings.Contains(got, c.want) {
			t.Errorf("%s = %q, want error %q", c.sql, got, c.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT * FROM vg ORDER BY 2 DESC"); got != "2|3;1|2" {
		t.Errorf("ORDER BY 2 DESC = %q", got)
	}
}
