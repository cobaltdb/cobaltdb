package integration

import (
	"strings"
	"testing"
)

// UPDATE through a view over an inner join of base tables changes the one
// base table its SET columns belong to, as MySQL 8.4 does (it was 1288);
// columns of two tables are 1393, a computed column 1348, an outer join
// 1288, and ORDER BY/LIMIT 1221.
func TestJoinViewUpdate(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE vb (id INT PRIMARY KEY, a INT, b INT)",
		"CREATE TABLE vc (b INT, d INT)",
		"INSERT INTO vb VALUES (1, 1, 1), (2, 2, 2)",
		"INSERT INTO vc VALUES (1, 10), (2, 20), (2, 21)",
		"CREATE VIEW jv AS SELECT vb.id, vb.a, vc.d, vb.a + vc.d AS s FROM vb JOIN vc ON vb.b = vc.b WHERE vc.d > 5",
		"CREATE VIEW jl AS SELECT x.id, y.d FROM vb x LEFT JOIN vc y ON x.b = y.b",
	} {
		mustExec(t, db, ctx, s)
	}
	mustExec(t, db, ctx, "UPDATE jv SET a = a + 10 WHERE id = 2")
	mustExec(t, db, ctx, "UPDATE jv SET d = d + 1 WHERE a = 1")
	if got := rowsToStr(t, db, ctx, "SELECT * FROM vb ORDER BY id"); got != "1|1|1;2|12|2" {
		t.Errorf("vb = %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT * FROM vc ORDER BY b, d"); got != "1|11;2|20;2|21" {
		t.Errorf("vc = %q", got)
	}
	for _, c := range []struct{ sql, want string }{
		{"UPDATE jv SET a = 1, d = 2", "Can not modify more than one base table through a join view 'jv'"},
		{"UPDATE jv SET s = 1", "Column 's' is not updatable"},
		{"UPDATE jv SET zz = 1", "Unknown column 'zz'"},
		{"UPDATE jv SET a = 5 ORDER BY id LIMIT 1", "Incorrect usage of UPDATE and ORDER BY"},
		{"UPDATE jl SET d = 0", "is not updatable"},
	} {
		if _, err := db.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT TABLE_NAME, IS_UPDATABLE FROM information_schema.VIEWS ORDER BY TABLE_NAME"); got != "jl|NO;jv|YES" {
		t.Errorf("IS_UPDATABLE = %q", got)
	}
}
