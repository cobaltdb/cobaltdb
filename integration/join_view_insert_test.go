package integration

import (
	"context"
	"testing"
)

// TestJoinViewInsert pins MySQL 8.4's INSERT through a view over inner
// joins: the columns named, all of one base table, are inserted into that
// table (INSERT ... SELECT, INSERT ... SET and ON DUPLICATE KEY UPDATE
// too); naming none is 1394, columns of two tables 1393, a column the view
// lacks 1054, REPLACE 1395, a view computing a column or over a LEFT JOIN
// 1471; a base column left out without a default names the view (1423).
func TestJoinViewInsert(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE vb (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(5) NOT NULL)",
		"CREATE TABLE vc (b INT PRIMARY KEY, d INT DEFAULT 7)",
		"CREATE VIEW v1 AS SELECT vb.id, vb.a, vc.d, vc.b AS cb FROM vb JOIN vc ON vb.b = vc.b",
		"CREATE VIEW v5 AS SELECT vb.id, vb.a + 1 AS a1, vc.d FROM vb JOIN vc ON vb.b = vc.b",
		"CREATE VIEW v6 AS SELECT vb.id, vb.a, vc.d FROM vb LEFT JOIN vc ON vb.b = vc.b",
		"CREATE VIEW v9 AS SELECT x.id, y.d FROM vb x, vc y WHERE x.b = y.b",
		"CREATE VIEW vs AS SELECT id, a FROM vb",
		"CREATE VIEW v10 AS SELECT vb.id, vb.a, vb.c, vc.d FROM vb JOIN vc ON vb.b = vc.b",
	} {
		mustExec(t, db, ctx, q)
	}
	fails := []struct{ q, want string }{
		{"INSERT INTO v1 (id, a) VALUES (1, 5)", "Field of view 'v1' underlying table doesn't have a default value"},
		{"INSERT INTO vs (id) VALUES (1)", "Field of view 'vs' underlying table doesn't have a default value"},
		{"INSERT INTO v1 (id, a, b) VALUES (8, 5, 2)", "Unknown column 'b' in 'field list'"},
		{"INSERT INTO v1 (id, d) VALUES (8, 5)", "Can not modify more than one base table through a join view 'v1'"},
		{"INSERT INTO v1 VALUES (9, 5, 1, 1)", "Can not insert into join view 'v1' without fields list"},
		{"INSERT INTO v5 (d) VALUES (5)", "The target table v5 of the INSERT is not insertable-into"},
		{"INSERT INTO v5 (id) VALUES (2)", "The target table v5 of the INSERT is not insertable-into"},
		{"INSERT INTO v6 (id, a) VALUES (3, 1)", "The target table v6 of the INSERT is not insertable-into"},
		{"INSERT INTO v9 (id) VALUES (10)", "Field of view 'v9' underlying table doesn't have a default value"},
		{"INSERT INTO v1 (cb, d) VALUES (11, 14) ON DUPLICATE KEY UPDATE a = 99", "Can not modify more than one base table through a join view 'v1'"},
		{"REPLACE INTO v1 (cb) VALUES (11)", "Can not delete from join view 'v1'"},
		{"INSERT INTO v1 SET cb = 32, a = 31", "Can not modify more than one base table through a join view 'v1'"},
	}
	oks := []string{
		"INSERT INTO v1 (d, cb) VALUES (4, 2)",
		"INSERT INTO v1 (cb) VALUES (3)",
		"INSERT INTO v1 (cb, d) SELECT 11, 12",
		"INSERT INTO v1 (cb, d) VALUES (11, 13) ON DUPLICATE KEY UPDATE d = 99",
		"INSERT IGNORE INTO v1 (cb) VALUES (11)",
		"INSERT INTO v1 SET cb = 30, d = 31",
		"INSERT INTO v10 (id, a, c) VALUES (5, 6, 'x')",
	}
	for _, c := range fails {
		if _, err := db.Exec(ctx, c.q); err == nil || err.Error() != c.want {
			t.Errorf("%s: got %v, want %s", c.q, err, c.want)
		}
	}
	for _, q := range oks {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT * FROM vc ORDER BY b"), "2|4;3|7;11|99;30|31"; got != want {
		t.Errorf("vc = %s, want %s", got, want)
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, a, b, c FROM vb ORDER BY id"), "5|6|NULL|x"; got != want {
		t.Errorf("vb = %s, want %s", got, want)
	}
}
