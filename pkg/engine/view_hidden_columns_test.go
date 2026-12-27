package engine

import (
	"strings"
	"testing"
)

// TestViewHidesTableColumns: a view's outer query cannot read its table's
// columns the view leaves out (1054, as MySQL); an inlined view read
// them.
func TestViewHidesTableColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE vh (id INT, secret INT)", "INSERT INTO vh VALUES (1, 42)",
		"CREATE VIEW vhv AS SELECT id FROM vh")
	for q, want := range map[string]string{
		"SELECT secret FROM vhv":               "Unknown column 'secret' in 'field list'",
		"SELECT vhv.secret FROM vhv":           "Unknown column 'vhv.secret' in 'field list'",
		"SELECT id FROM vhv WHERE secret = 42": "Unknown column 'secret' in 'where clause'",
		"SELECT id FROM vhv ORDER BY secret":   "Unknown column 'secret' in 'order clause'",
		"SELECT id FROM vhv GROUP BY secret":   "Unknown column 'secret' in 'group statement'",
		"SELECT x.secret FROM vhv x":           "Unknown column 'x.secret' in 'field list'",
		"SELECT COUNT(secret) FROM vhv":        "Unknown column 'secret' in 'field list'",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
			t.Errorf("%s: no error, want %q", q, want)
			continue
		}
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	for _, q := range []string{"SELECT id FROM vhv", "SELECT id AS k FROM vhv ORDER BY k", "SELECT x.id FROM vhv x WHERE x.id = 1",
		"SELECT id FROM vhv WHERE id IN (SELECT secret FROM vh)", "SELECT id FROM vhv ORDER BY 1"} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		rows.Close()
	}
}

// TestShowCreateViewColumnListAndCheckOption: SHOW CREATE VIEW writes the
// column list quoted, the query's own item names and the check option,
// as MySQL does.
func TestShowCreateViewColumnListAndCheckOption(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE scv (id INT)",
		"CREATE VIEW scv1 AS SELECT id FROM scv WHERE id > 1 WITH CHECK OPTION",
		"CREATE VIEW scv2 AS SELECT id FROM scv1 WITH LOCAL CHECK OPTION",
		"CREATE VIEW scv3 (a, `b c`) AS SELECT id, id + 1 q FROM scv")
	for view, want := range map[string]string{
		"scv1": "VIEW `scv1` AS select `scv`.`id` AS `id` from `scv` where (`scv`.`id` > 1) WITH CASCADED CHECK OPTION",
		"scv2": "VIEW `scv2` AS select `scv1`.`id` AS `id` from `scv1` WITH LOCAL CHECK OPTION",
		"scv3": "VIEW `scv3` (`a`,`b c`) AS select `scv`.`id` AS `id`,(`scv`.`id` + 1) AS `q` from `scv`",
	} {
		rows, err := db.Query(ctx, "SHOW CREATE VIEW "+view)
		if err != nil {
			t.Fatal(err)
		}
		var name, text, cs, coll string
		if !rows.Next() {
			t.Fatalf("%s: no row", view)
		}
		if err := rows.Scan(&name, &text, &cs, &coll); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if !strings.HasSuffix(text, want) {
			t.Errorf("%s: %s\nwant suffix %s", view, text, want)
		}
	}
}
