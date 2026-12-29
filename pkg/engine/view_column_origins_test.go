package engine

import "testing"

// A view's columns carry the NOT NULL and NO_DEFAULT_VALUE flags of the
// columns they read and name the view as their table, as MySQL 8.4 sends
// them; SELECT * of a view alone names the base table of the columns it
// reads directly. They went out with no flags and no table.
func TestViewColumnOrigins(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE vco (id INT PRIMARY KEY, a INT NOT NULL, b VARCHAR(5))",
		"CREATE VIEW vcv AS SELECT id, a, b, a + 1 AS x FROM vco",
		"CREATE VIEW vcw AS SELECT v.id, v.a AS aa FROM vcv v")
	type want struct {
		table, orgTable string
		notNull, noDef  bool
	}
	for _, c := range []struct {
		sql  string
		want []want
	}{
		{"SELECT * FROM vcv", []want{{"vcv", "vco", true, true}, {"vcv", "vco", true, true}, {"vcv", "vco", false, false}, {"vcv", "vcv", true, false}}},
		{"SELECT a FROM vcv", []want{{"vcv", "vcv", true, true}}},
		{"SELECT * FROM vcw", []want{{"vcw", "vcw", true, true}, {"vcw", "vcw", true, true}}},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		got := rows.ColumnOrigins()
		_ = rows.Close()
		if len(got) != len(c.want) {
			t.Fatalf("%s: %d origins, want %d", c.sql, len(got), len(c.want))
		}
		for i, w := range c.want {
			o := got[i]
			if o.Table != w.table || o.OrgTable != w.orgTable || o.NotNull != w.notNull || o.NoDefault != w.noDef || o.PrimaryKey {
				t.Errorf("%s column %d: %+v, want %+v", c.sql, i, o, w)
			}
		}
	}
}
