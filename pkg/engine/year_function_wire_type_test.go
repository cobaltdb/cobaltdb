package engine

import "testing"

// A YEAR(x) select item is sent as MySQL 8.4 sends it: a YEAR without
// ZEROFILL when no temporary table holds the rows (Connector/J reads it
// as a date), an INT UNSIGNED with DISTINCT, a grouping through a
// temporary table or a window; next to aggregates without GROUP BY it
// stays a YEAR.
func TestYearFunctionWireType(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE yw (id INT PRIMARY KEY, dt DATE)", "INSERT INTO yw VALUES (1, '0005-03-04')")
	for _, c := range []struct{ q, want string }{
		{"SELECT YEAR(dt) FROM yw", "YEAR UNSIGNED"},
		{"SELECT YEAR(dt) FROM yw WHERE id > 0 ORDER BY id", "YEAR UNSIGNED"},
		{"SELECT YEAR('2024-01-01')", "YEAR UNSIGNED"},
		{"SELECT DISTINCT YEAR(dt) FROM yw", "INT UNSIGNED"},
		{"SELECT YEAR(dt) FROM yw GROUP BY YEAR(dt)", "INT UNSIGNED"},
		{"SELECT YEAR(dt), ROW_NUMBER() OVER () FROM yw", "INT UNSIGNED"},
		{"SELECT YEAR(dt), MAX(id) FROM yw", "YEAR UNSIGNED"},
		{"SELECT YEAR(dt), COUNT(*) FROM yw", "YEAR UNSIGNED"},
	} {
		rows, err := db.Query(ctx, c.q)
		if err != nil {
			t.Fatalf("%s: %v", c.q, err)
		}
		hints := rows.ColumnTypeHints()
		_ = rows.Close()
		if len(hints) == 0 || hints[0] != c.want {
			t.Errorf("%s: hints %q, want %s first", c.q, hints, c.want)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT YEAR(dt) FROM yw"); got != "5" {
		t.Errorf("YEAR of year 5 = %s, want 5", got)
	}
}
