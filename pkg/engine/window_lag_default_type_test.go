package engine

import (
	"strings"
	"testing"
)

// TestWindowLagDefaultTypes: LAG/LEAD with a default take MySQL's type of
// the column and the default together, also over no rows (a DOUBLE with
// 0 stays a DOUBLE; it was BIGINT, and the string forms VARCHAR(16383)).
func TestWindowLagDefaultTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE wld (id INT, v INT, s VARCHAR(10), c CHAR(3), f DOUBLE, d DATE)")
	rows, err := db.Query(ctx, "SELECT LAG(f, 1, 0) OVER w, LEAD(s, 2, 'zz') OVER w, LAG(s, 1, 'abcdefghijklmn') OVER w, "+
		"LAG(c, 1, 'x') OVER w, LAG(s, 1, NULL) OVER w, LAG(d, 1, '2020-01-01') OVER w, LAG(v, 1, 'x') OVER w, LAG(v, 1, 0) OVER w "+
		"FROM wld WINDOW w AS (ORDER BY id)")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if want := "DOUBLE|VARCHAR(10)|VARCHAR(14)|VARCHAR(3)|VARCHAR(10)|VARCHAR(10)|VARCHAR(11)|BIGINT"; hints != want {
		t.Errorf("hints\n got  %s\n want %s", hints, want)
	}
}
