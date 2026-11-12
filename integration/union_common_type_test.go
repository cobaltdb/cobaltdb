package integration

import (
	"context"
	"strings"
	"testing"
)

// TestUnionCommonTypes pins MySQL 8.4's results: a set operation column
// whose branches are DATE and DATETIME is DATETIME (the DATE values read
// '1972-10-22 00:00:00'), also through a derived table and CREATE TABLE
// ... SELECT (the column was text), and INT with DECIMAL is a DECIMAL.
func TestUnionCommonTypes(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t2 (id INT PRIMARY KEY, da DATE, dt DATETIME, i INT, d DECIMAL(5,1))")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (1, '1972-10-22', '1972-10-22 11:50:00', 12, 12.2)")
	cases := []struct{ q, want string }{
		{"SELECT da FROM t2 UNION SELECT dt FROM t2", "1972-10-22 00:00:00;1972-10-22 11:50:00"},
		{"SELECT x FROM (SELECT da x FROM t2 UNION ALL SELECT dt FROM t2) q ORDER BY x", "1972-10-22 00:00:00;1972-10-22 11:50:00"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE t1 SELECT da FROM t2 UNION SELECT dt FROM t2")
	if show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE t1"); !strings.Contains(show, "`da` datetime") {
		t.Errorf("CTAS column type: %s", show)
	}
	rows, err := db.Query(ctx, "SELECT i FROM t2 UNION SELECT d FROM t2")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if types := rows.ColumnTypeHints(); len(types) != 1 || !strings.HasPrefix(types[0], "DECIMAL(") || !strings.HasSuffix(types[0], ",1)") {
		t.Errorf("INT UNION DECIMAL(5,1) type = %v", types)
	}
}
